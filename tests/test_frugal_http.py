"""Tests of the frugal HTTP acquisition policy (processings/frugal_http.py)."""

from __future__ import annotations

import time
import unittest
from typing import Any, cast
from unittest import mock

import requests

from rnipp_geo_data_collector.processings.frugal_http import (
    RemoteEndpointError,
    RemoteRequestError,
    parse_retry_after_seconds,
    post_with_policy,
    wait_for_request_slot,
)


class FakeResponse:
    def __init__(
        self,
        status_code: int,
        headers: dict[str, str] | None = None,
        text: str = "",
        json_payload: Any = None,
    ) -> None:
        self.status_code = status_code
        self.headers = headers or {}
        self.text = text
        self._json = json_payload

    def json(self) -> Any:
        if self._json is None:
            raise ValueError("no JSON body")
        return self._json


class FakeSession:
    """Replays queued responses or raises queued exceptions, one per call."""

    def __init__(self, outcomes: list[Any]) -> None:
        self.outcomes = list(outcomes)
        self.calls: list[dict[str, Any]] = []

    def post(self, **kwargs: Any) -> FakeResponse:
        self.calls.append(kwargs)
        if not self.outcomes:
            raise AssertionError("unexpected extra request")
        outcome = self.outcomes.pop(0)
        if isinstance(outcome, Exception):
            raise outcome
        return outcome


#: Policy defaults of the tests: pacing disabled so the retry/backoff sleeps
#: are the only time consumers (patched per test).
POLICY: dict[str, Any] = {
    "url": "https://example.invalid/api",
    "data": {"data": "query"},
    "headers": {},
    "timeout": (1.0, 2.0),
    "source_name": "TestSource",
    "min_request_interval_seconds": 0.0,
    "rate_limit_wait_seconds": 30.0,
    "server_error_max_retries": 2,
    "backoff_factor": 1.0,
}


def post(session: FakeSession, **overrides: Any) -> FakeResponse:
    # The fakes stand in for the requests.Session/Response contract the
    # policy expects; cast documents the substitution without weakening
    # the assertions made on the fake attributes afterwards.
    return cast(
        FakeResponse,
        post_with_policy(
            session=cast(requests.Session, session),
            **{**POLICY, **overrides},
        ),
    )


def patch_sleep() -> mock._patch:
    """Patch the sleep used by the policy (records waits, never waits)."""

    return mock.patch("rnipp_geo_data_collector.processings.frugal_http.time.sleep")


class FrugalPolicyTests(unittest.TestCase):
    def test_success_returns_the_response(self) -> None:
        expected = FakeResponse(200, json_payload={"elements": []})
        session = FakeSession([expected])
        self.assertIs(post(session), expected)
        self.assertEqual(len(session.calls), 1)

    def test_429_waits_max_of_config_and_retry_after_then_retries_once(self) -> None:
        session = FakeSession(
            [
                FakeResponse(429, headers={"Retry-After": "45"}, text="slow down"),
                FakeResponse(200, json_payload={"elements": []}),
            ]
        )
        with patch_sleep() as sleep:
            response = post(session)
        self.assertEqual(response.status_code, 200)
        self.assertEqual(len(session.calls), 2)
        # max(30 configured, 45 advertised)
        sleep.assert_called_once_with(45.0)

    def test_429_without_retry_after_waits_the_configured_delay(self) -> None:
        session = FakeSession(
            [FakeResponse(429, text="slow down"), FakeResponse(200)]
        )
        with patch_sleep() as sleep:
            post(session, rate_limit_wait_seconds=12.5)
        sleep.assert_called_once_with(12.5)

    def test_second_consecutive_429_is_an_endpoint_failure(self) -> None:
        session = FakeSession([FakeResponse(429), FakeResponse(429)])
        with patch_sleep() as sleep, self.assertRaises(RemoteEndpointError):
            post(session)
        self.assertEqual(len(session.calls), 2)
        sleep.assert_called_once()

    def test_5xx_is_retried_with_backoff_then_succeeds(self) -> None:
        session = FakeSession([FakeResponse(503), FakeResponse(502), FakeResponse(200)])
        with patch_sleep() as sleep:
            response = post(session, server_error_max_retries=2, backoff_factor=1.0)
        self.assertEqual(response.status_code, 200)
        self.assertEqual(len(session.calls), 3)
        self.assertEqual([call.args[0] for call in sleep.call_args_list], [1.0, 2.0])

    def test_5xx_exhausts_the_bounded_retries_then_fails(self) -> None:
        session = FakeSession([FakeResponse(500), FakeResponse(500), FakeResponse(500)])
        with patch_sleep() as sleep, self.assertRaises(RemoteEndpointError):
            post(session, server_error_max_retries=2, backoff_factor=1.0)
        self.assertEqual(len(session.calls), 3)
        self.assertEqual(sleep.call_count, 2)

    def test_zero_server_error_retries_disables_5xx_retries(self) -> None:
        session = FakeSession([FakeResponse(503)])
        with patch_sleep() as sleep, self.assertRaises(RemoteEndpointError):
            post(session, server_error_max_retries=0)
        self.assertEqual(len(session.calls), 1)
        sleep.assert_not_called()

    def test_400_is_a_request_error_without_retry(self) -> None:
        session = FakeSession([FakeResponse(400, text="Bad Request")])
        with patch_sleep() as sleep, self.assertRaises(RemoteRequestError):
            post(session)
        self.assertEqual(len(session.calls), 1)
        sleep.assert_not_called()

    def test_501_is_a_request_error_not_a_retryable_server_error(self) -> None:
        session = FakeSession([FakeResponse(501)])
        with self.assertRaises(RemoteRequestError):
            post(session)
        self.assertEqual(len(session.calls), 1)

    def test_408_fails_fast_as_an_endpoint_error(self) -> None:
        session = FakeSession([FakeResponse(408)])
        with patch_sleep() as sleep, self.assertRaises(RemoteEndpointError):
            post(session)
        self.assertEqual(len(session.calls), 1)
        sleep.assert_not_called()

    def test_client_timeout_fails_fast_without_retry(self) -> None:
        session = FakeSession([requests.exceptions.Timeout("read timed out")])
        with self.assertRaises(RemoteEndpointError):
            post(session)
        self.assertEqual(len(session.calls), 1)

    def test_connection_error_fails_fast_without_retry(self) -> None:
        session = FakeSession([requests.exceptions.ConnectionError("refused")])
        with self.assertRaises(RemoteEndpointError):
            post(session)
        self.assertEqual(len(session.calls), 1)

    def test_endpoint_and_request_errors_are_runtime_errors(self) -> None:
        self.assertTrue(issubclass(RemoteEndpointError, RuntimeError))
        self.assertTrue(issubclass(RemoteRequestError, RuntimeError))


class RetryAfterParsingTests(unittest.TestCase):
    def test_delay_seconds(self) -> None:
        self.assertEqual(parse_retry_after_seconds("60"), 60.0)
        self.assertEqual(parse_retry_after_seconds("0"), 0.0)
        self.assertEqual(parse_retry_after_seconds("1.5"), 1.5)

    def test_invalid_values(self) -> None:
        self.assertIsNone(parse_retry_after_seconds(None))
        self.assertIsNone(parse_retry_after_seconds(""))
        self.assertIsNone(parse_retry_after_seconds("Wed, 21 Oct 2026 07:28:00 GMT"))
        self.assertIsNone(parse_retry_after_seconds("-5"))


class PacingTests(unittest.TestCase):
    def test_non_positive_interval_disables_pacing(self) -> None:
        # No sleep happens and no slot bookkeeping for a disabled interval.
        wait_for_request_slot("https://pacing.invalid/disabled", 0.0)
        wait_for_request_slot("https://pacing.invalid/disabled", -1.0)

    def test_consecutive_requests_are_paced(self) -> None:
        url = f"https://pacing.invalid/{time.monotonic_ns()}"
        started = time.monotonic()
        wait_for_request_slot(url, 0.05)
        wait_for_request_slot(url, 0.05)
        self.assertGreaterEqual(time.monotonic() - started, 0.05)


if __name__ == "__main__":
    unittest.main()
