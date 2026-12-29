"""Frugal HTTP acquisition policy shared by the remote OSM sources.

The public Overpass instance banned this client's IP after a burst of
requests on 2026-12-28, so the acquisition policy is deliberately frugal:

- one request at a time, paced by :func:`wait_for_request_slot` (a minimum
  interval between two *real* network requests to the same endpoint; cache
  hits are never paced);
- no transparent transport-level retries (the urllib3 ``Retry`` adapter is
  not mounted): every retry is explicit, bounded and logged;
- ``HTTP 429`` waits ``max(rate_limit_wait_seconds, Retry-After)`` once and
  retries a single time — a second consecutive ``429`` is an endpoint-level
  failure;
- ``HTTP 5xx`` is retried up to ``server_error_max_retries`` times with an
  exponential backoff;
- connection errors, timeouts and ``HTTP 408`` fail immediately without any
  retry.

Failures are split in two families (both subclasses of ``RuntimeError``):

- :class:`RemoteEndpointError`: the *endpoint* is unhealthy (unreachable,
  saturated, rate-limiting, server error after the bounded retries).  It says
  nothing about the request itself: callers must NOT negatively cache it,
  must stop the rest of the batch (circuit breaker) and may switch to a
  fallback source.
- :class:`RemoteRequestError`: the *request* is at fault (e.g. HTTP 400 on a
  malformed query).  It is negatively cacheable like any other acquisition
  error and never triggers the fallback.
"""

from __future__ import annotations

import logging
import threading
import time
from collections.abc import Mapping
from typing import Any

import requests

logger = logging.getLogger(__name__)

#: Statuses worth retrying once the server recovers (the rest of the 5xx
#: family — 501 Not Implemented, 505 — is not something a retry fixes).
RETRYABLE_SERVER_STATUSES = (500, 502, 503, 504)

_slot_lock = threading.Lock()
_last_request_monotonic: dict[str, float] = {}


def wait_for_request_slot(endpoint_url: str, min_interval_seconds: float) -> None:
    """Block until at least ``min_interval_seconds`` elapsed since the
    previous real request to ``endpoint_url`` (process-wide pacing per
    endpoint).  A non-positive interval disables the pacing.

    The slot timestamp is recorded when the slot is granted, so the interval
    is measured from request to request, not from response to response.
    """
    if min_interval_seconds <= 0:
        return
    while True:
        with _slot_lock:
            now = time.monotonic()
            previous = _last_request_monotonic.get(endpoint_url)
            if previous is None or now - previous >= min_interval_seconds:
                _last_request_monotonic[endpoint_url] = now
                return
            remaining = min_interval_seconds - (now - previous)
        time.sleep(remaining)


def parse_retry_after_seconds(value: Any) -> float | None:
    """Parse a ``Retry-After`` header value (delay-seconds form).  The
    HTTP-date form is not expected from these APIs and falls back to None."""
    if value is None:
        return None
    try:
        seconds = float(str(value).strip())
    except (TypeError, ValueError):
        return None
    return seconds if seconds >= 0 else None


class RemoteSourceError(RuntimeError):
    """Base class of the frugal-policy acquisition failures."""


class RemoteEndpointError(RemoteSourceError):
    """Endpoint-level failure: the source is unhealthy right now.

    Never negatively cached, never a reason to give up on a request's
    identity: the same request is retried on the next run (or served by a
    fallback source).
    """


class RemoteRequestError(RemoteSourceError):
    """Request-level failure (e.g. HTTP 400): negatively cacheable."""


def post_with_policy(
    *,
    session: requests.Session,
    url: str,
    data: Mapping[str, str],
    headers: Mapping[str, str],
    timeout: tuple[float, float],
    source_name: str,
    min_request_interval_seconds: float,
    rate_limit_wait_seconds: float,
    server_error_max_retries: int,
    backoff_factor: float,
) -> requests.Response:
    """POST one query under the frugal policy and return the 200 response.

    Raises :class:`RemoteEndpointError` when the endpoint is unhealthy (no
    retry happens for connection errors, timeouts, HTTP 408, a second
    consecutive 429, or 5xx after ``server_error_max_retries``), and
    :class:`RemoteRequestError` for any other non-200 status (the request
    itself is at fault).
    """
    rate_limit_retries_left = 1
    server_error_retries_done = 0
    max_server_error_retries = max(0, server_error_max_retries)
    while True:
        wait_for_request_slot(url, min_request_interval_seconds)
        try:
            response = session.post(
                url=url, data=data, headers=headers, timeout=timeout
            )
        except requests.exceptions.Timeout as error:
            # Fail fast: a client-side timeout says nothing about the
            # request, and retrying it doubles the wait on a dead endpoint.
            raise RemoteEndpointError(
                f"Timeout occurred while querying {source_name}: {error}"
            ) from error
        except requests.exceptions.RequestException as error:
            raise RemoteEndpointError(
                f"Request error while querying {source_name}: {error}"
            ) from error

        status = response.status_code
        if status == 200:
            return response

        if status == 429:
            if rate_limit_retries_left > 0:
                rate_limit_retries_left = 0
                retry_after = parse_retry_after_seconds(
                    response.headers.get("Retry-After")
                )
                wait = max(rate_limit_wait_seconds, retry_after or 0.0)
                logger.warning(
                    "%s answered HTTP 429; waiting %.0f seconds before one "
                    "single retry",
                    source_name,
                    wait,
                )
                time.sleep(wait)
                continue
            raise RemoteEndpointError(
                f"HTTP 429 from {source_name} after the rate-limit wait: "
                f"{response.text[:200]}"
            )

        if status in RETRYABLE_SERVER_STATUSES:
            if server_error_retries_done < max_server_error_retries:
                delay = backoff_factor * (2**server_error_retries_done)
                server_error_retries_done += 1
                logger.warning(
                    "%s answered HTTP %d; retrying in %.1f seconds "
                    "(%d/%d server-error retries used)",
                    source_name,
                    status,
                    delay,
                    server_error_retries_done,
                    max_server_error_retries,
                )
                time.sleep(delay)
                continue
            raise RemoteEndpointError(
                f"HTTP {status} from {source_name} after "
                f"{max_server_error_retries} server-error retries: "
                f"{response.text[:200]}"
            )

        if status == 408:
            # The server saw the request time out: same fail-fast family as
            # a client-side timeout, no retry.
            raise RemoteEndpointError(
                f"HTTP 408 from {source_name}: {response.text[:200]}"
            )

        raise RemoteRequestError(
            f"HTTP {status} from {source_name}: {response.text[:200]}"
        )