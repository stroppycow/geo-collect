"""S3 cache destination (works with any S3-compatible object store)."""

import logging
import mimetypes
from pathlib import Path
from urllib.parse import urlparse

from boto3.session import Session
from botocore.exceptions import BotoCoreError, ClientError
from tqdm import tqdm

from .content import ContentSummary, RawFile

logger = logging.getLogger(__name__)

# Maximum number of keys per delete_objects call (S3 API limit).
_DELETE_BATCH_SIZE = 1000


class S3Destination:
    """A cache destination in an S3 bucket (or S3-compatible store).

    The bucket and the key prefix are parsed from an ``s3://bucket/prefix``
    URI (the prefix is normalized to end with a ``/``; an empty prefix means
    the whole bucket). All client settings are optional: when they are absent,
    boto3 falls back to its default chain — ``AWS_ENDPOINT_URL`` /
    ``AWS_REGION`` / ``AWS_DEFAULT_REGION`` / ``AWS_ACCESS_KEY_ID`` /
    ``AWS_SECRET_ACCESS_KEY`` / ``AWS_SESSION_TOKEN`` environment variables,
    then the shared credentials/config files, then the IAM role.
    """

    def __init__(
        self,
        uri: str,
        endpoint_url: str | None = None,
        region_name: str | None = None,
        access_key_id: str | None = None,
        secret_access_key: str | None = None,
        session_token: str | None = None,
    ):
        parsed = urlparse(uri)
        if parsed.scheme != "s3":
            raise RuntimeError(f"Not an S3 destination URI: {uri!r}")
        bucket = parsed.netloc
        if not bucket:
            raise RuntimeError(f"S3 destination URI {uri!r} has no bucket")
        self.bucket = bucket
        prefix = parsed.path.lstrip("/")
        if prefix and not prefix.endswith("/"):
            prefix += "/"
        self.prefix = prefix

        if (access_key_id is None) != (secret_access_key is None):
            raise RuntimeError(
                "The S3 access key ID and the secret access key must be given "
                "together (--s3-access-key-id and --s3-secret-access-key)"
            )
        if session_token is not None and access_key_id is None:
            raise RuntimeError(
                "The S3 session token requires --s3-access-key-id and "
                "--s3-secret-access-key"
            )

        session = Session(
            aws_access_key_id=access_key_id,
            aws_secret_access_key=secret_access_key,
            aws_session_token=session_token,
            region_name=region_name,
        )
        try:
            self._client = session.client("s3", endpoint_url=endpoint_url)
        except BotoCoreError as e:
            raise RuntimeError(
                f"Failed to create the S3 client for {uri!r}: {e}. Check the "
                "endpoint (--s3-endpoint-url or AWS_ENDPOINT_URL), the region "
                "(--s3-region or AWS_REGION/AWS_DEFAULT_REGION) and the "
                "credentials (--s3-access-key-id/--s3-secret-access-key or the "
                "AWS_* environment variables)."
            ) from e

    def label(self) -> str:
        """Human-readable description of the destination."""
        return f"s3://{self.bucket}/{self.prefix}"

    def content(self) -> ContentSummary | None:
        """Content under the prefix.

        Returns ``None`` when there is nothing to remove (the bucket does not
        exist or the prefix holds no object).
        """
        try:
            self._client.head_bucket(Bucket=self.bucket)
        except ClientError as e:
            status = e.response.get("ResponseMetadata", {}).get("HTTPStatusCode", 0)
            code = e.response.get("Error", {}).get("Code", "")
            if status == 404 or code in ("404", "NoSuchBucket"):
                return None
            raise RuntimeError(
                f"Failed to access the bucket {self.bucket!r}: {e}"
            ) from e
        except BotoCoreError as e:
            raise RuntimeError(
                f"Failed to access the bucket {self.bucket!r}: {e}"
            ) from e

        file_count = 0
        total_bytes = 0
        try:
            paginator = self._client.get_paginator("list_objects_v2")
            for page in paginator.paginate(Bucket=self.bucket, Prefix=self.prefix):
                for object_ in page.get("Contents", []):
                    file_count += 1
                    total_bytes += object_.get("Size", 0)
        except (ClientError, BotoCoreError) as e:
            raise RuntimeError(
                f"Failed to list s3://{self.bucket}/{self.prefix}: {e}"
            ) from e
        if file_count == 0:
            return None
        return ContentSummary(file_count=file_count, total_bytes=total_bytes)

    def clear(self) -> None:
        """Delete every object under the prefix (paginated, batched deletes)."""
        deleted = 0
        try:
            paginator = self._client.get_paginator("list_objects_v2")
            for page in paginator.paginate(Bucket=self.bucket, Prefix=self.prefix):
                keys = [object_["Key"] for object_ in page.get("Contents", [])]
                for start in range(0, len(keys), _DELETE_BATCH_SIZE):
                    chunk = keys[start : start + _DELETE_BATCH_SIZE]
                    self._client.delete_objects(
                        Bucket=self.bucket,
                        Delete={
                            "Objects": [{"Key": key} for key in chunk],
                            "Quiet": True,
                        },
                    )
                    deleted += len(chunk)
        except (ClientError, BotoCoreError) as e:
            raise RuntimeError(
                f"Failed to delete the content of s3://{self.bucket}/{self.prefix}: {e}"
            ) from e
        logger.info(f"Removed {deleted} existing object(s) from the S3 cache")

    def upload_files(self, files: list[RawFile]) -> ContentSummary:
        """Upload each raw file under the prefix at its relative location."""
        total_bytes = 0
        try:
            for path, relative in tqdm(
                files,
                desc=f"Uploading raw data to s3://{self.bucket}/{self.prefix}",
                unit="file",
            ):
                key = self.prefix + relative
                extra_args: dict[str, str] = {}
                content_type, _ = mimetypes.guess_type(path.name)
                if content_type is not None:
                    extra_args["ContentType"] = content_type
                self._client.upload_file(
                    Filename=str(path),
                    Bucket=self.bucket,
                    Key=key,
                    ExtraArgs=extra_args or None,
                )
                total_bytes += path.stat().st_size
        except (ClientError, BotoCoreError) as e:
            raise RuntimeError(
                f"Failed to upload the raw data to "
                f"s3://{self.bucket}/{self.prefix}: {e}"
            ) from e
        return ContentSummary(file_count=len(files), total_bytes=total_bytes)

    def download_to(self, target: Path) -> ContentSummary:
        """Download every object under the prefix into ``target``.

        The tree below the prefix is preserved (an empty prefix downloads
        the whole bucket); folder placeholder keys (ending with ``/``) are
        skipped. Returns a summary of what was downloaded.
        """
        if not target.exists():
            target.mkdir(parents=True, exist_ok=True)
        elif not target.is_dir():
            raise RuntimeError(f"Restore target {target} exists but is not a directory")
        target_root = target.resolve()
        try:
            paginator = self._client.get_paginator("list_objects_v2")
            objects: list[tuple[str, Path]] = []
            for page in paginator.paginate(Bucket=self.bucket, Prefix=self.prefix):
                for object_ in page.get("Contents", []):
                    key: str = object_["Key"]
                    if key == self.prefix or key.endswith("/"):
                        continue  # folder placeholder, nothing to download
                    relative = key[len(self.prefix) :] if self.prefix else key
                    destination = (target / relative).resolve()
                    if not destination.is_relative_to(target_root):
                        raise RuntimeError(
                            f"Refusing to write the object {key!r} outside of "
                            f"the restore target {target}"
                        )
                    objects.append((key, destination))
            total_bytes = 0
            for key, destination in tqdm(
                objects,
                desc=f"Downloading from s3://{self.bucket}/{self.prefix}",
                unit="file",
            ):
                destination.parent.mkdir(parents=True, exist_ok=True)
                self._client.download_file(
                    Bucket=self.bucket,
                    Key=key,
                    Filename=str(destination),
                )
                total_bytes += destination.stat().st_size
        except (ClientError, BotoCoreError) as e:
            raise RuntimeError(
                f"Failed to download s3://{self.bucket}/{self.prefix} into "
                f"{target}: {e}"
            ) from e
        return ContentSummary(file_count=len(objects), total_bytes=total_bytes)
