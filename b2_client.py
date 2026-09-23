"""Backblaze B2 storage client (S3-compatible), drop-in for DriveClient.

Exposes the method surface the sync uses (find/download/upload/read), so the
merge / idempotency / size-fix logic in merge_core.py works unchanged. The
mapping from a folder/file model to the B2 (S3) model:

    Drive "folder_id"  ->  B2 key PREFIX   (e.g. "Options Data")
    Drive "file_id"    ->  B2 object KEY   (prefix + "/" + name)

Methods:
    find_file(prefix, name)        -> object key if it exists, else None
    download_file(key, path)       -> download an object to a local path
    upload_file(prefix, name, path)-> create/overwrite an object, return key
    replace_file(key, path)        -> overwrite an object's bytes (same key)
    upsert_file(prefix, name, path)-> (key, created)  (S3 PUT is create-or-replace)
    read_text(prefix, name)        -> small object's text, or None if absent

Auth uses an S3 application key (id + secret) from the environment. No
browser, no OAuth — GitHub Actions runs unattended with two secrets. Unlike
a Google service account on a personal Gmail, a B2 bucket has real storage,
so creating new objects (the futures per-year file, sidecars, archive
copies) just works.
"""

from __future__ import annotations

import logging
from pathlib import Path

import b2_config

logger = logging.getLogger(__name__)


class B2Error(RuntimeError):
    """Any failure talking to Backblaze B2."""


_CONTENT_TYPES = {
    ".parquet": "application/octet-stream",
    ".csv": "text/csv",
    ".json": "application/json",
}


def _content_type(name: str) -> str:
    suffix = Path(name).suffix.lower()
    return _CONTENT_TYPES.get(suffix, "application/octet-stream")


def _object_key(prefix: str, name: str) -> str:
    """Join a prefix and a file name into a normalized S3 object key."""
    prefix = (prefix or "").strip("/")
    if prefix:
        return f"{prefix}/{name}"
    return name


class B2Client:
    """Minimal B2/S3 helper scoped to the operations the sync needs."""

    def __init__(self, client=None, bucket: str | None = None):
        self.bucket = bucket or b2_config.bucket_name()

        if client is not None:
            # Injected client (used by tests / mocks).
            self.s3 = client
            return

        if not b2_config.configured():
            raise B2Error(
                "B2 is not configured. Set the environment variables "
                f"{b2_config.B2_KEY_ID_ENV}, {b2_config.B2_APP_KEY_ENV}, "
                f"{b2_config.B2_BUCKET_ENV}, {b2_config.B2_ENDPOINT_ENV}."
            )

        try:
            import boto3
            from botocore.config import Config
        except ImportError as error:  # pragma: no cover
            raise B2Error(
                "B2 support needs boto3. Install it with: pip install boto3"
            ) from error

        import os

        self.s3 = boto3.client(
            "s3",
            endpoint_url=os.environ[b2_config.B2_ENDPOINT_ENV],
            aws_access_key_id=os.environ[b2_config.B2_KEY_ID_ENV],
            aws_secret_access_key=os.environ[b2_config.B2_APP_KEY_ENV],
            config=Config(signature_version="s3v4", retries={"max_attempts": 5,
                                                             "mode": "standard"}),
        )

    # ---- lookup ------------------------------------------------

    def find_file(self, prefix: str, name: str):
        """Return the object key if it exists in the bucket, else None."""
        key = _object_key(prefix, name)
        try:
            self.s3.head_object(Bucket=self.bucket, Key=key)
            return key
        except Exception as error:  # noqa: BLE001 - inspect for 404
            if _is_not_found(error):
                return None
            raise B2Error(f"find_file failed for {key}: {error}") from error

    # ---- download ----------------------------------------------

    def download_file(self, key: str, destination: Path):
        """Download an object's bytes to a local path."""
        destination = Path(destination)
        destination.parent.mkdir(parents=True, exist_ok=True)
        try:
            self.s3.download_file(self.bucket, key, str(destination))
        except Exception as error:  # noqa: BLE001
            raise B2Error(f"download_file failed for {key}: {error}") from error
        return destination

    # ---- upload / replace --------------------------------------

    def upload_file(self, prefix: str, name: str, source: Path):
        """Create (or overwrite) an object named `name` under `prefix`."""
        key = _object_key(prefix, name)
        self._put(key, source)
        return key

    def replace_file(self, key: str, source: Path):
        """Overwrite an object's bytes (same key). S3 PUT is idempotent."""
        self._put(key, source)
        return key

    def upsert_file(self, prefix: str, name: str, source: Path):
        """Create or replace. Returns (key, created).

        `created` reflects whether the object existed before (best-effort),
        purely for logging parity with the Drive client.
        """
        key = _object_key(prefix, name)
        existed = self.find_file(prefix, name) is not None
        self._put(key, source)
        return key, (not existed)

    def _put(self, key: str, source: Path):
        source = Path(source)
        if not source.exists():
            raise B2Error(f"upload source does not exist: {source}")
        try:
            with source.open("rb") as handle:
                self.s3.put_object(
                    Bucket=self.bucket,
                    Key=key,
                    Body=handle,
                    ContentType=_content_type(key),
                )
        except Exception as error:  # noqa: BLE001
            raise B2Error(f"upload failed for {key}: {error}") from error

    # ---- misc --------------------------------------------------

    def read_text(self, prefix: str, name: str):
        """Return a small object's text, or None if it does not exist.

        Used for the .dates.json sidecars; missing sidecar means "no dates
        ingested yet", mirroring the Drive client.
        """
        key = _object_key(prefix, name)
        try:
            response = self.s3.get_object(Bucket=self.bucket, Key=key)
        except Exception as error:  # noqa: BLE001
            if _is_not_found(error):
                return None
            raise B2Error(f"read_text failed for {key}: {error}") from error
        return response["Body"].read().decode("utf-8")


def _is_not_found(error) -> bool:
    """True if an S3/botocore error represents a missing object (404)."""
    # botocore ClientError carries a response dict with the HTTP status.
    response = getattr(error, "response", None)
    if isinstance(response, dict):
        code = str(
            response.get("Error", {}).get("Code", "")
        )
        status = response.get("ResponseMetadata", {}).get("HTTPStatusCode")
        if code in ("404", "NoSuchKey", "NotFound") or status == 404:
            return True
    # Fallbacks for other client implementations.
    name = type(error).__name__
    return name in ("NoSuchKey", "404")
