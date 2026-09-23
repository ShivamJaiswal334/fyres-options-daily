"""Delete OLD versions of B2 objects, keeping only the current file.

Backblaze B2 buckets keep every version of a file by default. Because the
daily sync overwrites the per-year / monthly / spot files in place, each run
leaves the previous bytes behind as a hidden older version. Those old
versions still count against your storage, and in the B2 web UI they can
look like "duplicate" files piling up.

This tool keeps the CURRENT (latest) version of every object and deletes the
older versions, so only the working file remains. It is safe:

  * DRY-RUN by default — lists what it would delete, removes nothing;
  * only ever deletes NON-latest versions (the live file is never touched);
  * skips .bak backup objects unless you pass --include-bak;
  * can be scoped to one prefix (e.g. "Spot Data/") or one object.

The real fix so this never recurs is a bucket Lifecycle Rule set to
"Keep only the last version of the file" (B2 console → your bucket →
Lifecycle Settings). This script cleans up what already accumulated.

Examples
--------
    # see what would be deleted across the whole bucket (nothing removed)
    python cleanup_b2_versions.py --dry-run

    # actually delete old versions across the bucket
    python cleanup_b2_versions.py --apply

    # only clean the Spot Data folder
    python cleanup_b2_versions.py --apply --prefix "Spot Data/"

    # also remove .bak backups (default keeps them)
    python cleanup_b2_versions.py --apply --include-bak
"""

from __future__ import annotations

import argparse
import logging
import os

from dotenv import load_dotenv

import b2_config

load_dotenv()

logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger("cleanup_b2_versions")


def _client():
    import boto3
    from botocore.config import Config
    if not b2_config.configured():
        raise SystemExit(
            "B2 is not configured. Set B2_KEY_ID, B2_APP_KEY, B2_BUCKET and "
            "B2_ENDPOINT (see B2_SETUP.md)."
        )
    s3 = boto3.client(
        "s3",
        endpoint_url=os.environ[b2_config.B2_ENDPOINT_ENV],
        aws_access_key_id=os.environ[b2_config.B2_KEY_ID_ENV],
        aws_secret_access_key=os.environ[b2_config.B2_APP_KEY_ENV],
        config=Config(signature_version="s3v4"),
    )
    return s3, os.environ[b2_config.B2_BUCKET_ENV]


def iter_old_versions(s3, bucket, prefix, include_bak):
    """Yield (Key, VersionId, Size) for every NON-latest object version.

    Also yields delete-markers (S3 hides deletes as a marker version); those
    are safe to purge too. The current (IsLatest) version is never yielded.
    """
    paginator = s3.get_paginator("list_object_versions")
    kwargs = {"Bucket": bucket}
    if prefix:
        kwargs["Prefix"] = prefix

    for page in paginator.paginate(**kwargs):
        for v in page.get("Versions", []):
            if v.get("IsLatest"):
                continue  # keep the working file
            key = v["Key"]
            if not include_bak and key.endswith(".bak"):
                continue
            yield key, v["VersionId"], v.get("Size", 0)
        for m in page.get("DeleteMarkers", []):
            if m.get("IsLatest"):
                continue
            key = m["Key"]
            if not include_bak and key.endswith(".bak"):
                continue
            yield key, m["VersionId"], 0


def run(prefix: str | None, apply: bool, include_bak: bool) -> dict:
    s3, bucket = _client()
    logger.info("Bucket: %s%s", bucket, f"  prefix={prefix!r}" if prefix else "")
    logger.info("Mode  : %s | .bak files: %s",
                "APPLY (delete)" if apply else "DRY-RUN (no deletes)",
                "included" if include_bak else "kept")

    to_delete = list(iter_old_versions(s3, bucket, prefix, include_bak))
    if not to_delete:
        logger.info("No old versions found — nothing to clean up.")
        return {"count": 0, "bytes": 0}

    total_bytes = sum(sz for _, _, sz in to_delete)
    # group count per key for a readable summary
    per_key: dict[str, int] = {}
    for key, _vid, _sz in to_delete:
        per_key[key] = per_key.get(key, 0) + 1
    for key, n in sorted(per_key.items()):
        logger.info("  %s  — %s old version(s)", key, n)
    logger.info("Total: %s old version(s), ~%.1f MB reclaimable",
                len(to_delete), total_bytes / 1e6)

    if not apply:
        logger.info("DRY-RUN — nothing deleted. Re-run with --apply to remove.")
        return {"count": len(to_delete), "bytes": total_bytes, "applied": False}

    # delete in batches of up to 1000 (S3 delete_objects limit)
    deleted = 0
    batch = []
    for key, vid, _sz in to_delete:
        batch.append({"Key": key, "VersionId": vid})
        if len(batch) == 1000:
            s3.delete_objects(Bucket=bucket, Delete={"Objects": batch, "Quiet": True})
            deleted += len(batch)
            batch = []
    if batch:
        s3.delete_objects(Bucket=bucket, Delete={"Objects": batch, "Quiet": True})
        deleted += len(batch)

    logger.info("Deleted %s old version(s), reclaimed ~%.1f MB.",
                deleted, total_bytes / 1e6)
    return {"count": deleted, "bytes": total_bytes, "applied": True}


def _parse_args():
    p = argparse.ArgumentParser(
        description="Delete old (non-latest) B2 object versions, keeping only "
                    "the current file. Dry-run by default."
    )
    p.add_argument("--prefix", help="Limit to a key prefix, e.g. \"Spot Data/\".")
    p.add_argument("--apply", action="store_true",
                   help="Actually delete. Without this it's a dry-run.")
    p.add_argument("--include-bak", action="store_true",
                   help="Also delete .bak backup objects (default: keep them).")
    return p.parse_args()


def main():
    args = _parse_args()
    run(prefix=args.prefix, apply=args.apply, include_bak=args.include_bak)


if __name__ == "__main__":
    main()
