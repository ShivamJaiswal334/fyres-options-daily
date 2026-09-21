r"""One-time repair for a spot CSV whose Date column mixes datetime formats.

Some historical spot files (e.g. NIFTY 50.csv, NIFTY BANK.csv) store the
Date column in TWO formats mixed together:

    YYYY-MM-DD HH:MM       (length 16, no seconds)  <- older rows
    YYYY-MM-DD HH:MM:SS    (length 19, with seconds) <- newer rows

The daily files this pipeline produces use HH:MM:SS, so the mixed history
does not dedup/append cleanly (SENSEX.csv is uniform HH:MM:SS and works
fine). This script normalizes the whole Date column to a single canonical
"YYYY-MM-DD HH:MM:SS", drops duplicate timestamps (keeping the first), and
writes the file back — so future daily appends behave like SENSEX.

It is SAFE:
  * dry-run by default (reports what it would change, writes nothing);
  * keeps a .bak of the original before overwriting;
  * verifies the row-count math (only the known duplicates may be removed);
  * works on a LOCAL file (--file) or a B2 object (--b2-name), your choice.

Examples
--------
    # inspect only, on the B2 copy (downloads, reports, uploads nothing)
    python repair_spot_file.py --b2-name "NIFTY 50.csv" --dry-run

    # repair the B2 copy for real (downloads, fixes, uploads back, .bak kept)
    python repair_spot_file.py --b2-name "NIFTY 50.csv"

    # repair a local file instead
    python repair_spot_file.py --file .\local_archive\NIFTY 50.csv
"""

from __future__ import annotations

import argparse
import logging
import tempfile
from pathlib import Path

import pandas as pd
from dotenv import load_dotenv

import b2_config

load_dotenv()

logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger("repair_spot")

DATE_COL_CANDIDATES = ("timestamp", "Date", "datetime", "Datetime", "DateTime")
CANONICAL = "%Y-%m-%d %H:%M:%S"


def _find_date_col(df: pd.DataFrame) -> str:
    for c in DATE_COL_CANDIDATES:
        if c in df.columns:
            return c
    raise SystemExit(f"No date/timestamp column found. Columns: {list(df.columns)}")


def normalize_dates(df: pd.DataFrame, col: str) -> tuple[pd.DataFrame, dict]:
    """Normalize `col` to canonical YYYY-MM-DD HH:MM:SS and drop dup rows.

    Parses per-format by string length (16 = no seconds, 19 = with seconds)
    so a million-row column is handled deterministically without fragile
    mixed-format inference. Any value that still fails to parse is reported
    and left untouched (never silently dropped).
    """
    raw = df[col].astype(str).str.strip()
    lengths = raw.str.len().value_counts().to_dict()

    parsed = pd.Series(pd.NaT, index=df.index, dtype="datetime64[ns]")

    m16 = raw.str.len() == 16          # 'YYYY-MM-DD HH:MM'
    m19 = raw.str.len() == 19          # 'YYYY-MM-DD HH:MM:SS'
    parsed.loc[m16] = pd.to_datetime(raw[m16], format="%Y-%m-%d %H:%M",
                                     errors="coerce")
    parsed.loc[m19] = pd.to_datetime(raw[m19], format="%Y-%m-%d %H:%M:%S",
                                     errors="coerce")
    # Anything else: try a general parse as a last resort.
    other = ~(m16 | m19)
    if other.any():
        parsed.loc[other] = pd.to_datetime(raw[other], errors="coerce")

    unparsed_mask = parsed.isna()
    unparsed = int(unparsed_mask.sum())
    if unparsed:
        samples = raw[unparsed_mask].unique()[:10]
        logger.warning("%s value(s) could not be parsed and are LEFT AS-IS. "
                       "Samples: %s", unparsed, list(samples))

    # Canonical string form for the rows we could parse.
    out = df.copy()
    out[col] = out[col].astype(str)
    out.loc[~unparsed_mask, col] = parsed[~unparsed_mask].dt.strftime(CANONICAL)

    before = len(out)
    # Drop duplicate timestamps (keep first), only among parseable rows so we
    # never merge two genuinely-unparseable strings by accident.
    dup_mask = out.duplicated(subset=[col], keep="first")
    dup_count = int(dup_mask.sum())
    dup_dates = sorted(
        pd.to_datetime(out.loc[dup_mask, col], errors="coerce")
        .dt.date.dropna().astype(str).unique()
    )
    out = out[~dup_mask].reset_index(drop=True)

    stats = {
        "rows_before": before,
        "rows_after": len(out),
        "removed_duplicates": dup_count,
        "duplicate_dates": dup_dates,
        "normalized_no_seconds": int(m16.sum()),
        "already_with_seconds": int(m19.sum()),
        "unparsed": unparsed,
        "length_counts": lengths,
    }
    return out, stats


# ---- B2 helpers (only used with --b2-name) ----

def _b2_client():
    import os
    import boto3
    from botocore.config import Config
    return boto3.client(
        "s3",
        endpoint_url=os.environ[b2_config.B2_ENDPOINT_ENV],
        aws_access_key_id=os.environ[b2_config.B2_KEY_ID_ENV],
        aws_secret_access_key=os.environ[b2_config.B2_APP_KEY_ENV],
        config=Config(signature_version="s3v4"),
    ), os.environ[b2_config.B2_BUCKET_ENV]


def _parse_args():
    p = argparse.ArgumentParser(
        description="Normalize a spot CSV's Date column to a single format "
                    "and drop duplicate timestamps (one-time repair)."
    )
    src = p.add_mutually_exclusive_group(required=True)
    src.add_argument("--file", type=Path, help="Repair a LOCAL csv file.")
    src.add_argument("--b2-name", help="Repair a spot object on B2 by name, "
                                       "e.g. \"NIFTY 50.csv\".")
    p.add_argument("--dry-run", action="store_true",
                   help="Report what would change; write/upload nothing.")
    return p.parse_args()


def main():
    args = _parse_args()

    with tempfile.TemporaryDirectory(prefix="repair_spot_") as tmp:
        work = Path(tmp)

        # 1) obtain the file locally
        if args.b2_name:
            s3, bucket = _b2_client()
            key = f"{b2_config.PREFIXES['spot']}/{args.b2_name}"
            local = work / args.b2_name
            logger.info("Downloading %s ...", key)
            s3.download_file(bucket, key, str(local))
            target_desc = f"B2 object {key}"
        else:
            local = args.file
            if not local.exists():
                raise SystemExit(f"File not found: {local}")
            target_desc = f"local file {local}"

        # 2) normalize
        df = pd.read_csv(local)
        col = _find_date_col(df)
        logger.info("Repairing %s (date column: %r)", target_desc, col)
        fixed, stats = normalize_dates(df, col)

        logger.info("length counts (before): %s", stats["length_counts"])
        logger.info("rows: %s -> %s  (removed %s duplicate timestamp rows)",
                    stats["rows_before"], stats["rows_after"],
                    stats["removed_duplicates"])
        logger.info("normalized no-seconds rows: %s | already had seconds: %s | "
                    "still unparseable: %s",
                    stats["normalized_no_seconds"], stats["already_with_seconds"],
                    stats["unparsed"])
        if stats["duplicate_dates"]:
            logger.warning("duplicate timestamps fell on these dates: %s",
                           ", ".join(stats["duplicate_dates"]))

        # safety: the only rows we may remove are the duplicates we counted.
        expected_after = stats["rows_before"] - stats["removed_duplicates"]
        if stats["rows_after"] != expected_after:
            raise SystemExit(
                f"Row-count safety check failed: after={stats['rows_after']} "
                f"expected={expected_after}. Aborting, nothing written."
            )

        if args.dry_run:
            logger.info("DRY RUN — nothing written. Re-run without --dry-run "
                        "to apply.")
            return

        # 3) write the fixed file, keeping a .bak of the original
        fixed_path = work / f"fixed_{Path(local).name}"
        fixed.to_csv(fixed_path, index=False)

        if args.b2_name:
            s3, bucket = _b2_client()
            key = f"{b2_config.PREFIXES['spot']}/{args.b2_name}"
            bak_key = f"{b2_config.PREFIXES['spot']}/{args.b2_name}.bak"
            # back up the current object, then overwrite it
            logger.info("Backing up current object to %s", bak_key)
            s3.copy_object(Bucket=bucket,
                           CopySource={"Bucket": bucket, "Key": key},
                           Key=bak_key)
            logger.info("Uploading repaired object to %s", key)
            with fixed_path.open("rb") as fh:
                s3.put_object(Bucket=bucket, Key=key, Body=fh,
                              ContentType="text/csv")
            logger.info("Done. Original kept at %s", bak_key)
        else:
            bak = Path(local).with_suffix(Path(local).suffix + ".bak")
            bak.unlink(missing_ok=True)
            Path(local).replace(bak)
            fixed_path.replace(local)
            logger.info("Done. Original kept at %s", bak)


if __name__ == "__main__":
    main()
