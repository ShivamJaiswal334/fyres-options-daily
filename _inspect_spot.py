"""Read-only: inspect the big spot CSVs on B2 to explain the append behavior.

Downloads each spot file, and reports:
  - columns / header
  - total rows
  - timestamp column format (first + last values)
  - duplicate-timestamp count (the killer for dedup)
  - whether a given date (default: latest daily file date) is already present
Writes nothing back to B2.
"""
import os
import sys
import tempfile
from pathlib import Path

import pandas as pd
from dotenv import load_dotenv
import boto3
from botocore.config import Config

import b2_config

load_dotenv()

CHECK_DATE = sys.argv[1] if len(sys.argv) > 1 else "2026-09-04"

s3 = boto3.client(
    "s3",
    endpoint_url=os.environ["B2_ENDPOINT"],
    aws_access_key_id=os.environ["B2_KEY_ID"],
    aws_secret_access_key=os.environ["B2_APP_KEY"],
    config=Config(signature_version="s3v4"),
)
bucket = os.environ["B2_BUCKET"]
prefix = b2_config.PREFIXES["spot"]

with tempfile.TemporaryDirectory() as tmp:
    for inst, name in b2_config.SPOT_FILES.items():
        key = f"{prefix}/{name}"
        local = Path(tmp) / name
        try:
            s3.download_file(bucket, key, str(local))
        except Exception as e:
            print(f"\n=== {name} ===\n  COULD NOT DOWNLOAD: {e}")
            continue

        df = pd.read_csv(local)
        cols = list(df.columns)
        print(f"\n=== {name}  ({inst}) ===")
        print("  columns   :", cols)
        print("  rows      :", len(df))

        # find the datetime-ish column
        ts_col = None
        for c in ("timestamp", "Date", "datetime", "Datetime", "DateTime"):
            if c in cols:
                ts_col = c
                break
        if ts_col is None:
            print("  !! no timestamp/Date column recognised — schema mismatch")
            continue

        print(f"  ts column : {ts_col!r}")
        print("  first     :", repr(df[ts_col].iloc[0]))
        print("  last      :", repr(df[ts_col].iloc[-1]))

        # duplicate timestamps within the big file
        dups = df.duplicated(subset=[ts_col]).sum()
        print("  duplicate timestamps in file:", dups)

        # is CHECK_DATE already present?
        parsed = pd.to_datetime(df[ts_col], errors="coerce")
        n_bad = parsed.isna().sum()
        if n_bad:
            print(f"  !! {n_bad} timestamp value(s) could not be parsed")
        on_date = (parsed.dt.date.astype(str) == CHECK_DATE).sum()
        print(f"  rows already on {CHECK_DATE}: {on_date}")

        # Show sample raw values that pandas FAILED to parse, so we know the
        # exact stray formats to normalize.
        bad_mask = parsed.isna() & df[ts_col].notna()
        if bad_mask.any():
            samples = df.loc[bad_mask, ts_col].astype(str).unique()[:10]
            print("  sample UNPARSEABLE values:", list(samples))
        # Distribution of string lengths (16 = 'YYYY-MM-DD HH:MM', 19 = with :SS)
        lengths = df[ts_col].astype(str).str.len().value_counts().to_dict()
        print("  ts string-length counts:", lengths)
