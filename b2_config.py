"""Single source of truth for every Backblaze B2 setting.

B2 is used through its S3-compatible API (boto3), so nothing here is
Google-specific. Credentials are read at runtime from environment variables
(GitHub secrets in CI; a local .env otherwise) — nothing secret lives in
this file.

Why B2 instead of Google Drive:
  * A B2 bucket has real object storage with no per-identity quota quirks
    (unlike a Google service account on a personal Gmail, which cannot
    create files). Creating and overwriting the per-year files just works.
  * The S3 API authenticates with a key id + secret — no browser, no OAuth
    consent, so GitHub Actions runs fully unattended with two secrets.

Layout in the bucket (one "folder" = one key prefix):

    <PREFIX_OPTIONS>/NSE_INDEX_OPTIONS_<year>.parquet
    <PREFIX_OPTIONS>/BSE_INDEX_OPTIONS_<year>.parquet
    <PREFIX_FUTURES>/INDEX_FUTURES_<year>.parquet
    <PREFIX_SPOT>/Nifty 50.csv  (and Nifty Bank.csv, Sensex.csv)
    <PREFIX_ARCHIVE>/<date>_<rawfile>            (optional)

Each per-year file gets a hidden ".<name>.dates.json" sidecar in the same
prefix, exactly as the Drive layer did — so idempotency is unchanged.
"""

from __future__ import annotations

import os


# ============================================================
# 1) BUCKET + CONNECTION  (all via environment / GitHub secrets)
# ============================================================

# Env var NAMES (not the values). Set these as GitHub secrets / in .env:
#   B2_KEY_ID        - the application key ID
#   B2_APP_KEY       - the application key secret
#   B2_BUCKET        - the bucket name
#   B2_ENDPOINT      - the S3 endpoint for your bucket's region, e.g.
#                      https://s3.us-west-004.backblazeb2.com
B2_KEY_ID_ENV = "B2_KEY_ID"
B2_APP_KEY_ENV = "B2_APP_KEY"
B2_BUCKET_ENV = "B2_BUCKET"
B2_ENDPOINT_ENV = "B2_ENDPOINT"


def bucket_name() -> str:
    return os.getenv(B2_BUCKET_ENV, "")


# ============================================================
# 2) KEY PREFIXES  ("folders" inside the bucket)
#
# Change these if you want a different layout. Trailing slash optional;
# it is normalized in the client. Leave ARCHIVE empty ("") to disable
# archiving of raw per-day files.
# ============================================================

PREFIXES = {
    "options": "Options Data",
    "futures": "Futures Data",
    "spot": "Spot Data",
}

ARCHIVE_PREFIX = "Archive"


# ============================================================
# 3) PER-YEAR "SOURCE OF TRUTH" FILE NAMES  (unchanged from Drive)
# ============================================================

# ------------------------------------------------------------
# MONTHLY files — what the DAILY B2 job writes to.
#
# Options (NSE/BSE) and futures are appended into a new file PER CALENDAR
# MONTH, e.g. NSE_INDEX_OPTIONS_2026-09.parquet. Each daily download/upload
# only touches the current month (a few MB), so the Backblaze free
# bandwidth/transaction caps are never breached by rewriting a full-year
# file. A new month automatically starts a fresh file.
#
# The big per-year file is NOT kept on B2 in this model. It is built and
# stored on your LOCAL machine by local_yearly_append.py, which downloads
# the small monthly files and appends them into the local year file.
# ------------------------------------------------------------

MONTHLY_FILES = {
    "options_nse": "NSE_INDEX_OPTIONS_{year}-{month:02d}.parquet",
    "options_bse": "BSE_INDEX_OPTIONS_{year}-{month:02d}.parquet",
    "futures": "INDEX_FUTURES_{year}-{month:02d}.parquet",
}

# Per-year file names — used ONLY by the local rollup
# (local_yearly_append.py) to name the LOCAL year file. Not written to B2 in
# the monthly model.
YEARLY_FILES = {
    "options_nse": "NSE_INDEX_OPTIONS_{year}.parquet",
    "options_bse": "BSE_INDEX_OPTIONS_{year}.parquet",
    "futures": "INDEX_FUTURES_{year}.parquet",
}

# Spot keeps one cumulative CSV per index across all history (no year, no
# month) — it is small, so it is appended directly to the single file as
# before. NOTE: these MUST match the exact object names in the bucket. B2/S3
# keys are case-sensitive, so "Nifty 50.csv" != "NIFTY 50.csv". The
# historical spot files in this bucket are uppercase.
SPOT_FILES = {
    "NIFTY": "NIFTY 50.csv",
    "BANKNIFTY": "NIFTY BANK.csv",
    "SENSEX": "SENSEX.csv",
}


def monthly_filename(kind: str, year: int, month: int) -> str:
    """Resolve a monthly file name, e.g. monthly_filename('futures', 2026, 9)."""
    try:
        pattern = MONTHLY_FILES[kind]
    except KeyError as error:
        raise KeyError(f"Unknown monthly file kind: {kind}") from error
    return pattern.format(year=year, month=month)


# ============================================================
# 4) DE-DUPLICATION KEYS  (unchanged from Drive)
#
# A row is a duplicate if it matches an existing row on every key column,
# making re-runs safe even if the .dates.json sidecar is lost.
# ============================================================

DEDUP_KEYS = {
    "options": ["Ticker", "Date", "Time"],
    "futures": ["Ticker", "Date", "Time"],
    "spot": ["timestamp"],
}


def yearly_filename(kind: str, year: int) -> str:
    """Resolve a per-year file name, e.g. yearly_filename('futures', 2026)."""
    try:
        pattern = YEARLY_FILES[kind]
    except KeyError as error:
        raise KeyError(f"Unknown yearly file kind: {kind}") from error
    return pattern.format(year=year)


def configured() -> bool:
    """True only when the four required env vars are all present."""
    return all(
        os.getenv(name)
        for name in (B2_KEY_ID_ENV, B2_APP_KEY_ENV, B2_BUCKET_ENV, B2_ENDPOINT_ENV)
    )


def archive_configured() -> bool:
    """True when an archive prefix is set (non-empty)."""
    return bool(ARCHIVE_PREFIX)
