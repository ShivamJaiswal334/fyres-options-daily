"""OFFLINE rollup: append B2 monthly files into LOCAL per-year files.

Run this on your own machine, whenever you like (e.g. once a month). It:

  1. downloads a month's small monthly files from B2
     (NSE options, BSE options, futures),
  2. checks, PER TRADING DAY, whether that day is already in your local
     per-year file,
  3. skips any day that is already present (reporting exactly which dates
     were duplicates and their row counts), and
  4. appends only the new days into the local per-year file, written with
     the same tight parquet layout used everywhere else.

A small sidecar next to each year file, ".<name>.months.json", records the
months already rolled in, so re-running a month is a fast no-op. Duplicate
protection does NOT rely on the sidecar alone — it also checks the actual
dates in the file, so a lost sidecar can never cause double-counting.

The big per-year file lives only on your machine; B2 keeps just the small
monthly files. Nothing here uploads to B2.

Examples
--------
    # roll September 2026 into local year files (default folder)
    python local_yearly_append.py --year 2026 --month 9

    # several months at once, into a chosen folder
    python local_yearly_append.py --year 2026 --month 8 --month 9 ^
        --local-dir D:/market_data

    # preview only: download + report duplicates, write nothing
    python local_yearly_append.py --year 2026 --month 9 --dry-run
"""

from __future__ import annotations

import argparse
import calendar
import json
import logging
import tempfile
from datetime import date, datetime, timedelta
from pathlib import Path

import duckdb
from dotenv import load_dotenv

import config
import b2_config
from b2_client import B2Client, B2Error
from nse_holidays import is_nse_holiday, get_holiday_name

# Reuse the proven, storage-agnostic parquet helpers from drive_sync.
from drive_sync import (
    _sql_literal,
    _sql_ident,
    parquet_row_count,
    parquet_columns,
    _PARQUET_WRITE_OPTIONS,
)

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)
logger = logging.getLogger("local_yearly_append")


# Default local folder for the per-year "source of truth" files. Kept inside
# the project but git-ignored. Override with --local-dir.
DEFAULT_LOCAL_DIR = Path("local_archive")

# The three data kinds rolled up (spot stays cumulative on B2, not here).
KINDS = ["options_nse", "options_bse", "futures"]

# Folder each kind's monthly file lives under on B2.
KIND_PREFIX = {
    "options_nse": "options",
    "options_bse": "options",
    "futures": "futures",
}

# Natural-key columns per kind (used only for row-identity sanity, the
# date-level skip below is what prevents duplicates).
DATE_COLUMN = "Date"


# ============================================================
# SIDECAR (months already rolled in)  — Option A
# ============================================================

def months_sidecar_path(year_file: Path) -> Path:
    return year_file.with_name(f".{year_file.name}.months.json")


def read_months(year_file: Path) -> set[str]:
    path = months_sidecar_path(year_file)
    if not path.exists():
        return set()
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError:
        logger.warning("Months sidecar unreadable — treating as empty: %s", path)
        return set()
    return {str(m) for m in data} if isinstance(data, list) else set()


def write_months(year_file: Path, months: set[str]):
    path = months_sidecar_path(year_file)
    path.write_text(json.dumps(sorted(months)), encoding="utf-8")


# ============================================================
# DATE-LEVEL DUPLICATE DETECTION + APPEND
# ============================================================

def dates_in_parquet(path: Path) -> set[str]:
    """Distinct trading dates (as YYYY-MM-DD strings) present in a parquet."""
    cols = parquet_columns(path)
    if DATE_COLUMN not in cols:
        return set()
    query = (
        f"select distinct cast({_sql_ident(DATE_COLUMN)} as date)::varchar "
        f"from read_parquet({_sql_literal(path)})"
    )
    with duckdb.connect() as con:
        return {row[0] for row in con.execute(query).fetchall()}


def expected_trading_days(year: int, month: int) -> list[str]:
    """NSE trading days expected in a month (YYYY-MM-DD strings).

    A trading day is a weekday (Mon-Fri) that is not an NSE F&O holiday. For
    the CURRENT month, days after today are not expected yet, so future dates
    are excluded (they aren't "missing", they just haven't happened).
    """
    today = datetime.now(config.IST).date()
    _, last_day = calendar.monthrange(year, month)
    days = []
    d = date(year, month, 1)
    end = date(year, month, last_day)
    while d <= end:
        if d <= today and d.weekday() < 5 and not is_nse_holiday(d):
            days.append(d.isoformat())
        d += timedelta(days=1)
    return days


def report_missing_days(year: int, month: int, present_dates: set[str]):
    """Warn (only) about NSE trading days missing from the month's data.

    Purely informational — it never fails the run. Holidays and weekends are
    not counted as missing; future dates in the current month are excluded.
    """
    expected = expected_trading_days(year, month)
    if not expected:
        return []
    missing = sorted(set(expected) - set(present_dates))
    if missing:
        logger.warning(
            "   MISSING trading day(s) for %s-%02d (%s of %s expected absent): %s",
            year, month, len(missing), len(expected), ", ".join(missing),
        )
    else:
        logger.info("   completeness OK: all %s expected trading day(s) present.",
                    len(expected))
    return missing


def append_month_into_year(month_file: Path, year_file: Path, out_file: Path,
                           skip_dates: set[str]) -> dict:
    """Append month_file into year_file, EXCLUDING skip_dates from the month.

    Existing year rows always win. Only month rows whose Date is not already
    in the year file are added. Output is written sorted + tightly
    compressed, and must never end up smaller than the year file.
    """
    before = 0 if year_file is None or not year_file.exists() else parquet_row_count(year_file)

    # Build a predicate that keeps only NEW dates from the month file.
    if skip_dates:
        skip_list = ", ".join(
            f"cast({_sql_literal(d)} as date)" for d in sorted(skip_dates)
        )
        new_days_filter = (
            f"where cast({_sql_ident(DATE_COLUMN)} as date) not in ({skip_list})"
        )
    else:
        new_days_filter = ""

    month_select = (
        f"select * from read_parquet({_sql_literal(month_file)}) {new_days_filter}"
    )

    if year_file is not None and year_file.exists():
        year_select = f"select * from read_parquet({_sql_literal(year_file)})"
        # union by name so a slightly different column order can't misalign.
        source = f"{year_select} union all by name {month_select}"
        order_cols = _year_order_columns(year_file)
    else:
        source = month_select
        order_cols = _year_order_columns(month_file)

    order_by = f"order by {order_cols}" if order_cols else ""

    query = f"""
        copy (
            {source}
            {order_by}
        )
        to {_sql_literal(out_file)}
        {_PARQUET_WRITE_OPTIONS}
    """
    with duckdb.connect() as con:
        con.execute(query)

    after = parquet_row_count(out_file)
    if after < before:
        raise B2Error(
            f"Local append lost rows for {year_file.name}: before={before}, "
            f"after={after}. Refusing to overwrite the local year file."
        )
    return {"before": before, "after": after, "added": after - before}


def _year_order_columns(path: Path) -> str:
    """Sort key for tight compression: Ticker, Date, Time when present."""
    cols = parquet_columns(path)
    wanted = [c for c in ("Ticker", "Date", "Time") if c in cols]
    return ", ".join(_sql_ident(c) for c in wanted)


# ============================================================
# ONE KIND, ONE MONTH
# ============================================================

def rollup_kind_month(b2: B2Client, kind: str, year: int, month: int,
                      local_dir: Path, work_dir: Path,
                      dry_run: bool = False, force: bool = False) -> dict:
    month_tag = f"{year}-{month:02d}"
    prefix = b2_config.PREFIXES[KIND_PREFIX[kind]]
    month_name = b2_config.monthly_filename(kind, year, month)
    year_name = b2_config.YEARLY_FILES[kind].format(year=year)
    year_file = local_dir / year_name

    logger.info("── %s  [%s]  ->  local %s", month_name, month_tag, year_name)

    # 0) sidecar fast-path
    merged_months = read_months(year_file)
    if month_tag in merged_months and not force:
        logger.info("   month %s already rolled in — skipping (use --force to redo).",
                    month_tag)
        return {"kind": kind, "month": month_tag, "status": "already_rolled",
                "added": 0}

    # 1) download the monthly file from B2
    month_key = b2.find_file(prefix, month_name)
    if not month_key:
        logger.info("   no B2 monthly file %s/%s — nothing to roll up.",
                    prefix, month_name)
        return {"kind": kind, "month": month_tag, "status": "no_source",
                "added": 0}

    downloaded = work_dir / month_name
    b2.download_file(month_key, downloaded)
    month_rows = parquet_row_count(downloaded)
    month_dates = dates_in_parquet(downloaded)
    logger.info("   downloaded %s rows across %s day(s): %s",
                month_rows, len(month_dates),
                ", ".join(sorted(month_dates)) or "none")

    # 2) per-day duplicate detection against the local year file
    existing_dates = dates_in_parquet(year_file) if year_file.exists() else set()
    duplicate_dates = sorted(month_dates & existing_dates)
    new_dates = sorted(month_dates - existing_dates)

    # 2a) completeness check (WARNING ONLY): which NSE trading days for this
    # month are absent from BOTH the month file and the local year file.
    # Weekends/holidays and future dates are not counted as missing.
    covered_dates = month_dates | existing_dates
    missing_dates = report_missing_days(year, month, covered_dates)

    if duplicate_dates:
        logger.warning(
            "   DUPLICATE day(s) already in %s — will be SKIPPED: %s",
            year_name, ", ".join(duplicate_dates),
        )
    if not new_dates:
        logger.info("   no new days to add for %s (all %s day(s) already present).",
                    month_tag, len(duplicate_dates))
        # Record the month as handled so future runs skip fast.
        if not dry_run:
            merged_months.add(month_tag)
            write_months(year_file, merged_months)
        return {"kind": kind, "month": month_tag, "status": "all_duplicates",
                "added": 0, "duplicate_dates": duplicate_dates,
                "new_dates": [], "missing_dates": missing_dates}

    logger.info("   new day(s) to add: %s", ", ".join(new_dates))

    if dry_run:
        logger.info("   dry run — not writing the local year file.")
        return {"kind": kind, "month": month_tag, "status": "dry_run",
                "added": 0, "duplicate_dates": duplicate_dates,
                "new_dates": new_dates, "missing_dates": missing_dates}

    # 3) append the new days into the local year file (atomic temp -> replace)
    local_dir.mkdir(parents=True, exist_ok=True)
    tmp_out = work_dir / f"merged_{year_name}"
    stats = append_month_into_year(
        downloaded, year_file if year_file.exists() else None,
        tmp_out, skip_dates=set(duplicate_dates),
    )

    # verify then move into place
    if parquet_row_count(tmp_out) != stats["after"]:
        raise B2Error(f"Read-back mismatch writing {year_name}")
    tmp_out.replace(year_file)

    # 4) update the months sidecar
    merged_months.add(month_tag)
    write_months(year_file, merged_months)

    logger.info("   rows: %s -> %s (+%s) | new days=%s | skipped dupes=%s",
                stats["before"], stats["after"], stats["added"],
                len(new_dates), len(duplicate_dates))

    return {"kind": kind, "month": month_tag, "status": "appended",
            "added": stats["added"], "rows_before": stats["before"],
            "rows_after": stats["after"], "duplicate_dates": duplicate_dates,
            "new_dates": new_dates, "missing_dates": missing_dates}


# ============================================================
# ENTRY POINT
# ============================================================

def rollup(year: int, months: list[int], local_dir: Path,
           b2: B2Client | None = None, dry_run: bool = False,
           force: bool = False, kinds: list[str] | None = None) -> dict:
    if not b2_config.configured():
        raise B2Error(
            "B2 is not configured. Set B2_KEY_ID, B2_APP_KEY, B2_BUCKET and "
            "B2_ENDPOINT (see B2_SETUP.md)."
        )
    kinds = kinds or KINDS
    b2 = b2 or B2Client()
    results = []
    errors = {}

    with tempfile.TemporaryDirectory(prefix="local_rollup_") as tmp:
        work_dir = Path(tmp)
        for month in months:
            for kind in kinds:
                label = f"{kind} {year}-{month:02d}"
                try:
                    results.append(rollup_kind_month(
                        b2, kind, year, month, local_dir, work_dir,
                        dry_run=dry_run, force=force,
                    ))
                except Exception as error:  # noqa: BLE001 - isolate per file
                    logger.error("Failed to roll up %s: %s", label, error)
                    errors[label] = str(error)

    # summary
    logger.info("=" * 60)
    total_added = sum(r.get("added", 0) for r in results)
    dup_days = sorted({
        d for r in results for d in r.get("duplicate_dates", [])
    })
    missing_days = sorted({
        d for r in results for d in r.get("missing_dates", [])
    })
    logger.info("Local rollup: %s ok, %s failed, +%s rows total",
                len(results), len(errors), total_added)
    if dup_days:
        logger.warning("Duplicate days skipped across all files: %s",
                       ", ".join(dup_days))
    if missing_days:
        logger.warning("MISSING trading days (not in any rolled data): %s",
                       ", ".join(missing_days))
    else:
        logger.info("No missing trading days detected for the rolled month(s).")
    return {"results": results, "errors": errors,
            "duplicate_days": dup_days, "missing_days": missing_days,
            "added": total_added}


def _parse_args():
    parser = argparse.ArgumentParser(
        description="Append B2 monthly files into LOCAL per-year files, "
                    "skipping (and reporting) any duplicate days."
    )
    parser.add_argument("--year", type=int, required=True,
                        help="Year of the monthly file(s), e.g. 2026.")
    parser.add_argument("--month", type=int, action="append", required=True,
                        help="Month number 1-12. Repeat for several months.")
    parser.add_argument("--local-dir", type=Path, default=DEFAULT_LOCAL_DIR,
                        help=f"Folder for local year files (default: {DEFAULT_LOCAL_DIR}).")
    parser.add_argument("--kind", action="append", choices=KINDS,
                        help="Limit to specific kinds. Repeat. Default: all.")
    parser.add_argument("--dry-run", action="store_true",
                        help="Download + report duplicates, but write nothing.")
    parser.add_argument("--force", action="store_true",
                        help="Re-process a month even if the sidecar says it "
                             "was already rolled in (duplicate days are still "
                             "skipped).")
    return parser.parse_args()


def main():
    args = _parse_args()
    for m in args.month:
        if not 1 <= m <= 12:
            raise SystemExit(f"--month must be 1-12, got {m}")

    summary = rollup(
        year=args.year, months=args.month, local_dir=args.local_dir,
        dry_run=args.dry_run, force=args.force, kinds=args.kind,
    )
    if summary["errors"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
