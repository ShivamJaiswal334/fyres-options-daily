r"""OFFLINE, local-only: append day/random parquet files into a year file.

Dead simple and has nothing to do with B2. You point it at:

  * an INPUT folder that holds parquet files (daily files, backfills, or any
    parquet with a `Date` column — any number of them), and
  * an existing YEAR parquet file (your 2026 source of truth),

and it appends the input rows into the year file, safely:

  * DUPLICATE protection — any trading day already present in the year file
    is skipped and reported (no double-counting), on the Date column.
  * MISSING-day validation — warns which NSE trading days are absent, so you
    can see gaps at a glance (weekends/holidays and future dates excluded).
  * Never shrinks the year file; writes tight parquet (sorted, zstd-19, 1M
    row groups); writes atomically and keeps a .bak of the previous version.

Examples
--------
    # append every parquet in .\incoming into my 2026 options file
    python append_to_yearly.py --input-dir .\incoming ^
        --year-file .\local_archive\NSE_INDEX_OPTIONS_2026.parquet

    # preview only (report duplicates + missing days, write nothing)
    python append_to_yearly.py --input-dir .\incoming ^
        --year-file .\local_archive\NSE_INDEX_OPTIONS_2026.parquet --dry-run

    # limit the missing-day check to a specific month (else it infers from data)
    python append_to_yearly.py --input-dir .\incoming ^
        --year-file .\INDEX_FUTURES_2026.parquet --month 2026-08
"""

from __future__ import annotations

import argparse
import calendar
import logging
from datetime import date, datetime, timedelta
from pathlib import Path

import duckdb

import config
from drive_sync import (
    _sql_literal,
    _sql_ident,
    parquet_row_count,
    parquet_columns,
    _PARQUET_WRITE_OPTIONS,
)
from nse_holidays import is_nse_holiday

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)
logger = logging.getLogger("append_to_yearly")

DATE_COLUMN = "Date"


# ============================================================
# DATE HELPERS
# ============================================================

def dates_in_parquet(path: Path) -> set[str]:
    """Distinct trading dates (YYYY-MM-DD) in a parquet with a Date column."""
    if not Path(path).exists():
        return set()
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
    """NSE trading days in a month: weekdays that aren't holidays, up to today."""
    today = datetime.now(config.IST).date()
    _, last = calendar.monthrange(year, month)
    out = []
    d = date(year, month, 1)
    while d <= date(year, month, last):
        if d <= today and d.weekday() < 5 and not is_nse_holiday(d):
            out.append(d.isoformat())
        d += timedelta(days=1)
    return out


def months_covered(dates: set[str]) -> list[tuple[int, int]]:
    """Distinct (year, month) pairs present in a set of ISO date strings."""
    pairs = set()
    for s in dates:
        try:
            dd = date.fromisoformat(s)
            pairs.add((dd.year, dd.month))
        except ValueError:
            continue
    return sorted(pairs)


# ============================================================
# CORE APPEND
# ============================================================

def collect_input_files(input_dir: Path) -> list[Path]:
    """Every *.parquet under input_dir (recursively), sorted, temp files skipped."""
    files = sorted(
        p for p in input_dir.rglob("*.parquet")
        if not p.name.endswith(".tmp") and not p.name.startswith(".")
    )
    return files


def append_inputs_into_year(input_files: list[Path], year_file: Path,
                            out_file: Path, skip_dates: set[str]) -> dict:
    """Union all input files onto the year file, excluding skip_dates.

    Existing year rows win; input rows whose Date is already present are
    dropped. Output is unioned BY NAME (tolerates column-order differences),
    sorted for compression, and must not end up smaller than the year file.
    """
    before = parquet_row_count(year_file) if year_file.exists() else 0

    if skip_dates:
        skip_list = ", ".join(
            f"cast({_sql_literal(d)} as date)" for d in sorted(skip_dates)
        )
        day_filter = (
            f"where cast({_sql_ident(DATE_COLUMN)} as date) not in ({skip_list})"
        )
    else:
        day_filter = ""

    # Each input file becomes a filtered SELECT; union them all by name.
    input_selects = [
        f"select * from read_parquet({_sql_literal(f)}) {day_filter}"
        for f in input_files
    ]
    inputs_sql = " union all by name ".join(input_selects)

    if year_file.exists():
        year_sql = f"select * from read_parquet({_sql_literal(year_file)})"
        source = f"{year_sql} union all by name {inputs_sql}"
        order_cols = _order_columns(year_file)
    else:
        source = inputs_sql
        order_cols = _order_columns(input_files[0])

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
        raise RuntimeError(
            f"Append would shrink the year file (before={before}, after={after}). "
            "Refusing to overwrite. Check the input files' schema."
        )
    return {"before": before, "after": after, "added": after - before}


def _order_columns(path: Path) -> str:
    cols = parquet_columns(path)
    wanted = [c for c in ("Ticker", "Date", "Time") if c in cols]
    return ", ".join(_sql_ident(c) for c in wanted)


# ============================================================
# MAIN FLOW
# ============================================================

def run(input_dir: Path, year_file: Path, dry_run: bool = False,
        month_filter: str | None = None) -> dict:
    input_dir = Path(input_dir)
    year_file = Path(year_file)

    if not input_dir.is_dir():
        raise SystemExit(f"Input folder not found: {input_dir}")

    input_files = collect_input_files(input_dir)
    if not input_files:
        raise SystemExit(f"No .parquet files found in {input_dir}")

    logger.info("Input folder : %s  (%s parquet file(s))", input_dir, len(input_files))
    logger.info("Year file    : %s%s", year_file,
                "" if year_file.exists() else "  (will be created)")

    # dates present in the inputs and in the year file
    input_dates: set[str] = set()
    for f in input_files:
        input_dates |= dates_in_parquet(f)
    if not input_dates:
        raise SystemExit(
            "Input files have no usable 'Date' column / dates — nothing to append."
        )
    year_dates = dates_in_parquet(year_file)

    logger.info("Input covers %s day(s): %s", len(input_dates),
                ", ".join(sorted(input_dates)))

    # duplicate detection
    duplicate_dates = sorted(input_dates & year_dates)
    new_dates = sorted(input_dates - year_dates)
    if duplicate_dates:
        logger.warning("DUPLICATE day(s) already in year file — will be SKIPPED: %s",
                       ", ".join(duplicate_dates))
    if new_dates:
        logger.info("NEW day(s) to append: %s", ", ".join(new_dates))
    else:
        logger.info("No new days to append (all input days already present).")

    # missing-day validation (warning only)
    covered = input_dates | year_dates
    if month_filter:
        y, m = _parse_month(month_filter)
        month_pairs = [(y, m)]
    else:
        # infer the months present in the INPUT so we validate what you're adding
        month_pairs = months_covered(input_dates)
    all_missing: list[str] = []
    for (y, m) in month_pairs:
        expected = expected_trading_days(y, m)
        if not expected:
            continue
        missing = sorted(set(expected) - covered)
        if missing:
            logger.warning("MISSING trading day(s) in %s-%02d (%s of %s absent): %s",
                           y, m, len(missing), len(expected), ", ".join(missing))
            all_missing.extend(missing)
        else:
            logger.info("Completeness OK for %s-%02d: all %s trading day(s) present.",
                        y, m, len(expected))

    if not new_dates:
        return {"added": 0, "duplicate_days": duplicate_dates,
                "missing_days": sorted(set(all_missing)), "status": "nothing_new"}

    if dry_run:
        logger.info("Dry run — not writing the year file.")
        return {"added": 0, "duplicate_days": duplicate_dates,
                "new_days": new_dates, "missing_days": sorted(set(all_missing)),
                "status": "dry_run"}

    # write atomically: temp -> verify -> replace, keeping a .bak
    year_file.parent.mkdir(parents=True, exist_ok=True)
    tmp_out = year_file.with_suffix(year_file.suffix + ".tmp")
    stats = append_inputs_into_year(
        input_files, year_file, tmp_out, skip_dates=set(duplicate_dates)
    )
    if parquet_row_count(tmp_out) != stats["after"]:
        tmp_out.unlink(missing_ok=True)
        raise RuntimeError("Read-back mismatch — aborting, year file untouched.")

    if year_file.exists():
        backup = year_file.with_suffix(year_file.suffix + ".bak")
        backup.unlink(missing_ok=True)
        year_file.replace(backup)
        logger.info("Previous year file backed up to %s", backup.name)
    tmp_out.replace(year_file)

    logger.info("DONE: rows %s -> %s (+%s) | new days=%s | skipped dupes=%s",
                stats["before"], stats["after"], stats["added"],
                len(new_dates), len(duplicate_dates))

    return {"added": stats["added"], "rows_before": stats["before"],
            "rows_after": stats["after"], "duplicate_days": duplicate_dates,
            "new_days": new_dates, "missing_days": sorted(set(all_missing)),
            "status": "appended"}


def _parse_month(value: str) -> tuple[int, int]:
    try:
        parts = value.split("-")
        return int(parts[0]), int(parts[1])
    except Exception as error:  # noqa: BLE001
        raise SystemExit(f"--month must be YYYY-MM, got {value!r}") from error


def _parse_args():
    p = argparse.ArgumentParser(
        description="Append local parquet day/random files into an existing "
                    "year parquet file. Skips duplicate days and warns about "
                    "missing NSE trading days. Fully offline (no B2)."
    )
    p.add_argument("--input-dir", type=Path, required=True,
                   help="Folder containing parquet files to append (searched recursively).")
    p.add_argument("--year-file", type=Path, required=True,
                   help="The existing year parquet file to append into (created if absent).")
    p.add_argument("--month", help="Optional YYYY-MM to scope the missing-day "
                                   "check. Default: infer from the input files.")
    p.add_argument("--dry-run", action="store_true",
                   help="Report duplicates + missing days but write nothing.")
    return p.parse_args()


def main():
    args = _parse_args()
    summary = run(args.input_dir, args.year_file,
                  dry_run=args.dry_run, month_filter=args.month)
    logger.info("=" * 60)
    logger.info("Summary: %s | added=%s | duplicates=%s | missing=%s",
                summary["status"], summary.get("added", 0),
                len(summary.get("duplicate_days", [])),
                len(summary.get("missing_days", [])))


if __name__ == "__main__":
    main()
