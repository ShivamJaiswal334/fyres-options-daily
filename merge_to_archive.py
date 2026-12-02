"""Manual Batch Archive Merger & File Relocation Tool.

Features:
- Scans data/incoming/ for pending date folders.
- Merges all pending daily parquet and CSV files into master yearly archives
  under archive/indices/, archive/stocks/, and archive/mcx/.
- Low-memory streaming via DuckDB (capped at 400MB RAM for Oracle Free Tier 1GB VM).
- Automatic year roll-over (2026, 2027, etc.) based on data timestamps.
- Detailed before/after row count logging and duplicate elimination.
- Relocates successfully merged folders from data/incoming/ to data/processed/.
- Sends Telegram completion notification.
- Supports --dry-run mode for zero-risk inspection.

Usage:
  python merge_to_archive.py              # Merges all pending dates
  python merge_to_archive.py --dry-run    # Preview merge without changes
  python merge_to_archive.py --date 2026-11-20
"""

from __future__ import annotations

import argparse
import logging
import os
import shutil
import time
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

import duckdb
import pandas as pd

import audit_journal
import config
import send_to_telegram
from fyers_common import pipeline_lock

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)
logger = logging.getLogger("merge_to_archive")


def get_pending_incoming_dates() -> list[str]:
    """Find all date=YYYY-MM-DD folders under data/incoming/."""
    incoming_dir = config.DATA_INCOMING_DIR
    if not incoming_dir.exists():
        return []

    date_folders = []
    for item in sorted(incoming_dir.iterdir()):
        if item.is_dir() and item.name.startswith("date="):
            date_str = item.name.replace("date=", "")
            date_folders.append(date_str)
    return date_folders


class ArchiveMerger:
    def __init__(self, dry_run: bool = False):
        self.dry_run = dry_run
        self.con = duckdb.connect(database=":memory:")
        # Oracle Standard.E2.1.Micro memory bounds (1 GB RAM)
        self.con.execute("PRAGMA max_memory = '400MB';")
        self.con.execute("PRAGMA threads = 1;")

    def get_existing_row_count(self, parquet_path: Path) -> int:
        if not parquet_path.exists():
            return 0
        try:
            res = self.con.execute(f"SELECT COUNT(*) FROM read_parquet('{parquet_path}')").fetchone()
            return res[0] if res else 0
        except Exception:
            return 0

    def merge_parquet_dataset(
        self,
        incoming_files: list[Path],
        archive_dir: Path,
        file_prefix: str,
        dedup_keys: list[str],
        sort_keys: list[str],
    ) -> dict[str, int]:
        """Merge a list of daily parquet files into the matching yearly archive file."""
        if not incoming_files:
            return {"before_rows": 0, "added_rows": 0, "after_rows": 0}

        archive_dir.mkdir(parents=True, exist_ok=True)

        # Inspect incoming files to determine target year(s)
        files_str = ", ".join(f"'{p}'" for p in incoming_files)
        years = [
            r[0] for r in self.con.execute(
                f"SELECT DISTINCT EXTRACT(year FROM Date::DATE)::INT FROM read_parquet([{files_str}])"
            ).fetchall()
        ]

        stats_summary = {"before_rows": 0, "added_rows": 0, "after_rows": 0}

        for yr in sorted(years):
            master_file = archive_dir / f"{file_prefix}_{yr}.parquet"
            before_count = self.get_existing_row_count(master_file)

            # Query building
            keys_str = ", ".join(dedup_keys)
            order_str = ", ".join(sort_keys)

            if master_file.exists():
                src_sql = f"""
                    SELECT * FROM read_parquet('{master_file}')
                    UNION ALL
                    SELECT * FROM read_parquet([{files_str}])
                    WHERE EXTRACT(year FROM Date::DATE)::INT = {yr}
                """
            else:
                src_sql = f"""
                    SELECT * FROM read_parquet([{files_str}])
                    WHERE EXTRACT(year FROM Date::DATE)::INT = {yr}
                """

            dedup_sql = f"""
                SELECT * EXCLUDE (rn) FROM (
                    SELECT *, ROW_NUMBER() OVER (
                        PARTITION BY {keys_str} ORDER BY Time DESC
                    ) as rn
                    FROM ({src_sql})
                ) WHERE rn = 1
                ORDER BY {order_str}
            """

            after_count = self.con.execute(f"SELECT COUNT(*) FROM ({dedup_sql})").fetchone()[0]
            added_count = max(0, after_count - before_count)

            logger.info("  [%s_%d.parquet] Before: %d | Added: +%d | After: %d",
                        file_prefix, yr, before_count, added_count, after_count)

            if not self.dry_run and added_count >= 0:
                temp_file = master_file.with_suffix(".tmp")
                self.con.execute(f"""
                    COPY ({dedup_sql}) TO '{temp_file}' (FORMAT PARQUET, COMPRESSION ZSTD);
                """)
                # Read back verify
                v_count = self.con.execute(f"SELECT COUNT(*) FROM read_parquet('{temp_file}')").fetchone()[0]
                if v_count != after_count:
                    temp_file.unlink(missing_ok=True)
                    raise RuntimeError(f"Read-back count mismatch for {master_file}: {v_count} vs {after_count}")
                temp_file.replace(master_file)

            stats_summary["before_rows"] += before_count
            stats_summary["added_rows"] += added_count
            stats_summary["after_rows"] += after_count

        return stats_summary

    def merge_spot_csvs(self, incoming_csvs: list[Path], archive_spot_dir: Path) -> dict[str, int]:
        """Merge daily spot CSV files into cumulative spot history CSVs."""
        if not incoming_csvs:
            return {"before_rows": 0, "added_rows": 0, "after_rows": 0}

        archive_spot_dir.mkdir(parents=True, exist_ok=True)
        by_stem: dict[str, list[Path]] = {}
        for p in incoming_csvs:
            stem = p.stem.replace("spot_", "")
            by_stem.setdefault(stem, []).append(p)

        stats = {"before_rows": 0, "added_rows": 0, "after_rows": 0}

        for stem, paths in by_stem.items():
            master_csv = archive_spot_dir / f"{stem}.csv"
            before_rows = len(pd.read_csv(master_csv)) if master_csv.exists() else 0

            dfs = [pd.read_csv(p) for p in paths]
            if master_csv.exists():
                dfs.insert(0, pd.read_csv(master_csv))

            combined = pd.concat(dfs, ignore_index=True)
            combined = combined.drop_duplicates(subset=["timestamp"], keep="last").sort_values("timestamp").reset_index(drop=True)
            after_rows = len(combined)
            added_rows = max(0, after_rows - before_rows)

            logger.info("  [Spot: %s.csv] Before: %d | Added: +%d | After: %d", stem, before_rows, added_rows, after_rows)

            if not self.dry_run:
                temp_csv = master_csv.with_suffix(".tmp")
                combined.to_csv(temp_csv, index=False)
                temp_csv.replace(master_csv)

            stats["before_rows"] += before_rows
            stats["added_rows"] += added_rows
            stats["after_rows"] += after_rows

        return stats


def relocate_date_folder(date_str: str) -> None:
    """Move date folder from data/incoming/ to data/processed/."""
    src = config.incoming_date_dir(date_str)
    dst = config.processed_date_dir(date_str)

    if not src.exists():
        return

    dst.parent.mkdir(parents=True, exist_ok=True)

    if dst.exists():
        # Merge contents if dst already exists
        for item in src.iterdir():
            target_item = dst / item.name
            if target_item.exists() and item.is_dir():
                for sub in item.iterdir():
                    shutil.move(str(sub), str(target_item / sub.name))
                shutil.rmtree(str(item), ignore_errors=True)
            else:
                shutil.move(str(item), str(target_item))
        shutil.rmtree(str(src), ignore_errors=True)
    else:
        shutil.move(str(src), str(dst))

    logger.info("Relocated: %s -> %s", src, dst)


def _date_verified_in_archive(date_str: str) -> bool:
    """Return True only if date_str has >= 1 row in at least one master yearly Parquet archive."""
    year_str = date_str[:4]
    archive_files = [
        p for p in config.ARCHIVE_DIR.glob(f"*/*_{year_str}.parquet")
        if p.exists() and p.stat().st_size > 0
    ]
    if not archive_files:
        return False

    con = duckdb.connect(":memory:")
    try:
        con.execute("PRAGMA max_memory = '400MB';")
        for pq_file in archive_files:
            try:
                cnt = con.execute(
                    f"SELECT COUNT(*) FROM read_parquet('{pq_file}') WHERE CAST(Date AS VARCHAR) = ?",
                    [date_str],
                ).fetchone()[0]
                if cnt and cnt > 0:
                    return True
            except Exception:
                continue
    finally:
        con.close()
    return False


def prune_processed_folders(prune_days: int = 60, dry_run: bool = False) -> list[str]:
    """Delete data/processed/date=... folders older than prune_days if verified in archive/."""
    if prune_days <= 0 or not config.DATA_PROCESSED_DIR.exists():
        return []

    cutoff = datetime.now(config.IST).date() - timedelta(days=prune_days)
    pruned: list[str] = []

    for item in sorted(config.DATA_PROCESSED_DIR.iterdir()):
        if not item.is_dir() or not item.name.startswith("date="):
            continue
        date_str = item.name.replace("date=", "")
        try:
            folder_date = datetime.strptime(date_str, "%Y-%m-%d").date()
        except ValueError:
            continue

        if folder_date >= cutoff:
            continue

        if not _date_verified_in_archive(date_str):
            logger.warning("Refusing to prune %s: date not verified inside archive/", item)
            continue

        if dry_run:
            logger.info("[DRY-RUN] Would prune verified old folder: %s (older than %d days)", item, prune_days)
        else:
            shutil.rmtree(item)
            logger.info("Pruned verified old processed folder: %s (older than %d days)", item, prune_days)
        pruned.append(date_str)

    return pruned


def run_merge(dates_to_merge: list[str] | None = None, dry_run: bool = False) -> None:
    start_time = time.time()
    pending_dates = dates_to_merge or get_pending_incoming_dates()

    if not pending_dates:
        logger.info("No pending dates found in data/incoming/ to merge.")
        return

    logger.info("=" * 70)
    logger.info("FYERS MANUAL BATCH ARCHIVE MERGER")
    logger.info("Mode         : %s", "DRY-RUN (Simulated)" if dry_run else "COMMITTED")
    logger.info("Dates (%d)   : %s", len(pending_dates), ", ".join(pending_dates))
    logger.info("Incoming Dir : %s", config.DATA_INCOMING_DIR)
    logger.info("Archive Dir  : %s", config.ARCHIVE_DIR)
    logger.info("Processed Dir: %s", config.DATA_PROCESSED_DIR)
    logger.info("=" * 70)

    merger = ArchiveMerger(dry_run=dry_run)
    stats_by_dataset: dict[str, dict[str, int]] = {}

    # Gather all file paths across pending dates
    nse_opt_files: list[Path] = []
    bse_opt_files: list[Path] = []
    idx_fut_files: list[Path] = []
    spot_csv_files: list[Path] = []
    stk_fut_files: list[Path] = []
    stk_opt_files: list[Path] = []
    mcx_fut_files: list[Path] = []
    mcx_opt_files: list[Path] = []

    for d_str in pending_dates:
        d_dir = config.incoming_date_dir(d_str)

        # Indices
        ind_dir = d_dir / "indices"
        if (ind_dir / "options_nse.parquet").exists():
            nse_opt_files.append(ind_dir / "options_nse.parquet")
        if (ind_dir / "options_bse.parquet").exists():
            bse_opt_files.append(ind_dir / "options_bse.parquet")
        if (ind_dir / "futures.parquet").exists():
            idx_fut_files.append(ind_dir / "futures.parquet")
        spot_dir = ind_dir / "spot"
        if spot_dir.exists():
            spot_csv_files.extend(list(spot_dir.glob("*.csv")))

        # Stocks
        stk_dir = d_dir / "stocks"
        if (stk_dir / "futures.parquet").exists():
            stk_fut_files.append(stk_dir / "futures.parquet")
        if (stk_dir / "options.parquet").exists():
            stk_opt_files.append(stk_dir / "options.parquet")

        # MCX
        mcx_dir = d_dir / "mcx"
        if (mcx_dir / "futures.parquet").exists():
            mcx_fut_files.append(mcx_dir / "futures.parquet")
        if (mcx_dir / "options.parquet").exists():
            mcx_opt_files.append(mcx_dir / "options.parquet")

    # 1. NSE Index Options
    logger.info("\n--- Merging NSE Index Options ---")
    stats_by_dataset["NSE Index Options"] = merger.merge_parquet_dataset(
        nse_opt_files,
        config.ARCHIVE_DIR / "indices",
        "NSE_INDEX_OPTIONS",
        dedup_keys=["Ticker", "Date", "Time"],
        sort_keys=["Underlying", "Expiry", "Strike", "OptionType", "Time", "Date"],
    )

    # 2. BSE Index Options
    logger.info("\n--- Merging BSE Index Options ---")
    stats_by_dataset["BSE Index Options"] = merger.merge_parquet_dataset(
        bse_opt_files,
        config.ARCHIVE_DIR / "indices",
        "BSE_INDEX_OPTIONS",
        dedup_keys=["Ticker", "Date", "Time"],
        sort_keys=["Underlying", "Expiry", "Strike", "OptionType", "Time", "Date"],
    )

    # 3. Index Futures
    logger.info("\n--- Merging Index Futures ---")
    stats_by_dataset["Index Futures"] = merger.merge_parquet_dataset(
        idx_fut_files,
        config.ARCHIVE_DIR / "indices",
        "INDEX_FUTURES",
        dedup_keys=["Underlying", "ContractSeries", "Time", "Date"],
        sort_keys=["Underlying", "ContractSeries", "Time", "Date"],
    )

    # 4. Spot Index CSVs
    logger.info("\n--- Merging Spot Indexes ---")
    stats_by_dataset["Spot Indices"] = merger.merge_spot_csvs(
        spot_csv_files,
        config.ARCHIVE_DIR / "indices" / "spot",
    )

    # 5. Stock Futures
    logger.info("\n--- Merging NIFTY 50 Stock Futures ---")
    stats_by_dataset["Stock Futures"] = merger.merge_parquet_dataset(
        stk_fut_files,
        config.ARCHIVE_DIR / "stocks",
        "STOCK_FUTURES",
        dedup_keys=["Underlying", "ContractSeries", "Time", "Date"],
        sort_keys=["Underlying", "ContractSeries", "Time", "Date"],
    )

    # 6. Stock Options
    logger.info("\n--- Merging NIFTY 50 Stock Options ---")
    stats_by_dataset["Stock Options"] = merger.merge_parquet_dataset(
        stk_opt_files,
        config.ARCHIVE_DIR / "stocks",
        "STOCK_OPTIONS",
        dedup_keys=["Ticker", "Date", "Time"],
        sort_keys=["Underlying", "Expiry", "Strike", "OptionType", "Time", "Date"],
    )

    # 7. MCX Futures
    logger.info("\n--- Merging MCX Commodity Futures ---")
    stats_by_dataset["MCX Futures"] = merger.merge_parquet_dataset(
        mcx_fut_files,
        config.ARCHIVE_DIR / "mcx",
        "MCX_FUTURES",
        dedup_keys=["Underlying", "ContractSeries", "Time", "Date"],
        sort_keys=["Underlying", "ContractSeries", "Time", "Date"],
    )

    # 8. MCX Options
    logger.info("\n--- Merging MCX Commodity Options ---")
    stats_by_dataset["MCX Options"] = merger.merge_parquet_dataset(
        mcx_opt_files,
        config.ARCHIVE_DIR / "mcx",
        "MCX_OPTIONS",
        dedup_keys=["Ticker", "Date", "Time"],
        sort_keys=["Underlying", "Expiry", "Strike", "OptionType", "Time", "Date"],
    )

    # Relocate merged folders
    if not dry_run:
        logger.info("\n--- Relocating Processed Daily Folders ---")
        for d_str in pending_dates:
            relocate_date_folder(d_str)

        # Telegram Notification
        send_to_telegram.send_archive_merge_notification(
            dates_merged=pending_dates,
            stats_by_dataset=stats_by_dataset,
            destination_dir=str(config.DATA_PROCESSED_DIR),
        )

    runtime_sec = time.time() - start_time
    logger.info("=" * 70)
    logger.info("MERGE COMPLETE in %.2f seconds", runtime_sec)
    logger.info("=" * 70)


def main():
    parser = argparse.ArgumentParser(description="Manual Batch Archive Merger & File Relocation Tool")
    parser.add_argument("--date", help="Specific date to merge (default: all pending dates).")
    parser.add_argument("--dry-run", action="store_true", help="Simulate merge without writing changes or relocating files.")
    parser.add_argument(
        "--prune-days",
        type=int,
        default=60,
        help="Prune data/processed/ folders older than N days after verifying in archive/ (default: 60; 0 to disable).",
    )
    args = parser.parse_args()

    dates = [args.date] if args.date else None
    if args.dry_run:
        run_merge(dates_to_merge=dates, dry_run=True)
        prune_processed_folders(prune_days=args.prune_days, dry_run=True)
    else:
        with pipeline_lock("merge_to_archive"):
            run_merge(dates_to_merge=dates, dry_run=False)
            prune_processed_folders(prune_days=args.prune_days, dry_run=False)


if __name__ == "__main__":
    main()
