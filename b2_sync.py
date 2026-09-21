"""Append one trading day's local outputs into the per-year "source of
truth" files on Backblaze B2.

This is the B2 counterpart of drive_sync.py. It reuses drive_sync's pure,
storage-agnostic merge/idempotency core unchanged — the DuckDB parquet
merge (schema-aware, ORDER BY for tight compression, data-loss guard), the
spot CSV schema-conform, and the .dates.json sidecar logic — and only
swaps the storage backend to B2 (via b2_client.B2Client).

Per file, per run it does the same safe cycle as the Drive version:

    1. resolve the target per-year object (key = prefix + name)
    2. read its .dates.json sidecar (dates already ingested)
    3. if the date is already ingested -> skip (idempotent)
    4. download the current per-year object
    5. merge the new day, drop duplicates on natural keys
    6. write locally, verify row count, refuse to shrink
    7. overwrite the object on B2 (create if missing)
    8. update the .dates.json sidecar
    9. copy the raw per-day file into the archive prefix (optional)

Usage:
    python b2_sync.py --date 2026-09-04
    python b2_sync.py --date 2026-09-04 --dry-run
    python b2_sync.py --date 2026-09-04 --repair-sidecar
"""

from __future__ import annotations

import argparse
import logging
import tempfile
from datetime import date, datetime
from pathlib import Path

from dotenv import load_dotenv

import config
import b2_config
from b2_client import B2Client, B2Error

# Reuse the proven, storage-agnostic merge/idempotency core from drive_sync.
from drive_sync import (
    SyncItem,
    read_frame,
    parquet_row_count,
    parquet_date_count,
    merge_parquet_with_duckdb,
    merge_and_dedup,
    write_frame,
    sidecar_name,
    parse_sidecar,
    dump_sidecar,
)

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)
logger = logging.getLogger("b2_sync")

IST = config.IST


# ============================================================
# WORK ITEMS (same mapping, B2 names)
# ============================================================

def build_sync_items(trading_date: date):
    """Build the list of files to sync for a trading date (B2 targets)."""
    directory = config.DATA_DIR / f"date={trading_date.isoformat()}"
    year = trading_date.year
    month = trading_date.month
    items = []

    # Options (NSE/BSE) -> the MONTHLY file for this trading date's month.
    # A new month automatically targets a new, small file (cap-safe).
    options_kind = {"NSE": "options_nse", "BSE": "options_bse"}
    for exchange, filename in config.OPTIONS_FILENAMES.items():
        kind_key = options_kind[exchange]
        items.append(SyncItem(
            kind="options",
            fmt="parquet",
            folder_key="options",
            local_path=directory / filename,
            drive_name=b2_config.monthly_filename(kind_key, year, month),
            dedup_keys=b2_config.DEDUP_KEYS["options"],
        ))

    # Futures -> the MONTHLY file for this trading date's month.
    items.append(SyncItem(
        kind="futures",
        fmt="parquet",
        folder_key="futures",
        local_path=directory / config.FUTURES_FILENAME,
        drive_name=b2_config.monthly_filename("futures", year, month),
        dedup_keys=b2_config.DEDUP_KEYS["futures"],
    ))

    for instrument, spec in config.SPOT_UNDERLYINGS.items():
        stem = spec["file_stem"]
        items.append(SyncItem(
            kind="spot",
            fmt="csv",
            folder_key="spot",
            local_path=directory / config.spot_filename(stem),
            drive_name=b2_config.SPOT_FILES[instrument],
            dedup_keys=b2_config.DEDUP_KEYS["spot"],
        ))

    present = [i for i in items if i.local_path.exists()]
    for item in items:
        if not item.local_path.exists():
            logger.info("No per-day file for %s (%s) — nothing to append.",
                        item.drive_name, item.local_path.name)
    return present


# ============================================================
# PER-ITEM SYNC (B2)
# ============================================================

def sync_item(b2: B2Client, item: SyncItem, trading_date: date,
              work_dir: Path, dry_run: bool = False,
              repair_sidecar: bool = False,
              repair_sidecar_only: bool = False) -> dict:
    """Append one item's per-day file into its per-year B2 object."""
    date_iso = trading_date.isoformat()
    prefix = b2_config.PREFIXES[item.folder_key]

    logger.info("── %s  ->  %s/%s", item.local_path.name, prefix, item.drive_name)

    # 1) sidecar idempotency check
    sidecar_file = sidecar_name(item.drive_name)
    sidecar_text = b2.read_text(prefix, sidecar_file)
    ingested = parse_sidecar(sidecar_text)
    if date_iso in ingested:
        logger.info("   already ingested %s — skipping.", date_iso)
        return {"item": item.drive_name, "status": "already_ingested",
                "date": date_iso}

    # 2) check the new day locally
    if item.fmt == "parquet":
        new_day_rows = parquet_row_count(item.local_path)
        if new_day_rows == 0:
            logger.info("   per-day file is empty — skipping.")
            return {"item": item.drive_name, "status": "empty_source",
                    "date": date_iso}
        new_day = None
    else:
        new_day = read_frame(item.local_path, item.fmt)
        new_day_rows = len(new_day)
        if new_day.empty:
            logger.info("   per-day file is empty — skipping.")
            return {"item": item.drive_name, "status": "empty_source",
                    "date": date_iso}

    # 3) resolve / download the current per-year object
    existing_key = b2.find_file(prefix, item.drive_name)
    existing = None
    downloaded = None
    if existing_key:
        downloaded = work_dir / f"current_{item.drive_name}"
        b2.download_file(existing_key, downloaded)

        # sidecar-repair path: existing object already holds this date
        if item.fmt == "parquet":
            existing_rows = parquet_row_count(downloaded)
            existing_date_rows = parquet_date_count(downloaded, date_iso)
        else:
            existing = read_frame(downloaded, item.fmt)
            existing_rows = len(existing)
            existing_date_rows = _csv_date_rows(existing, trading_date)

        logger.info("   current per-year rows: %s", existing_rows)

        if existing_date_rows:
            if existing_date_rows != new_day_rows:
                raise B2Error(
                    f"{item.drive_name} already contains {existing_date_rows} "
                    f"rows for {date_iso}, but local {item.local_path.name} has "
                    f"{new_day_rows}. Refusing to append or repair until this "
                    "mismatch is checked."
                )
            logger.warning(
                "   %s already contains %s rows for %s, but %s is missing that "
                "date.", item.drive_name, existing_date_rows, date_iso,
                sidecar_file,
            )
            if repair_sidecar and not dry_run:
                ingested.add(date_iso)
                _write_sidecar(b2, prefix, sidecar_file, ingested, work_dir)
                logger.info("   repaired sidecar %s.", sidecar_file)
                status = "sidecar_repaired"
            else:
                logger.info("   not appending; use --repair-sidecar to record "
                            "the existing date.")
                status = "sidecar_repair_needed"
            return {"item": item.drive_name, "status": status, "date": date_iso,
                    "rows_before": existing_rows, "rows_after": existing_rows,
                    "rows_added": 0, "archived": False}
    else:
        if repair_sidecar_only:
            logger.info("   per-year object not found — sidecar repair skipped.")
            return {"item": item.drive_name, "status": "missing_target",
                    "date": date_iso}
        logger.info("   per-year object not found — will create it.")

    if repair_sidecar_only:
        logger.info("   no existing rows for %s — sidecar repair skipped.",
                    date_iso)
        return {"item": item.drive_name, "status": "not_present",
                "date": date_iso}

    # 4) merge + dedup, then write locally
    merged_path = work_dir / f"merged_{item.drive_name}"
    if item.fmt == "parquet":
        stats = merge_parquet_with_duckdb(
            downloaded, item.local_path, merged_path, item.dedup_keys
        )
        before = stats["before"]
        rows_after = stats["after"]
        added = stats["added"]
    else:
        before = 0 if existing is None else len(existing)
        combined = merge_and_dedup(existing, new_day, item.dedup_keys)
        rows_after = len(combined)
        added = rows_after - before
        write_frame(combined, merged_path, item.fmt)
        verify = read_frame(merged_path, item.fmt)
        if len(verify) != rows_after:
            raise B2Error(
                f"Read-back mismatch for {item.drive_name}: "
                f"{len(verify)} != {rows_after}"
            )
    logger.info("   rows: %s -> %s (+%s)", before, rows_after, added)

    if dry_run:
        logger.info("   dry run — not uploading %s.", item.drive_name)
        return {"item": item.drive_name, "status": "dry_run", "date": date_iso,
                "rows_before": before, "rows_after": rows_after,
                "rows_added": added, "archived": False}

    # 5) upload the merged object (create or overwrite)
    key, created = b2.upsert_file(prefix, item.drive_name, merged_path)

    # 6) update sidecar
    ingested.add(date_iso)
    _write_sidecar(b2, prefix, sidecar_file, ingested, work_dir)

    # 7) archive the raw per-day file
    archived = False
    if b2_config.archive_configured():
        archive_name = f"{date_iso}_{item.local_path.name}"
        b2.upload_file(b2_config.ARCHIVE_PREFIX, archive_name, item.local_path)
        archived = True

    logger.info("   %s (key=%s, added=%s, archived=%s)",
                "created" if created else "updated", key, added, archived)

    return {"item": item.drive_name,
            "status": "created" if created else "updated", "date": date_iso,
            "rows_before": before, "rows_after": rows_after,
            "rows_added": added, "archived": archived}


def _csv_date_rows(existing, trading_date) -> int:
    """Count rows in a CSV frame that fall on trading_date (timestamp/Date)."""
    import pandas as pd
    for col in ("timestamp", "Date"):
        if col in existing.columns:
            parsed = pd.to_datetime(existing[col], errors="coerce").dt.date
            return int((parsed == trading_date).sum())
    return 0


def _write_sidecar(b2: B2Client, prefix, sidecar_file, ingested, work_dir):
    sidecar_path = work_dir / sidecar_file
    sidecar_path.write_text(dump_sidecar(ingested), encoding="utf-8")
    b2.upsert_file(prefix, sidecar_file, sidecar_path)


# ============================================================
# ENTRY POINT
# ============================================================

def sync_date(trading_date: date, b2: B2Client | None = None,
              dry_run: bool = False, repair_sidecar: bool = False,
              repair_sidecar_only: bool = False) -> dict:
    """Append every present per-day file for a trading date to B2."""
    if not b2_config.configured():
        raise B2Error(
            "B2 is not configured. Set B2_KEY_ID, B2_APP_KEY, B2_BUCKET and "
            "B2_ENDPOINT (see B2_SETUP.md)."
        )

    items = build_sync_items(trading_date)
    if not items:
        logger.warning("No per-day files found for %s — nothing to sync.",
                       trading_date)
        return {"date": trading_date.isoformat(), "results": [], "errors": {}}

    b2 = b2 or B2Client()
    results = []
    errors = {}

    with tempfile.TemporaryDirectory(prefix="b2_sync_") as tmp:
        work_dir = Path(tmp)
        for item in items:
            try:
                results.append(sync_item(
                    b2, item, trading_date, work_dir, dry_run=dry_run,
                    repair_sidecar=repair_sidecar,
                    repair_sidecar_only=repair_sidecar_only,
                ))
            except Exception as error:  # noqa: BLE001 - isolate per file
                logger.error("Failed to sync %s: %s", item.drive_name, error)
                errors[item.drive_name] = str(error)

    logger.info("=" * 60)
    logger.info("B2 sync %s: %s ok, %s failed",
                trading_date, len(results), len(errors))
    return {"date": trading_date.isoformat(), "results": results, "errors": errors}


def _parse_args():
    parser = argparse.ArgumentParser(
        description="Append per-day local outputs into the per-year files on "
                    "Backblaze B2 (idempotent, atomic, archived)."
    )
    parser.add_argument("--date", help="Trading date YYYY-MM-DD. Default: today (IST).")
    parser.add_argument("--dry-run", action="store_true",
                        help="Download and merge locally, but do not upload.")
    parser.add_argument("--repair-sidecar", action="store_true",
                        help="If the B2 object already contains the date with "
                             "the same row count, update only the sidecar.")
    parser.add_argument("--repair-sidecar-only", action="store_true",
                        help="Only repair missing sidecar entries; never "
                             "append/upload data files.")
    return parser.parse_args()


def main():
    args = _parse_args()
    if args.date:
        trading_date = datetime.strptime(args.date, "%Y-%m-%d").date()
    else:
        trading_date = datetime.now(IST).date()

    summary = sync_date(
        trading_date,
        dry_run=args.dry_run,
        repair_sidecar=args.repair_sidecar or args.repair_sidecar_only,
        repair_sidecar_only=args.repair_sidecar_only,
    )

    if summary["errors"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
