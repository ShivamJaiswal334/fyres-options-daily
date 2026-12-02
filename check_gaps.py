"""Missing-Day Detector & Auto-Backfill Utility.

Audits expected NSE/MCX trading days against `archive/audit_calendar.csv`
and on-disk data folders (`data/incoming/` and `data/processed/`), flags any
missing or partial days, and optionally backfills them via `production_collector`.

Usage:
    python check_gaps.py                        # Check last 14 days
    python check_gaps.py --from 2026-11-25      # Check from specific date to today
    python check_gaps.py --from 2026-11-25 --fill
"""

from __future__ import annotations

import argparse
import csv
import logging
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

import config
import production_collector
import send_to_telegram
from calendar_manager import get_mcx_calendar, get_nse_calendar
from fyers_common import create_fyers_client

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)
logger = logging.getLogger("check_gaps")


def _load_audit_rows(audit_file: Path) -> dict[str, dict[str, str]]:
    """Load audit_calendar.csv keyed by YYYY-MM-DD."""
    rows: dict[str, dict[str, str]] = {}
    if not audit_file.exists():
        return rows
    with audit_file.open("r", encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        for row in reader:
            d = (row.get("Date") or "").strip()
            if d:
                rows[d] = row
    return rows


def _int_val(row: dict[str, str], key: str) -> int:
    try:
        return int(float(row.get(key) or 0))
    except (TypeError, ValueError):
        return 0


def _disk_has_segment(trading_date: date, segment: str) -> bool:
    """True if incoming or processed folder has non-empty files for the segment."""
    for base in (config.incoming_date_dir(trading_date), config.processed_date_dir(trading_date)):
        if not base.exists():
            continue
        if segment == "equity":
            if (base / "indices" / "options_nse.parquet").exists() and (base / "stocks" / "futures.parquet").exists():
                return True
        elif segment == "mcx":
            if (base / "mcx" / "futures.parquet").exists():
                return True
    return False


def find_gaps(
    start_date: date,
    end_date: date,
    segment: str = "all",
) -> dict[str, Any]:
    """Identify missing or partial trading days in [start_date, end_date]."""
    nse_cal = get_nse_calendar()
    mcx_cal = get_mcx_calendar()
    audit_rows = _load_audit_rows(config.AUDIT_CALENDAR_FILE)

    complete_days: list[str] = []
    missing_days: list[dict[str, str]] = []
    partial_days: list[dict[str, str]] = []

    curr = start_date
    while curr <= end_date:
        check_eq = segment in ("all", "equity") and nse_cal.is_trading_day(curr)
        check_mcx = segment in ("all", "mcx") and mcx_cal.is_trading_day(curr)

        if not check_eq and not check_mcx:
            curr += timedelta(days=1)
            continue

        d_str = curr.isoformat()
        row = audit_rows.get(d_str)

        if not row and not (_disk_has_segment(curr, "equity") or _disk_has_segment(curr, "mcx")):
            missing_days.append({"date": d_str, "reason": "No data recorded", "repair_segment": segment})
            curr += timedelta(days=1)
            continue

        issues: list[str] = []
        repair_seg = segment
        if row:
            status = (row.get("Status") or "").lower()
            ind_rows = _int_val(row, "Indices_Rows")
            stk_rows = _int_val(row, "Stocks_Rows")
            mcx_rows = _int_val(row, "MCX_Rows")

            if check_eq and (ind_rows == 0 or stk_rows == 0):
                issues.append(f"Indices={ind_rows}, Stocks={stk_rows}")
                repair_seg = "equity" if not check_mcx or mcx_rows > 0 else "all"
            if check_mcx and mcx_rows == 0:
                issues.append("MCX=0")
                repair_seg = "mcx" if repair_seg != "equity" and (not check_eq or (ind_rows > 0 and stk_rows > 0)) else "all"
            if status in ("failed", "partial") and not issues:
                issues.append(f"Status={status}")

        if issues:
            partial_days.append({
                "date": d_str,
                "reason": "; ".join(issues),
                "repair_segment": repair_seg,
            })
        else:
            complete_days.append(d_str)

        curr += timedelta(days=1)

    return {
        "complete": complete_days,
        "missing": missing_days,
        "partial": partial_days,
    }


def main():
    parser = argparse.ArgumentParser(description="Audit and backfill missing/partial trading days.")
    default_end = datetime.now(config.IST).date()
    default_start = default_end - timedelta(days=14)
    parser.add_argument("--from", dest="start_date", default=default_start.isoformat(), help="Start date (YYYY-MM-DD)")
    parser.add_argument("--to", dest="end_date", default=default_end.isoformat(), help="End date (YYYY-MM-DD)")
    parser.add_argument("--segment", choices=["all", "equity", "mcx"], default="all", help="Segment to audit")
    parser.add_argument("--fill", action="store_true", help="Automatically backfill missing and partial dates")
    parser.add_argument("--notify", action="store_true", help="Send gap report to Telegram")
    args = parser.parse_args()

    start_d = datetime.strptime(args.start_date, "%Y-%m-%d").date()
    end_d = datetime.strptime(args.end_date, "%Y-%m-%d").date()

    report = find_gaps(start_d, end_d, segment=args.segment)
    total_checked = len(report["complete"]) + len(report["missing"]) + len(report["partial"])

    logger.info("=" * 70)
    logger.info("GAP AUDIT REPORT (%s to %s | segment=%s)", start_d, end_d, args.segment)
    logger.info("  Trading Days Checked : %d", total_checked)
    logger.info("  Complete Days        : %d", len(report["complete"]))
    logger.info("  Missing Days         : %d", len(report["missing"]))
    logger.info("  Partial/Failed Days  : %d", len(report["partial"]))
    for item in report["missing"]:
        logger.warning("  [MISSING] %s -> %s (suggest: --segment %s)", item["date"], item["reason"], item["repair_segment"])
    for item in report["partial"]:
        logger.warning("  [PARTIAL] %s -> %s (suggest: --segment %s)", item["date"], item["reason"], item["repair_segment"])
    logger.info("=" * 70)

    to_repair = report["missing"] + report["partial"]

    if args.notify and not args.fill:
        lines = [
            "🔍 <b>FYERS Gap Audit Report</b>",
            f"📅 <b>Range:</b> <code>{start_d}</code> to <code>{end_d}</code>",
            f"✅ Complete: {len(report['complete'])} | ❌ Missing: {len(report['missing'])} | ⚠️ Partial: {len(report['partial'])}",
        ]
        for item in to_repair[:15]:
            lines.append(f"  • <code>{item['date']}</code>: {item['reason']}")
        send_to_telegram.send_telegram_message("\n".join(lines))

    if args.fill and to_repair:
        logger.info("Starting auto-backfill for %d date(s)...", len(to_repair))
        fyers = create_fyers_client(config.TOKEN_FILE)
        repaired = []
        for item in to_repair:
            target_d = datetime.strptime(item["date"], "%Y-%m-%d").date()
            seg = item["repair_segment"]
            logger.info("Backfilling %s (segment=%s) with --resume...", target_d, seg)
            res = production_collector.process_single_date(fyers, target_d, segment=seg, resume=True)
            repaired.append((item["date"], seg, res.get("status"), res.get("total_rows", 0)))

        summary_lines = ["🛠 <b>FYERS Auto-Backfill Complete</b>"]
        for d_str, seg, st, rows in repaired:
            summary_lines.append(f"  • <code>{d_str}</code> ({seg}): {st} ({rows:,} rows)")
        send_to_telegram.send_telegram_message("\n".join(summary_lines))
    elif args.fill:
        logger.info("No gaps found to backfill!")


if __name__ == "__main__":
    main()
