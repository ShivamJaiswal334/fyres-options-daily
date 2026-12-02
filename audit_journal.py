"""Audit Journal and Ingestion Calendar.

Maintains:
1. archive/ingestion_journal.jsonl: Detailed audit log of every ingestion run.
2. archive/audit_calendar.csv: Tabular day-by-day ingestion ledger showing
   rows ingested, active expiries, run status, and timestamp.
"""

from __future__ import annotations

import csv
import json
import logging
from datetime import datetime
from pathlib import Path
from typing import Any

import pandas as pd

import config

logger = logging.getLogger(__name__)

AUDIT_CSV_COLUMNS = [
    "Date",
    "Status",
    "Indices_Rows",
    "Stocks_Rows",
    "MCX_Rows",
    "Spot_Rows",
    "Total_Rows",
    "Runtime_Sec",
    "Active_Expiries",
    "Last_Updated",
]


def log_ingestion_journal(record: dict[str, Any]) -> None:
    """Append run record to archive/ingestion_journal.jsonl."""
    journal_file = config.AUDIT_JOURNAL_FILE
    journal_file.parent.mkdir(parents=True, exist_ok=True)

    with journal_file.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(record, default=str) + "\n")

    logger.info("Audit journal logged to %s", journal_file)


def update_audit_calendar(
    trading_date: str,
    status: str,
    indices_rows: int = 0,
    stocks_rows: int = 0,
    mcx_rows: int = 0,
    spot_rows: int = 0,
    runtime_sec: float = 0.0,
    active_expiries: list[str] | None = None,
) -> None:
    """Update or append entry in archive/audit_calendar.csv."""
    calendar_file = config.AUDIT_CALENDAR_FILE
    calendar_file.parent.mkdir(parents=True, exist_ok=True)

    expiries_str = "|".join(active_expiries) if active_expiries else "None"
    now_str = datetime.now(config.IST).strftime("%Y-%m-%d %H:%M:%S")
    total_rows = indices_rows + stocks_rows + mcx_rows + spot_rows

    entry = {
        "Date": str(trading_date)[:10],
        "Status": status,
        "Indices_Rows": indices_rows,
        "Stocks_Rows": stocks_rows,
        "MCX_Rows": mcx_rows,
        "Spot_Rows": spot_rows,
        "Total_Rows": total_rows,
        "Runtime_Sec": round(runtime_sec, 2),
        "Active_Expiries": expiries_str,
        "Last_Updated": now_str,
    }

    if calendar_file.exists():
        try:
            df = pd.read_csv(calendar_file)
            # Remove existing row for this date if present
            df = df[df["Date"] != entry["Date"]]
            new_row = pd.DataFrame([entry])
            df = pd.concat([df, new_row], ignore_index=True)
            df = df.sort_values("Date").reset_index(drop=True)
            df.to_csv(calendar_file, index=False)
            logger.info("Updated audit calendar for %s in %s", entry["Date"], calendar_file)
            return
        except Exception as e:
            logger.warning("Could not update existing audit calendar: %s. Re-writing.", e)

    df = pd.DataFrame([entry], columns=AUDIT_CSV_COLUMNS)
    df.to_csv(calendar_file, index=False)
    logger.info("Created audit calendar with %s at %s", entry["Date"], calendar_file)
