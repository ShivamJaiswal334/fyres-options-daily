"""Telegram Notification Client.

Strict Notification-Only Policy:
Does NOT upload large data files to Telegram (bandwidth & quota safe).
Sends rich, formatted markdown summary notifications of daily ingestion
and archive merge runs.
"""

from __future__ import annotations

import argparse
import logging
import os
import shutil
import socket
from datetime import datetime
from typing import Any

import requests
from dotenv import load_dotenv

import config

load_dotenv()
logger = logging.getLogger(__name__)

BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN")
CHAT_ID = os.getenv("TELEGRAM_CHAT_ID")


def send_telegram_message(text: str) -> bool:
    """Send text message to configured Telegram chat.
    
    Returns True if sent successfully, False otherwise (never raises).
    """
    if not BOT_TOKEN or not CHAT_ID:
        logger.warning("TELEGRAM_BOT_TOKEN or TELEGRAM_CHAT_ID not set. Skipping notification.")
        return False

    url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage"
    payload = {
        "chat_id": CHAT_ID,
        "text": text,
        "parse_mode": "HTML",
        "disable_web_page_preview": True,
    }

    try:
        response = requests.post(url, json=payload, timeout=15)
        if response.status_code == 200:
            logger.info("Telegram notification sent successfully.")
            return True
        logger.warning(
            "Telegram notification failed (status %d): %s",
            response.status_code, response.text
        )
    except Exception as error:
        logger.warning("Telegram notification exception: %s", error)

    return False


def send_telegram_error(title: str, error_msg: str, context: str = "") -> bool:
    """Send an immediate high-priority alert when code crashes or data fails."""
    now_ist = datetime.now(config.IST).strftime("%Y-%m-%d %H:%M:%S IST")
    lines = [
        f"🚨 <b>{title}</b>",
        f"🕒 <b>Time:</b> <code>{now_ist}</code>",
    ]
    if context:
        lines.append(f"📌 <b>Context:</b> <code>{context}</code>")
    lines.extend([
        "",
        "❌ <b>Error Details:</b>",
        f"<pre>{str(error_msg)[:1500]}</pre>",
        "",
        "💡 <i>Check logs on Oracle VM for full details.</i>",
    ])
    return send_telegram_message("\n".join(lines))


def send_telegram_summary(
    trading_date: str,
    status: str,
    runtime_sec: float,
    indices_summary: dict[str, Any] | None = None,
    stocks_summary: dict[str, Any] | None = None,
    mcx_summary: dict[str, Any] | None = None,
    spot_summary: dict[str, Any] | None = None,
    errors: dict[str, str] | None = None,
    health_notes: list[str] | None = None,
    breakdown: dict[str, str] | None = None,
) -> bool:
    """Send daily extraction summary notification (text only)."""
    d_str = str(trading_date)[:10]
    bd = breakdown or {}
    host_name = socket.gethostname()
    if status in ("downloaded", "success"):
        status_icon = "✅"
    elif status == "failed":
        status_icon = "🚨"
    else:
        status_icon = "⚠️"

    lines = [
        f"{status_icon} <b>FYERS Daily Extraction Summary</b>",
        f"📅 <b>Date:</b> <code>{d_str}</code> | 🖥 <b>Host:</b> <code>{host_name}</code>",
        f"⏱ <b>Runtime:</b> {runtime_sec:.1f}s | <b>Status:</b> {status.upper()}",
        "",
    ]

    total_rows = 0

    # Indices
    if indices_summary:
        opt_rows = indices_summary.get("options", {}).get("rows", 0) if isinstance(indices_summary.get("options"), dict) else 0
        fut_rows = indices_summary.get("futures", {}).get("rows", 0) if isinstance(indices_summary.get("futures"), dict) else 0
        spot_rows = spot_summary.get("rows", 0) if spot_summary else 0
        sub_total = opt_rows + fut_rows + spot_rows
        total_rows += sub_total
        lines.append(f"📈 <b>Indices ({sub_total:,} rows):</b>")
        lines.append(f"   • Options: {opt_rows:,} rows" + (f" ({bd['indices_options']})" if bd.get("indices_options") else ""))
        lines.append(f"   • Futures: {fut_rows:,} rows" + (f" ({bd['indices_futures']})" if bd.get("indices_futures") else ""))
        lines.append(f"   • Spot: {spot_rows:,} rows" + (f" ({bd['indices_spot']})" if bd.get("indices_spot") else ""))

    # Stocks
    if stocks_summary:
        stk_fut = stocks_summary.get("futures", {}).get("rows", 0) if isinstance(stocks_summary.get("futures"), dict) else 0
        stk_opt = stocks_summary.get("options", {}).get("rows", 0) if isinstance(stocks_summary.get("options"), dict) else 0
        sub_total = stk_fut + stk_opt
        total_rows += sub_total
        lines.append(f"🏢 <b>NIFTY 50 Stocks ({sub_total:,} rows):</b>")
        lines.append(f"   • Futures: {stk_fut:,} rows" + (f" ({bd['stocks_futures']})" if bd.get("stocks_futures") else ""))
        lines.append(f"   • Options: {stk_opt:,} rows" + (f" ({bd['stocks_options']})" if bd.get("stocks_options") else ""))

    # MCX
    if mcx_summary:
        mcx_fut = mcx_summary.get("futures", {}).get("rows", 0) if isinstance(mcx_summary.get("futures"), dict) else 0
        mcx_opt = mcx_summary.get("options", {}).get("rows", 0) if isinstance(mcx_summary.get("options"), dict) else 0
        sub_total = mcx_fut + mcx_opt
        total_rows += sub_total
        lines.append(f"🛢 <b>MCX Commodities ({sub_total:,} rows):</b>")
        lines.append(f"   • Futures: {mcx_fut:,} rows" + (f" ({bd['mcx_futures']})" if bd.get("mcx_futures") else ""))
        lines.append(f"   • Options: {mcx_opt:,} rows" + (f" ({bd['mcx_options']})" if bd.get("mcx_options") else ""))

    disk_total_gb = disk_used_gb = disk_free_gb = disk_pct = 0.0
    try:
        usage = shutil.disk_usage(".")
        disk_total_gb = usage.total / (1024 ** 3)
        disk_used_gb = usage.used / (1024 ** 3)
        disk_free_gb = usage.free / (1024 ** 3)
        disk_pct = (usage.used / usage.total) * 100 if usage.total else 0.0
    except Exception:
        pass

    lines.extend([
        "",
        f"📊 <b>Total Rows Ingested:</b> <b>{total_rows:,}</b>",
        f"💾 <b>VM Disk:</b> {disk_used_gb:.1f}/{disk_total_gb:.1f} GB ({disk_pct:.0f}% used | {disk_free_gb:.1f} GB free)",
        f"📁 <b>Incoming Location:</b> <code>data/incoming/date={d_str}/</code>",
        f"🔒 <b>Audit Journal:</b> <code>archive/audit_calendar.csv</code>",
    ])

    if health_notes:
        lines.append("")
        lines.append("🛡 <b>Data Health & Completeness:</b>")
        for note in health_notes:
            lines.append(f"   • {note}")

    if errors:
        lines.append("")
        lines.append("⚠️ <b>Issues Reported:</b>")
        for seg, err_msg in errors.items():
            lines.append(f"   • <b>{seg.upper()}:</b> <code>{err_msg}</code>")

    return send_telegram_message("\n".join(lines))


def send_archive_merge_notification(
    dates_merged: list[str],
    stats_by_dataset: dict[str, dict[str, int]],
    destination_dir: str,
) -> bool:
    """Send notification when manual archive merge completes."""
    lines = [
        "📦 <b>FYERS Archive Batch Merge Complete</b>",
        f"📅 <b>Dates Merged ({len(dates_merged)}):</b> <code>{', '.join(dates_merged)}</code>",
        "",
        "📊 <b>Merge Statistics (Master Archives):</b>",
    ]

    total_added = 0
    for dataset, stats in stats_by_dataset.items():
        before = stats.get("before_rows", 0)
        added = stats.get("added_rows", 0)
        after = stats.get("after_rows", 0)
        total_added += added
        lines.append(f"  • <b>{dataset}:</b> +{added:,} rows (total: {after:,})")

    lines.extend([
        "",
        f"✨ <b>Total Rows Appended:</b> <b>+{total_added:,}</b>",
        f"🚚 <b>Relocated to:</b> <code>{destination_dir}</code>",
        "🔒 <b>Audit Status:</b> All records verified and synced.",
    ])

    return send_telegram_message("\n".join(lines))


def main():
    parser = argparse.ArgumentParser(description="Send test or error notification to Telegram.")
    parser.add_argument("--message", default="Test notification from FYERS Pipeline", help="Message text")
    parser.add_argument("--error", action="store_true", help="Format as critical error alert")
    parser.add_argument("--title", default="FYERS Pipeline Alert", help="Alert title when --error is used")
    parser.add_argument("--context", default="", help="Context string when --error is used")
    args = parser.parse_args()
    if args.error:
        send_telegram_error(args.title, args.message, context=args.context)
    else:
        send_telegram_message(args.message)


if __name__ == "__main__":
    main()
