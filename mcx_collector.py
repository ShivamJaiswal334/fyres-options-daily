"""MCX Commodity F&O Collection: 1-minute candles for Futures & Options.

Futures:
  - CRUDEOIL, NATURALGAS, GOLD, SILVER, COPPER, ZINC
  - Near (I) and Next (II) monthly contracts
  - Schema: 13 columns (config.FUTURES_COLUMNS, no SourceFile)
  - Saved to mcx/futures.parquet

Options:
  - CRUDEOIL and NATURALGAS
  - Current monthly expiry, strikes centered around ATM (config.MCX_STRIKE_COUNT)
  - Schema: 15 columns (config.OPTIONS_COLUMNS)
  - Saved to mcx/options.parquet
"""

from __future__ import annotations

import logging
import time
from datetime import date
from pathlib import Path
from typing import Any

import pandas as pd

import config
import mcx_symbols
from calendar_manager import get_mcx_calendar
from dte_engine import add_dte_columns, calculate_dte_single
from fyers_common import (
    NoDataAvailable,
    atomic_write_parquet,
    call_with_retry,
    candle_datetime,
    existing_parquet_row_count,
)

logger = logging.getLogger(__name__)

REQUEST_DELAY_SECONDS = config.REQUEST_DELAY_SECONDS


def collect_mcx_futures(
    fyers,
    trading_date: date,
    output_file: Path | str,
    commodities: list[str] | None = None,
    resume: bool = False,
) -> dict[str, Any]:
    """Collect Near and Next month futures for MCX commodities."""
    output_file = Path(output_file)
    if resume:
        existing_rows = existing_parquet_row_count(output_file)
        if existing_rows > 0:
            logger.info("RESUME: Skipping MCX Futures (already saved %d rows in %s)", existing_rows, output_file)
            return {
                "type": "mcx_futures",
                "contracts": 0,
                "successful": 0,
                "no_data": 0,
                "failed": 0,
                "rows": existing_rows,
                "output": str(output_file),
                "resumed_skip": True,
            }
    logger.info("-" * 60)
    logger.info("Collecting MCX FUTURES for %s", trading_date)

    contracts, skipped = mcx_symbols.resolve_mcx_futures(trading_date, commodities=commodities)
    for comm, reason in skipped.items():
        logger.warning("MCX futures skipped: %s (%s)", comm, reason)

    if not contracts:
        logger.warning("No MCX futures contracts resolved for %s", trading_date)
        return {"type": "mcx_futures", "contracts": 0, "successful": 0, "rows": 0, "failed": 0, "output": None}

    calendar_mgr = get_mcx_calendar()
    holiday_list = calendar_mgr.get_holidays_list()

    all_rows = []
    total = len(contracts)
    successful = 0
    no_data = 0
    failed = 0

    for num, contract in enumerate(contracts, start=1):
        sym = contract["symbol"]
        expiry_date = contract["expiry"]
        tr_dte, cal_dte = calculate_dte_single(trading_date, expiry_date, holiday_list=holiday_list)

        req = {
            "symbol": sym,
            "resolution": "1",
            "date_format": "1",
            "range_from": trading_date.strftime("%Y-%m-%d"),
            "range_to": trading_date.strftime("%Y-%m-%d"),
            "cont_flag": "1",
            "oi_flag": "1",
        }

        try:
            resp = call_with_retry(lambda: fyers.history(data=req), f"History {sym}")
            candles = resp.get("candles", [])
            if not candles:
                raise NoDataAvailable(f"no candles for {sym}")

            for c in candles:
                if len(c) < 7:
                    continue
                dt = candle_datetime(c[0])
                all_rows.append({
                    "Ticker": contract["ticker"],
                    "Date": dt.date(),
                    "Time": dt.strftime("%H:%M:%S"),
                    "Open": c[1],
                    "High": c[2],
                    "Low": c[3],
                    "Close": c[4],
                    "Volume": c[5],
                    "OpenInterest": c[6],
                    "Underlying": contract["underlying"],
                    "ContractSeries": contract["contract_series"],
                    "Trading_DTE": tr_dte,
                    "Calendar_DTE": cal_dte,
                })
            successful += 1
            logger.info("  [%d/%d] %s: %d candles", num, total, sym, len(candles))

        except NoDataAvailable:
            no_data += 1
            logger.info("  [%d/%d] %s: No trades", num, total, sym)
        except Exception as err:
            failed += 1
            logger.error("  [%d/%d] %s FAILED: %s", num, total, sym, err)

        time.sleep(REQUEST_DELAY_SECONDS)

    if not all_rows:
        logger.warning("No MCX futures rows downloaded on %s", trading_date)
        return {"type": "mcx_futures", "contracts": total, "successful": 0, "rows": 0, "failed": failed, "output": None}

    df = pd.DataFrame(all_rows, columns=config.FUTURES_COLUMNS)
    df["Date"] = pd.to_datetime(df["Date"]).dt.date
    for col in ["Open", "High", "Low", "Close", "Volume", "OpenInterest"]:
        df[col] = pd.to_numeric(df[col], errors="coerce")
    df["Trading_DTE"] = pd.to_numeric(df["Trading_DTE"], errors="coerce").fillna(0).astype("int64")
    df["Calendar_DTE"] = pd.to_numeric(df["Calendar_DTE"], errors="coerce").fillna(0).astype("int64")

    df = df.sort_values(["Underlying", "ContractSeries", "Time"]).reset_index(drop=True)
    atomic_write_parquet(df, output_file, overwrite=True)

    logger.info("MCX Futures saved: %s (%d rows, %d contracts with data)", output_file, len(df), successful)
    return {
        "type": "mcx_futures",
        "contracts": total,
        "successful": successful,
        "no_data": no_data,
        "failed": failed,
        "rows": len(df),
        "output": str(output_file),
    }


def collect_mcx_options(
    fyers,
    trading_date: date,
    output_file: Path | str,
    commodities: list[str] | None = None,
    resume: bool = False,
) -> dict[str, Any]:
    """Collect Current Month options for MCX commodities."""
    output_file = Path(output_file)
    if resume:
        existing_rows = existing_parquet_row_count(output_file)
        if existing_rows > 0:
            logger.info("RESUME: Skipping MCX Options (already saved %d rows in %s)", existing_rows, output_file)
            return {
                "type": "mcx_options",
                "contracts": 0,
                "successful": 0,
                "no_data": 0,
                "failed": 0,
                "rows": existing_rows,
                "output": str(output_file),
                "resumed_skip": True,
            }
    logger.info("-" * 60)
    logger.info("Collecting MCX OPTIONS for %s", trading_date)

    target_comms = commodities or config.MCX_OPTIONS_COMMODITIES
    contracts, skipped = mcx_symbols.resolve_mcx_options(
        trading_date, commodities=target_comms, strike_count=config.MCX_STRIKE_COUNT
    )
    for comm, reason in skipped.items():
        logger.warning("MCX options skipped: %s (%s)", comm, reason)

    if not contracts:
        logger.warning("No MCX options contracts resolved for %s", trading_date)
        return {"type": "mcx_options", "contracts": 0, "successful": 0, "rows": 0, "failed": 0, "output": None}

    calendar_mgr = get_mcx_calendar()
    all_rows = []
    total = len(contracts)
    successful = 0
    no_data = 0
    failed = 0

    for num, contract in enumerate(contracts, start=1):
        sym = contract["Ticker"]
        req = {
            "symbol": sym,
            "resolution": "1",
            "date_format": "1",
            "range_from": trading_date.strftime("%Y-%m-%d"),
            "range_to": trading_date.strftime("%Y-%m-%d"),
            "cont_flag": "1",
            "oi_flag": "1",
        }

        try:
            resp = call_with_retry(lambda: fyers.history(data=req), f"History {sym}")
            candles = resp.get("candles", [])
            if not candles:
                raise NoDataAvailable(f"no candles for {sym}")

            for c in candles:
                if len(c) < 7:
                    continue
                dt = candle_datetime(c[0])
                all_rows.append({
                    "Ticker": sym,
                    "Date": dt.date(),
                    "Time": dt.strftime("%H:%M:%S"),
                    "Open": c[1],
                    "High": c[2],
                    "Low": c[3],
                    "Close": c[4],
                    "Volume": c[5],
                    "OpenInterest": c[6],
                    "Underlying": contract["Underlying"],
                    "Expiry": contract["Expiry"],
                    "Strike": contract["Strike"],
                    "OptionType": contract["OptionType"],
                })
            successful += 1

        except NoDataAvailable:
            no_data += 1
        except Exception as err:
            failed += 1
            logger.error("  [%d/%d] %s FAILED: %s", num, total, sym, err)

        time.sleep(REQUEST_DELAY_SECONDS)

    if not all_rows:
        logger.warning("No MCX options rows downloaded on %s", trading_date)
        return {"type": "mcx_options", "contracts": total, "successful": 0, "rows": 0, "failed": failed, "output": None}

    df = pd.DataFrame(all_rows, columns=config.COLUMNS[:13])
    df["Date"] = pd.to_datetime(df["Date"]).dt.date
    df["Expiry"] = pd.to_datetime(df["Expiry"]).dt.date
    for col in ["Open", "High", "Low", "Close", "Volume", "OpenInterest", "Strike"]:
        df[col] = pd.to_numeric(df[col], errors="coerce")

    # Add DTE columns using MCX calendar
    df = add_dte_columns(df, calendar_mgr, date_col="Date", expiry_col="Expiry")

    df = df.sort_values(["Underlying", "Expiry", "Strike", "OptionType", "Time"]).reset_index(drop=True)
    atomic_write_parquet(df, output_file, overwrite=True)

    logger.info("MCX Options saved: %s (%d rows, %d contracts with data)", output_file, len(df), successful)
    return {
        "type": "mcx_options",
        "contracts": total,
        "successful": successful,
        "no_data": no_data,
        "failed": failed,
        "rows": len(df),
        "output": str(output_file),
    }


def collect_mcx(
    fyers,
    trading_date: date,
    output_dir: Path | str,
    commodities: list[str] | None = None,
    resume: bool = False,
) -> dict[str, Any]:
    """Collect both futures and options for MCX commodities under output_dir."""
    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    fut_res = collect_mcx_futures(
        fyers, trading_date, output_dir / "futures.parquet", commodities=commodities, resume=resume
    )
    opt_res = collect_mcx_options(
        fyers, trading_date, output_dir / "options.parquet", commodities=commodities, resume=resume
    )

    return {
        "type": "mcx",
        "futures": fut_res,
        "options": opt_res,
        "rows": fut_res.get("rows", 0) + opt_res.get("rows", 0),
    }
