"""NIFTY 50 Stock F&O Collection: 1-minute candles for Futures & Options.

Futures:
  - Near (I) and Next (II) monthly contracts per stock.
  - Schema: 13 columns (config.FUTURES_COLUMNS, no SourceFile).
  - Saved to stocks/futures.parquet.

Options:
  - Current monthly expiry, strikes centered around ATM (config.STOCK_STRIKE_COUNT).
  - Schema: 15 columns (config.OPTIONS_COLUMNS).
  - Saved to stocks/options.parquet.
"""

from __future__ import annotations

import logging
import time
from datetime import date
from pathlib import Path
from typing import Any

import pandas as pd

import config
import stock_symbols
from calendar_manager import get_nse_calendar
from dte_engine import add_dte_columns, calculate_dte_single
from fyers_common import (
    NoDataAvailable,
    atomic_write_parquet,
    call_with_retry,
    candle_datetime,
    clear_option_checkpoint,
    existing_parquet_row_count,
    load_option_checkpoint,
    save_option_checkpoint,
)

logger = logging.getLogger(__name__)

REQUEST_DELAY_SECONDS = config.REQUEST_DELAY_SECONDS


def _fetch_stock_spot_prices(fyers, stocks: list[str]) -> dict[str, float]:
    """Fetch spot quotes for stocks in a single batch API call."""
    spot_map: dict[str, float] = {}
    if not stocks:
        return spot_map

    symbols_param = ",".join(f"NSE:{s}-EQ" for s in stocks)
    try:
        response = call_with_retry(
            lambda: fyers.quotes(data={"symbols": symbols_param}),
            "Quotes for stock spot prices",
            require_ok=False,
        )
        if isinstance(response, dict) and response.get("s") == "ok":
            data_list = response.get("d", [])
            for item in data_list:
                v = item.get("v", {})
                sym = item.get("n", "")  # e.g. NSE:RELIANCE-EQ
                lp = v.get("lp") or v.get("prev_close_price") or v.get("open_price")
                if lp and ":" in sym:
                    raw_sym = sym.split(":")[1].replace("-EQ", "")
                    spot_map[raw_sym] = float(lp)
    except Exception as e:
        logger.warning("Could not fetch spot prices via batch quotes: %s", e)

    return spot_map


def collect_stock_futures(
    fyers,
    trading_date: date,
    output_file: Path | str,
    stocks: list[str] | None = None,
    resume: bool = False,
) -> dict[str, Any]:
    """Collect Near and Next month futures for target stocks."""
    output_file = Path(output_file)
    if resume:
        existing_rows = existing_parquet_row_count(output_file)
        if existing_rows > 0:
            logger.info("RESUME: Skipping Stock Futures (already saved %d rows in %s)", existing_rows, output_file)
            return {
                "type": "stock_futures",
                "contracts": 0,
                "successful": 0,
                "no_data": 0,
                "failed": 0,
                "rows": existing_rows,
                "output": str(output_file),
                "resumed_skip": True,
            }
    logger.info("-" * 60)
    logger.info("Collecting STOCK FUTURES for %s", trading_date)

    contracts, skipped = stock_symbols.resolve_stock_futures(trading_date, stocks=stocks)
    for stk, reason in skipped.items():
        logger.warning("Stock futures skipped: %s (%s)", stk, reason)

    if not contracts:
        logger.warning("No stock futures contracts resolved for %s", trading_date)
        return {"type": "stock_futures", "contracts": 0, "successful": 0, "rows": 0, "failed": 0, "output": None}

    calendar_mgr = get_nse_calendar()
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
        logger.warning("No stock futures rows downloaded on %s", trading_date)
        return {"type": "stock_futures", "contracts": total, "successful": 0, "rows": 0, "failed": failed, "output": None}

    df = pd.DataFrame(all_rows, columns=config.FUTURES_COLUMNS)
    df["Date"] = pd.to_datetime(df["Date"]).dt.date
    for col in ["Open", "High", "Low", "Close", "Volume", "OpenInterest"]:
        df[col] = pd.to_numeric(df[col], errors="coerce")
    df["Trading_DTE"] = pd.to_numeric(df["Trading_DTE"], errors="coerce").fillna(0).astype("int64")
    df["Calendar_DTE"] = pd.to_numeric(df["Calendar_DTE"], errors="coerce").fillna(0).astype("int64")

    df = df.sort_values(["Underlying", "ContractSeries", "Time"]).reset_index(drop=True)
    atomic_write_parquet(df, output_file, overwrite=True)

    logger.info("Stock Futures saved: %s (%d rows, %d contracts with data)", output_file, len(df), successful)
    return {
        "type": "stock_futures",
        "contracts": total,
        "successful": successful,
        "no_data": no_data,
        "failed": failed,
        "rows": len(df),
        "output": str(output_file),
    }


def collect_stock_options(
    fyers,
    trading_date: date,
    output_file: Path | str,
    stocks: list[str] | None = None,
    resume: bool = False,
) -> dict[str, Any]:
    """Collect Current Month options for target stocks."""
    output_file = Path(output_file)
    if resume:
        existing_rows = existing_parquet_row_count(output_file)
        if existing_rows > 0:
            logger.info("RESUME: Skipping Stock Options (already saved %d rows in %s)", existing_rows, output_file)
            return {
                "type": "stock_options",
                "contracts": 0,
                "successful": 0,
                "no_data": 0,
                "failed": 0,
                "rows": existing_rows,
                "output": str(output_file),
                "resumed_skip": True,
            }

    logger.info("-" * 60)
    logger.info("Collecting STOCK OPTIONS for %s", trading_date)

    target_stocks = stocks or config.NIFTY50_STOCKS
    spot_map = _fetch_stock_spot_prices(fyers, target_stocks)

    contracts, skipped = stock_symbols.resolve_stock_options(
        trading_date, stocks=target_stocks, strike_count=config.STOCK_STRIKE_COUNT, spot_prices=spot_map
    )
    for stk, reason in skipped.items():
        logger.warning("Stock options skipped: %s (%s)", stk, reason)

    if not contracts:
        logger.warning("No stock options contracts resolved for %s", trading_date)
        return {"type": "stock_options", "contracts": 0, "successful": 0, "rows": 0, "failed": 0, "output": None}

    calendar_mgr = get_nse_calendar()
    ckpt_dir = output_file.parent
    ckpt_name = "stock_options"

    if resume:
        all_rows, done_tickers = load_option_checkpoint(ckpt_dir, ckpt_name)
        if done_tickers:
            logger.info("RESUME: Loaded %d completed contracts (%d rows) from checkpoint", len(done_tickers), len(all_rows))
    else:
        clear_option_checkpoint(ckpt_dir, ckpt_name)
        all_rows = []
        done_tickers = set()

    total = len(contracts)
    successful = 0
    no_data = 0
    failed = 0
    processed_new = 0
    finalized = False

    try:
        for num, contract in enumerate(contracts, start=1):
            sym = contract["Ticker"]
            if sym in done_tickers:
                continue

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
                done_tickers.add(sym)
                if num % 50 == 0 or num == total:
                    logger.info("  [%d/%d] stock options downloaded (%d rows so far)", num, total, len(all_rows))

            except NoDataAvailable:
                no_data += 1
                done_tickers.add(sym)
            except Exception as err:
                failed += 1
                logger.error("  [%d/%d] %s FAILED: %s", num, total, sym, err)

            processed_new += 1
            if processed_new % 100 == 0:
                save_option_checkpoint(all_rows, done_tickers, ckpt_dir, ckpt_name)

            time.sleep(REQUEST_DELAY_SECONDS)

        if not all_rows:
            logger.warning("No stock options rows downloaded on %s", trading_date)
            return {"type": "stock_options", "contracts": total, "successful": 0, "rows": 0, "failed": failed, "output": None}

        df = pd.DataFrame(all_rows, columns=config.COLUMNS[:13])
        df["Date"] = pd.to_datetime(df["Date"]).dt.date
        df["Expiry"] = pd.to_datetime(df["Expiry"]).dt.date
        for col in ["Open", "High", "Low", "Close", "Volume", "OpenInterest", "Strike"]:
            df[col] = pd.to_numeric(df[col], errors="coerce")

        # Add DTE columns
        df = add_dte_columns(df, calendar_mgr, date_col="Date", expiry_col="Expiry")

        df = df.sort_values(["Underlying", "Expiry", "Strike", "OptionType", "Time"]).reset_index(drop=True)
        atomic_write_parquet(df, output_file, overwrite=True)
        clear_option_checkpoint(ckpt_dir, ckpt_name)
        finalized = True

        logger.info("Stock Options saved: %s (%d rows, %d contracts with data)", output_file, len(df), successful)
        return {
            "type": "stock_options",
            "contracts": total,
            "successful": successful,
            "no_data": no_data,
            "failed": failed,
            "rows": len(df),
            "output": str(output_file),
        }
    finally:
        if not finalized and (all_rows or done_tickers):
            save_option_checkpoint(all_rows, done_tickers, ckpt_dir, ckpt_name)


def collect_stocks(
    fyers,
    trading_date: date,
    output_dir: Path | str,
    stocks: list[str] | None = None,
    resume: bool = False,
) -> dict[str, Any]:
    """Collect both futures and options for NIFTY 50 stocks under output_dir."""
    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    fut_res = collect_stock_futures(
        fyers, trading_date, output_dir / "futures.parquet", stocks=stocks, resume=resume
    )
    opt_res = collect_stock_options(
        fyers, trading_date, output_dir / "options.parquet", stocks=stocks, resume=resume
    )

    return {
        "type": "stocks",
        "futures": fut_res,
        "options": opt_res,
        "rows": fut_res.get("rows", 0) + opt_res.get("rows", 0),
    }
