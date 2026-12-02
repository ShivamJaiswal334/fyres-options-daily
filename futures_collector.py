"""Index futures collection: 1-minute candles for the active monthly
contracts (near / next / far) of NIFTY, BANKNIFTY, and SENSEX.

Output schema (13 columns, SourceFile excluded):
  Ticker, Date, Time, Open, High, Low, Close, Volume, OpenInterest,
  Underlying, ContractSeries, Trading_DTE, Calendar_DTE

DTE is dynamically enriched via dte_engine using the official exchange calendar.
"""

from __future__ import annotations

import logging
import time
from datetime import date
from pathlib import Path

import pandas as pd

import config
import futures_symbols
from calendar_manager import get_nse_calendar
from dte_engine import calculate_dte_single
from fyers_common import (
    NoDataAvailable,
    atomic_write_parquet,
    call_with_retry,
    candle_datetime,
)

logger = logging.getLogger(__name__)

REQUEST_DELAY_SECONDS = config.REQUEST_DELAY_SECONDS
FUTURES_COLUMNS = config.FUTURES_COLUMNS


def download_futures_contract(
    fyers,
    contract: dict,
    trading_date: date,
    holiday_list: list[str] | None = None,
) -> list[dict]:
    """Download 1-minute candles for a single futures contract.

    Enriched with Trading_DTE and Calendar_DTE.
    Returns list of row dicts in FUTURES_COLUMNS order.
    """
    symbol = contract["symbol"]
    expiry_date = contract.get("expiry")

    # Pre-calculate DTE for this contract
    if expiry_date:
        tr_dte, cal_dte = calculate_dte_single(
            trading_date, expiry_date, holiday_list=holiday_list
        )
    else:
        tr_dte, cal_dte = 0, 0

    request = {
        "symbol": symbol,
        "resolution": "1",
        "date_format": "1",
        "range_from": trading_date.strftime("%Y-%m-%d"),
        "range_to": trading_date.strftime("%Y-%m-%d"),
        "cont_flag": "1",
        "oi_flag": "1",
    }

    response = call_with_retry(
        lambda: fyers.history(data=request),
        f"History {symbol}",
    )

    candles = response.get("candles", [])
    if not candles:
        raise NoDataAvailable(f"no candles for {symbol}")

    rows = []
    for candle in candles:
        if len(candle) < 7:
            raise RuntimeError(f"Unexpected candle structure: {candle}")

        dt = candle_datetime(candle[0])

        rows.append({
            "Ticker": contract["ticker"],
            "Date": dt.date(),
            "Time": dt.strftime("%H:%M:%S"),
            "Open": candle[1],
            "High": candle[2],
            "Low": candle[3],
            "Close": candle[4],
            "Volume": candle[5],
            "OpenInterest": candle[6],
            "Underlying": contract["underlying"],
            "ContractSeries": contract["contract_series"],
            "Trading_DTE": tr_dte,
            "Calendar_DTE": cal_dte,
        })

    return rows


def build_futures_dataframe(rows: list[dict]) -> pd.DataFrame:
    """Assemble collected rows into a typed, sorted futures DataFrame."""
    df = pd.DataFrame(rows, columns=FUTURES_COLUMNS)
    df["Date"] = pd.to_datetime(df["Date"]).dt.date

    for col in ["Open", "High", "Low", "Close", "Volume", "OpenInterest"]:
        df[col] = pd.to_numeric(df[col], errors="coerce")

    df["Trading_DTE"] = pd.to_numeric(df["Trading_DTE"], errors="coerce").fillna(0).astype("int64")
    df["Calendar_DTE"] = pd.to_numeric(df["Calendar_DTE"], errors="coerce").fillna(0).astype("int64")

    df = df.sort_values(
        ["Underlying", "ContractSeries", "Time"]
    ).reset_index(drop=True)
    return df


def collect_futures(fyers, trading_date: date, output_file: Path | str) -> dict:
    """Collect all index futures for one trading date and save to output_file.

    Writes to indices/futures.parquet.
    """
    output_file = Path(output_file)
    logger.info("-" * 60)
    logger.info("Collecting FUTURES for %s", trading_date)

    contracts, skipped = futures_symbols.resolve_all_futures(trading_date)

    for instrument, reason in skipped.items():
        logger.warning("Futures index skipped: %s (%s)", instrument, reason)

    if not contracts:
        raise RuntimeError(
            f"No futures contracts resolved for {trading_date}."
        )

    calendar_mgr = get_nse_calendar()
    holiday_list = calendar_mgr.get_holidays_list()

    all_rows = []
    total = len(contracts)
    successful = 0
    no_data = 0
    failed = 0

    for number, contract in enumerate(contracts, start=1):
        logger.info(
            "  [%s/%s] %s (%s, series=%s, expiry=%s)",
            number, total, contract["symbol"], contract["ticker"],
            contract["contract_series"], contract["expiry"],
        )

        try:
            rows = download_futures_contract(
                fyers, contract, trading_date, holiday_list=holiday_list
            )
            all_rows.extend(rows)
            successful += 1
            logger.info("    Candles: %s", len(rows))

        except NoDataAvailable as no_data_error:
            no_data += 1
            logger.info("    No trades: %s", no_data_error)

        except Exception as error:  # noqa: BLE001
            failed += 1
            logger.error("    FAILED: %s", error)

        time.sleep(REQUEST_DELAY_SECONDS)

    if not all_rows:
        raise RuntimeError(
            f"No futures data downloaded on {trading_date}."
        )

    df = build_futures_dataframe(all_rows)
    atomic_write_parquet(df, output_file, overwrite=True)

    logger.info(
        "Futures saved: %s (%s rows, %s contracts with data, "
        "%s no trades, %s failed, %s indexes skipped)",
        output_file, len(df), successful, no_data, failed, len(skipped),
    )

    return {
        "type": "futures",
        "contracts": total,
        "successful": successful,
        "no_data": no_data,
        "failed": failed,
        "skipped_indexes": list(skipped.keys()),
        "rows": len(df),
        "output": str(output_file),
    }
