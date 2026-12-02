"""Spot (index underlying) collection: 1-minute candles for NIFTY,
BANKNIFTY, and SENSEX indexes.

Output matches the historical spot files (Nifty 50.csv, Nifty Bank.csv,
Sensex.csv): 6-column config.SPOT_COLUMNS schema
(timestamp, Open, High, Low, Close, Volume).

Saves into indices/spot/ directory.
"""

from __future__ import annotations

import logging
import time
from datetime import date
from pathlib import Path

import pandas as pd

import config
from fyers_common import (
    NoDataAvailable,
    atomic_write_csv,
    call_with_retry,
    candle_datetime,
)

logger = logging.getLogger(__name__)

REQUEST_DELAY_SECONDS = config.REQUEST_DELAY_SECONDS
SPOT_COLUMNS = config.SPOT_COLUMNS
SPOT_UNDERLYINGS = config.SPOT_UNDERLYINGS

_TIMESTAMP_FORMAT = "%Y-%m-%d %H:%M:%S"


def download_spot_index(fyers, symbol: str, trading_date: date) -> list[dict]:
    """Download 1-minute index candles for one index symbol."""
    request = {
        "symbol": symbol,
        "resolution": "1",
        "date_format": "1",
        "range_from": trading_date.strftime("%Y-%m-%d"),
        "range_to": trading_date.strftime("%Y-%m-%d"),
        "cont_flag": "1",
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
        if len(candle) < 6:
            raise RuntimeError(f"Unexpected candle structure: {candle}")

        dt = candle_datetime(candle[0])

        rows.append({
            "timestamp": dt.strftime(_TIMESTAMP_FORMAT),
            "Open": candle[1],
            "High": candle[2],
            "Low": candle[3],
            "Close": candle[4],
            "Volume": candle[5],
        })

    return rows


def build_spot_dataframe(rows: list[dict]) -> pd.DataFrame:
    """Assemble collected candles into a typed, time-ordered spot frame."""
    df = pd.DataFrame(rows, columns=SPOT_COLUMNS)

    for col in ["Open", "High", "Low", "Close", "Volume"]:
        df[col] = pd.to_numeric(df[col], errors="coerce")

    df = (
        df.sort_values("timestamp")
        .drop_duplicates(subset=["timestamp"], keep="first")
        .reset_index(drop=True)
    )
    return df


def collect_spot(fyers, trading_date: date, output_dir: Path | str) -> dict:
    """Collect spot candles for all indexes and save one CSV per index under output_dir."""
    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    logger.info("-" * 60)
    logger.info("Collecting SPOT for %s into %s", trading_date, output_dir)

    per_index = {}
    successful = 0
    no_data = 0
    failed = 0
    outputs = {}

    for instrument, spec in SPOT_UNDERLYINGS.items():
        symbol = spec["symbol"]
        file_stem = spec["file_stem"]

        logger.info("  %s (%s)", instrument, symbol)

        try:
            rows = download_spot_index(fyers, symbol, trading_date)
            df = build_spot_dataframe(rows)

            output_file = output_dir / config.spot_filename(file_stem)
            atomic_write_csv(df, output_file, overwrite=True)

            per_index[instrument] = len(df)
            outputs[instrument] = str(output_file)
            successful += 1
            logger.info("    Candles: %s -> %s", len(df), output_file)

        except NoDataAvailable as no_data_error:
            no_data += 1
            logger.info("    No data: %s", no_data_error)

        except Exception as error:  # noqa: BLE001
            failed += 1
            logger.error("    FAILED %s: %s", instrument, error)

        time.sleep(REQUEST_DELAY_SECONDS)

    if successful == 0:
        raise RuntimeError(
            f"No spot data downloaded for any index on {trading_date}."
        )

    logger.info(
        "Spot saved: %s indexes with data, %s no data, %s failed | %s",
        successful, no_data, failed,
        ", ".join(f"{k}={v}" for k, v in per_index.items()),
    )

    return {
        "type": "spot",
        "indexes": len(SPOT_UNDERLYINGS),
        "successful": successful,
        "no_data": no_data,
        "failed": failed,
        "rows_per_index": per_index,
        "rows": sum(per_index.values()),
        "outputs": outputs,
    }
