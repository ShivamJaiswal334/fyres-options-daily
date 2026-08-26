"""Multi-instrument, multi-expiry FYERS historical options collector.

Downloads 1-minute OHLCV + OI candles for ALL active option contracts
across NIFTY, BANKNIFTY, and SENSEX (all expiries: current week,
next week, monthly) and saves them in a single Parquet file per
trading date:

    data/date=YYYY-MM-DD/options.parquet

Usage:
    python production_collector.py                     # today
    python production_collector.py --date 2026-08-21   # specific day
    python production_collector.py --start-date 2026-08-18 --end-date 2026-08-22
"""

import argparse
import json
import logging
import time
from datetime import datetime, timedelta, time as dt_time
from pathlib import Path

import pandas as pd
from fyers_apiv3 import fyersModel

import config
from nse_holidays import is_nse_holiday, get_holiday_name


# ============================================================
# CONFIGURATION
# ============================================================

APP_ID = config.APP_ID
APP_TYPE = config.APP_TYPE

UNDERLYINGS = config.UNDERLYINGS
DEFAULT_UNDERLYINGS = config.DEFAULT_UNDERLYINGS

START_DATE = config.START_DATE
END_DATE = config.END_DATE

STRIKE_COUNT = config.STRIKE_COUNT
REQUEST_DELAY_SECONDS = config.REQUEST_DELAY_SECONDS
MAX_RETRIES = config.MAX_RETRIES
INITIAL_RETRY_DELAY = config.INITIAL_RETRY_DELAY_SECONDS

TOKEN_FILE = config.TOKEN_FILE
DATA_DIR = config.DATA_DIR
LOG_DIR = config.LOG_DIR

IST = config.IST
COLUMNS = config.COLUMNS

EXPECTED_INTRADAY_CANDLES = getattr(
    config, "EXPECTED_INTRADAY_CANDLES", 385
)


# ============================================================
# LOGGING
# ============================================================

LOG_DIR.mkdir(parents=True, exist_ok=True)
LOG_FILE = LOG_DIR / "production_collector.log"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[
        logging.FileHandler(LOG_FILE),
        logging.StreamHandler(),
    ],
    force=True,
)
logger = logging.getLogger(__name__)


# ============================================================
# FYERS CLIENT
# ============================================================

def create_fyers_client():
    if not TOKEN_FILE.exists():
        raise FileNotFoundError(
            f"Token file not found: {TOKEN_FILE}\n"
            "Run 'python login.py' first to authenticate."
        )

    with TOKEN_FILE.open("r", encoding="utf-8") as f:
        token_data = json.load(f)

    access_token = token_data.get("access_token")
    if not access_token:
        raise RuntimeError(
            f"access_token missing from {TOKEN_FILE}\n"
            "Run 'python login.py' to generate a fresh token."
        )

    # Warn if token is stale (FYERS tokens expire daily).
    token_date = datetime.fromtimestamp(
        TOKEN_FILE.stat().st_mtime, tz=IST
    ).date()
    today_ist = datetime.now(IST).date()

    if token_date != today_ist:
        logger.warning(
            "Token saved on %s (today is %s IST). "
            "FYERS tokens expire daily — run 'python login.py' "
            "if requests fail.",
            token_date, today_ist,
        )

    client_id = f"{APP_ID}-{APP_TYPE}"
    return fyersModel.FyersModel(
        client_id=client_id,
        token=access_token,
        is_async=False,
        log_path="",
    )


# ============================================================
# RETRY WRAPPER
# ============================================================

class NoDataAvailable(RuntimeError):
    """FYERS gave a definitive "no data" for this request.

    This is not a fault and must not be retried. It means the contract
    did not trade in the requested window, which is normal for strikes
    far from ATM and for far-dated expiries. Retrying costs four API
    calls and seven seconds of backoff per dead contract for an answer
    that will never change.
    """


def _is_no_data_response(response):
    """True if FYERS says this contract had no trades.

    Dead strikes return: {'candles': [], 's': 'no_data', 'message': '', 'code': 200}
    The key signal is s='no_data'. Message is blank.
    """
    if not isinstance(response, dict):
        return False

    status = str(response.get("s", "")).lower()
    message = str(response.get("message", "")).lower()

    # Primary: FYERS explicitly says no_data
    if status == "no_data":
        return True

    # Fallback: message contains known phrases
    if "no data" in message or "no candle" in message:
        return True

    return False


def call_with_retry(function, description, require_ok=True):
    last_error = None
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            response = function()
            if (
                require_ok
                and isinstance(response, dict)
                and response.get("s") != "ok"
            ):
                # A definitive "no data" is an answer, not a failure.
                if _is_no_data_response(response):
                    raise NoDataAvailable(
                        response.get("message") or "no data"
                    )
                raise RuntimeError(response)
            return response

        except NoDataAvailable:
            # Terminal by design: do not burn retries or backoff.
            raise

        except Exception as error:
            last_error = error
            logger.warning(
                "%s failed (attempt %s/%s): %s",
                description, attempt, MAX_RETRIES, error,
            )
            if attempt < MAX_RETRIES:
                delay = INITIAL_RETRY_DELAY * (2 ** (attempt - 1))
                logger.info("Retrying in %.1f seconds...", delay)
                time.sleep(delay)

    raise RuntimeError(
        f"{description} failed after {MAX_RETRIES} attempts: {last_error}"
    )


# ============================================================
# EXPIRY HELPERS
# ============================================================

def parse_expiry_date(value):
    if not value:
        return None
    try:
        return datetime.strptime(str(value), "%d-%m-%Y").date()
    except ValueError:
        return None


def get_expiry_targets(expiry_data, trading_date, max_days_ahead=35):
    """Return [(expiry_date, epoch_string)] for expiries in range.

    FYERS gives us both the human date ("25-08-2026") and the epoch
    ("1787652600"). The epoch is what the optionchain API accepts as
    its `timestamp` parameter to select a specific expiry.

    Default window is 5 weeks: current week + next 4 weeklies + the
    monthly. Anything further out has near-zero intraday liquidity.
    """
    targets = {}

    for item in expiry_data:
        expiry_date = parse_expiry_date(item.get("date"))
        if expiry_date is None:
            continue
        if expiry_date < trading_date:
            continue
        if (expiry_date - trading_date).days > max_days_ahead:
            continue

        epoch = item.get("expiry")
        if epoch in (None, ""):
            continue

        targets[expiry_date] = str(epoch)

    if not targets:
        raise RuntimeError(
            f"No expiries within {max_days_ahead} days of {trading_date} "
            "returned by FYERS."
        )

    return [(d, targets[d]) for d in sorted(targets)]


# ============================================================
# OPTION CONTRACT DISCOVERY (ALL EXPIRIES)
# ============================================================

def discover_contracts(fyers, instrument, trading_date):
    """Discover option contracts across ALL active expiries.

    FYERS optionchain returns contracts for only ONE expiry per call.
    So we call it once with timestamp="" purely to read the list of
    available expiries, then call it again once per expiry using that
    expiry's epoch as the timestamp.
    """

    instrument_config = UNDERLYINGS.get(instrument)
    if not instrument_config:
        raise ValueError(f"Unknown underlying: {instrument}")

    option_chain_symbol = instrument_config["symbol"]

    logger.info("Requesting option chain for %s...", instrument)

    # First call: read the available expiry list.
    request = {
        "symbol": option_chain_symbol,
        "strikecount": STRIKE_COUNT,
        "timestamp": "",
    }

    response = call_with_retry(
        lambda: fyers.optionchain(data=request),
        f"Option-chain {instrument}",
    )

    data = response.get("data", {})
    expiry_data = data.get("expiryData", [])

    logger.info(
        "%s: %s expiries listed by FYERS",
        instrument, len(expiry_data),
    )

    # Expiries to collect, each with the epoch the API needs
    targets = get_expiry_targets(expiry_data, trading_date)
    logger.info(
        "%s: collecting %s expiries: %s",
        instrument, len(targets),
        ", ".join(str(d) for d, _ in targets),
    )

    # Build prefix filter
    if instrument == "BANKNIFTY":
        expected_prefixes = ["NSE:BANKNIFTY", "BANKNIFTY"]
    elif instrument == "NIFTY":
        expected_prefixes = ["NSE:NIFTY", "NIFTY"]
    elif instrument == "SENSEX":
        expected_prefixes = ["BSE:SENSEX", "SENSEX"]
    else:
        expected_prefixes = []

    contracts = {}

    # ------------------------------------------------------------
    # One optionchain call per expiry.
    #
    # Contracts are tagged with the expiry WE REQUESTED rather than
    # a field read back off each option. The option payload does not
    # reliably carry its own expiry, and trusting it caused every
    # contract to be labelled with the nearest expiry.
    # ------------------------------------------------------------

    for expiry_date, expiry_epoch in targets:

        logger.info(
            "%s: fetching expiry %s (epoch %s)...",
            instrument, expiry_date, expiry_epoch,
        )

        exp_request = {
            "symbol": option_chain_symbol,
            "strikecount": STRIKE_COUNT,
            "timestamp": expiry_epoch,
        }

        try:
            exp_response = fyers.optionchain(data=exp_request)
        except Exception as error:
            logger.warning(
                "%s: expiry %s request raised: %s",
                instrument, expiry_date, error,
            )
            time.sleep(REQUEST_DELAY_SECONDS)
            continue

        if not isinstance(exp_response, dict) or exp_response.get("s") != "ok":
            logger.warning(
                "%s: expiry %s rejected by FYERS: %s",
                instrument, expiry_date,
                exp_response.get("message", exp_response)
                if isinstance(exp_response, dict) else exp_response,
            )
            time.sleep(REQUEST_DELAY_SECONDS)
            continue

        exp_options = (
            exp_response.get("data", {}).get("optionsChain", [])
        )

        added = 0

        for option in exp_options:
            symbol = option.get("symbol")
            option_type = option.get("option_type")
            strike_price = option.get("strike_price")

            if not symbol:
                continue
            if option_type not in ("CE", "PE"):
                continue
            if strike_price in (None, -1):
                continue

            try:
                strike = int(strike_price)
            except (TypeError, ValueError):
                continue

            # Prefix filter keeps a NIFTY query from picking up BANKNIFTY
            symbol_upper = symbol.upper()
            if expected_prefixes:
                if not any(
                    symbol_upper.startswith(p) for p in expected_prefixes
                ):
                    continue

            contracts[symbol] = {
                "Ticker": symbol,
                "Underlying": instrument,
                "Expiry": expiry_date,
                "Strike": strike,
                "OptionType": option_type,
            }
            added += 1

        logger.info(
            "%s: expiry %s gave %s usable contracts "
            "(%s raw rows returned)",
            instrument, expiry_date, added, len(exp_options),
        )

        time.sleep(REQUEST_DELAY_SECONDS)

    contracts = list(contracts.values())

    if not contracts:
        raise RuntimeError(
            f"No CE/PE contracts discovered for {instrument}."
        )

    expiry_counts = {}
    for c in contracts:
        e = str(c["Expiry"])
        expiry_counts[e] = expiry_counts.get(e, 0) + 1

    logger.info(
        "%s: %s total contracts | per-expiry: %s",
        instrument, len(contracts),
        ", ".join(f"{k}={v}" for k, v in sorted(expiry_counts.items())),
    )

    return contracts


# ============================================================
# CHECK IF DATE ALREADY COLLECTED
# ============================================================

def check_existing_daily_file(trading_date):
    """Check if the combined daily Parquet already exists and is valid."""

    date_string = trading_date.isoformat()
    output_file = DATA_DIR / f"date={date_string}" / "options.parquet"

    if not output_file.exists():
        return None

    logger.info("Existing file found for %s, validating...", trading_date)

    try:
        df = pd.read_parquet(output_file, engine="pyarrow")

        if df.empty:
            logger.warning("Existing file is empty — will re-collect.")
            return None

        if list(df.columns) != COLUMNS:
            logger.warning("Existing file has wrong columns — will re-collect.")
            return None

        underlyings = sorted(df["Underlying"].unique())
        expiries = sorted(str(e) for e in df["Expiry"].unique())
        contracts = df["Ticker"].nunique()

        logger.info(
            "SKIPPING %s — valid data exists: %s rows, %s contracts, "
            "underlyings=%s, expiries=%s",
            trading_date, len(df), contracts, underlyings, expiries,
        )

        return {
            "date": trading_date,
            "status": "already_collected",
            "contracts": contracts,
            "successful": 0,
            "failed": 0,
            "rows": len(df),
            "downloaded_rows": 0,
            "skipped": True,
        }

    except Exception as e:
        logger.warning(
            "Existing file for %s is corrupt (%s) — will re-collect.",
            trading_date, e,
        )
        return None


# ============================================================
# DOWNLOAD ONE CONTRACT
# ============================================================

def download_contract(fyers, contract, trading_date):
    symbol = contract["Ticker"]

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
        # s=ok but empty: the contract exists and simply did not trade.
        raise NoDataAvailable(f"no candles for {symbol}")

    rows = []
    for candle in candles:
        if len(candle) < 7:
            raise RuntimeError(f"Unexpected candle structure: {candle}")

        dt = datetime.fromtimestamp(candle[0], tz=IST)

        rows.append({
            "Ticker": symbol,
            "Date": dt.date(),
            "Time": dt.strftime("%H:%M:%S"),
            "Open": candle[1],
            "High": candle[2],
            "Low": candle[3],
            "Close": candle[4],
            "Volume": candle[5],
            "OpenInterest": candle[6],
            "Underlying": contract["Underlying"],
            "Expiry": contract["Expiry"],
            "Strike": contract["Strike"],
            "OptionType": contract["OptionType"],
        })

    return rows


# ============================================================
# DATA VALIDATION
# ============================================================

def validate_dataframe(df):
    """Validate the combined daily DataFrame."""
    errors = []

    if list(df.columns) != COLUMNS:
        errors.append("Unexpected column structure.")

    if df.empty:
        errors.append("DataFrame is empty.")
        return False, errors

    # Missing values
    for col in COLUMNS:
        if df[col].isna().any():
            errors.append(f"Missing values in {col}.")

    # Option type
    bad_types = set(df["OptionType"].dropna().unique()) - {"CE", "PE"}
    if bad_types:
        errors.append(f"Invalid OptionType: {bad_types}")

    # Duplicates
    dupes = df.duplicated(subset=["Ticker", "Date", "Time"]).sum()
    if dupes:
        errors.append(f"Duplicate rows: {dupes}")

    # OHLC sanity
    invalid_ohlc = (
        (df["High"] < df["Low"])
        | (df["High"] < df["Open"])
        | (df["High"] < df["Close"])
        | (df["Low"] > df["Open"])
        | (df["Low"] > df["Close"])
    ).sum()
    if invalid_ohlc:
        errors.append(f"Invalid OHLC rows: {invalid_ohlc}")

    # Strike
    if (df["Strike"] <= 0).any():
        errors.append("Non-positive strike price.")

    return len(errors) == 0, errors


# ============================================================
# SAVE COMBINED DAILY FILE
# ============================================================

def save_daily_file(df, trading_date):
    """Save one Parquet per day: data/date=YYYY-MM-DD/options.parquet

    Contains ALL indexes, ALL expiries, ALL strikes for that day.
    Uses zstd compression for ~60% size reduction.
    """

    date_string = trading_date.isoformat()
    output_dir = DATA_DIR / f"date={date_string}"
    output_dir.mkdir(parents=True, exist_ok=True)

    output_file = output_dir / "options.parquet"
    temp_file = output_dir / "options.tmp.parquet"

    if output_file.exists():
        raise FileExistsError(
            f"Refusing to overwrite: {output_file}"
        )

    # Atomic write: temp file -> validate -> rename
    df.to_parquet(temp_file, engine="pyarrow", index=False, compression="zstd")

    try:
        read_back = pd.read_parquet(temp_file, engine="pyarrow")

        if len(read_back) != len(df):
            raise RuntimeError("Read-back row count mismatch.")

        valid, errors = validate_dataframe(read_back)
        if not valid:
            raise RuntimeError(
                "Read-back validation failed: " + "; ".join(errors)
            )

        temp_file.replace(output_file)

    except Exception:
        temp_file.unlink(missing_ok=True)
        raise

    logger.info("Saved: %s (%s rows, zstd compressed)", output_file, len(df))
    return output_file


# ============================================================
# PROCESS ONE TRADING DATE
# ============================================================

def process_date(fyers, trading_date, selected_underlyings):
    """Download ALL contracts for ALL indexes/expiries, save one file."""

    logger.info("=" * 80)
    logger.info("Processing: %s", trading_date)
    logger.info("=" * 80)

    # Already collected?
    existing = check_existing_daily_file(trading_date)
    if existing:
        return existing

    # Discover and download for each index
    all_rows = []
    total_contracts = 0
    total_successful = 0
    total_failed = 0
    total_no_data = 0

    for instrument in selected_underlyings:

        logger.info("-" * 60)
        logger.info("Discovering %s...", instrument)

        try:
            contracts = discover_contracts(fyers, instrument, trading_date)
        except Exception as e:
            logger.error("FAILED to discover %s: %s", instrument, e)
            total_failed += 1
            continue

        total_contracts += len(contracts)

        for number, contract in enumerate(contracts, start=1):
            symbol = contract["Ticker"]
            logger.info(
                "  [%s/%s] %s (expiry=%s)",
                number, len(contracts), symbol, contract["Expiry"],
            )

            try:
                rows = download_contract(fyers, contract, trading_date)
                all_rows.extend(rows)
                total_successful += 1
                logger.info("    Candles: %s", len(rows))

            except NoDataAvailable as no_data:
                # Contract did not trade. Expected for illiquid strikes
                # and far-dated expiries; not a collection fault.
                total_no_data += 1
                logger.info("    No trades: %s", no_data)

            except Exception as error:
                total_failed += 1
                logger.error("    FAILED: %s", error)

            time.sleep(REQUEST_DELAY_SECONDS)

    if not all_rows:
        raise RuntimeError(
            f"No data downloaded for any index on {trading_date}."
        )

    # Build combined DataFrame
    df = pd.DataFrame(all_rows, columns=COLUMNS)
    df["Date"] = pd.to_datetime(df["Date"]).dt.date
    df["Expiry"] = pd.to_datetime(df["Expiry"]).dt.date

    for col in ["Open", "High", "Low", "Close", "Volume", "OpenInterest", "Strike"]:
        df[col] = pd.to_numeric(df[col], errors="coerce")

    df = df.sort_values(
        ["Underlying", "Expiry", "Strike", "OptionType", "Time"]
    ).reset_index(drop=True)

    # Validate
    valid, errors = validate_dataframe(df)
    if not valid:
        for err in errors:
            logger.error("VALIDATION ERROR: %s", err)
        raise RuntimeError("Data validation failed.")

    # Log summary before save
    underlyings = sorted(df["Underlying"].unique())
    expiries = sorted(str(e) for e in df["Expiry"].unique())
    logger.info(
        "Collected: %s rows | %s unique contracts | "
        "indexes=%s | expiries=%s",
        len(df), df["Ticker"].nunique(), underlyings, expiries,
    )

    logger.info(
        "Contracts: %s discovered | %s with data | %s no trades | %s failed",
        total_contracts, total_successful, total_no_data, total_failed,
    )

    # Save single daily file
    output_file = save_daily_file(df, trading_date)

    return {
        "date": trading_date,
        "status": "downloaded",
        "contracts": total_contracts,
        "successful": total_successful,
        "failed": total_failed,
        "no_data": total_no_data,
        "rows": len(df),
        "downloaded_rows": len(df),
        "skipped": False,
        "output": str(output_file),
    }


# ============================================================
# COMMAND LINE
# ============================================================

def parse_args():
    parser = argparse.ArgumentParser(
        description=(
            "Download 1-min option candles for ALL active expiries "
            "(weekly + monthly) across NIFTY, BANKNIFTY, SENSEX. "
            "Saves one Parquet per trading date."
        )
    )

    parser.add_argument(
        "--date",
        help="Single date (YYYY-MM-DD). Sets both start and end.",
    )
    parser.add_argument(
        "--start-date", default=START_DATE,
        help="First date (YYYY-MM-DD). Default: today IST.",
    )
    parser.add_argument(
        "--end-date", default=END_DATE,
        help="Last date (YYYY-MM-DD). Default: today IST.",
    )
    parser.add_argument(
        "--data-dir", type=Path, default=DATA_DIR,
    )
    parser.add_argument(
        "--token-file", type=Path, default=TOKEN_FILE,
    )
    parser.add_argument(
        "--underlying", action="append",
        choices=sorted(UNDERLYINGS.keys()),
        help="Underlying to collect. Repeat for multiple. Default: all.",
    )

    return parser.parse_args()


# ============================================================
# MAIN
# ============================================================

def main():
    args = parse_args()

    global START_DATE, END_DATE, DATA_DIR, TOKEN_FILE

    if args.date:
        args.start_date = args.date
        args.end_date = args.date

    START_DATE = args.start_date
    END_DATE = args.end_date
    DATA_DIR = args.data_dir
    TOKEN_FILE = args.token_file

    selected_underlyings = (
        args.underlying if args.underlying else DEFAULT_UNDERLYINGS
    )

    start_time = time.time()

    logger.info("=" * 80)
    logger.info("FYERS OPTIONS COLLECTOR - ALL EXPIRIES")
    logger.info("=" * 80)
    logger.info("Underlyings   : %s", ", ".join(selected_underlyings))
    logger.info("Date range    : %s -> %s", START_DATE, END_DATE)
    logger.info("Strike count  : %s (per side of ATM)", STRIKE_COUNT)

    # Parse dates
    start_date = datetime.strptime(START_DATE, "%Y-%m-%d").date()
    end_date = datetime.strptime(END_DATE, "%Y-%m-%d").date()

    if end_date < start_date:
        raise ValueError("END_DATE cannot be before START_DATE.")

    # FYERS client
    logger.info("Creating FYERS client...")
    fyers = create_fyers_client()

    try:
        profile = fyers.get_profile()
        if profile.get("s") == "ok":
            name = profile.get("data", {}).get("name", "Unknown")
            fy_id = profile.get("data", {}).get("fy_id", "")
            logger.info("Logged in as: %s (%s)", name, fy_id)
        else:
            logger.warning(
                "Could not fetch profile: %s",
                profile.get("message", profile),
            )
    except Exception as e:
        logger.warning("Profile fetch failed: %s", e)

    logger.info("FYERS client ready.")

    # Date loop
    results = []
    total_weekends = 0
    total_holidays = 0

    current_date = start_date
    while current_date <= end_date:

        if current_date.weekday() >= 5:
            total_weekends += 1
            logger.info("Skipping weekend: %s", current_date)
            current_date += timedelta(days=1)
            continue

        if is_nse_holiday(current_date):
            total_holidays += 1
            logger.info(
                "Skipping NSE holiday: %s - %s",
                current_date, get_holiday_name(current_date),
            )
            current_date += timedelta(days=1)
            continue

        try:
            result = process_date(fyers, current_date, selected_underlyings)
            results.append(result)
        except Exception:
            logger.exception("FAILED: %s", current_date)
            results.append({
                "date": current_date,
                "status": "failed",
                "contracts": 0,
                "successful": 0,
                "failed": 1,
                "rows": 0,
                "downloaded_rows": 0,
                "skipped": False,
            })

        current_date += timedelta(days=1)

    # ========================================================
    # SUMMARY
    # ========================================================

    runtime = time.time() - start_time

    dates_downloaded = sum(1 for r in results if r["status"] == "downloaded")
    dates_skipped = sum(1 for r in results if r["status"] == "already_collected")
    dates_failed = sum(1 for r in results if r["status"] == "failed")
    total_rows = sum(r.get("downloaded_rows", 0) for r in results)
    total_contracts = sum(r.get("contracts", 0) for r in results)
    total_successful = sum(r.get("successful", 0) for r in results)
    total_failed_contracts = sum(r.get("failed", 0) for r in results)
    total_no_data_contracts = sum(r.get("no_data", 0) for r in results)

    logger.info("=" * 80)
    logger.info("COLLECTION SUMMARY")
    logger.info("=" * 80)
    logger.info("Underlyings            : %s", ", ".join(selected_underlyings))
    logger.info("Weekends skipped       : %s", total_weekends)
    logger.info("Holidays skipped       : %s", total_holidays)
    logger.info("Dates downloaded       : %s", dates_downloaded)
    logger.info("Dates already existed  : %s", dates_skipped)
    logger.info("Dates failed           : %s", dates_failed)
    logger.info("Total contracts found  : %s", total_contracts)
    logger.info("Contracts with data    : %s", total_successful)
    logger.info("Contracts no trades    : %s", total_no_data_contracts)
    logger.info("Failed downloads       : %s", total_failed_contracts)
    logger.info("Total rows saved       : %s", total_rows)
    logger.info("Runtime                : %.1f seconds", runtime)
    logger.info("Output directory       : %s", DATA_DIR)
    logger.info("Log file               : %s", LOG_FILE)

    if dates_failed == 0:
        logger.info("SUCCESS: ALL DATES COLLECTED")
    else:
        logger.error("RESULT: SOME DATES FAILED - INVESTIGATE")
        raise SystemExit(1)


if __name__ == "__main__":
    main()
