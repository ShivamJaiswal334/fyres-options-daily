from __future__ import annotations

import os
from datetime import date, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

from dotenv import load_dotenv

load_dotenv()

# India market timezone
IST = ZoneInfo("Asia/Kolkata")

APP_ID = os.getenv("APP_ID")
APP_TYPE = "100"

# ------------------------------------------------------------
# PATHS AND DIRECTORIES
# ------------------------------------------------------------
TOKEN_FILE = Path("fyers_access_token.json")
DATA_DIR = Path("data")
DATA_INCOMING_DIR = DATA_DIR / "incoming"
DATA_PROCESSED_DIR = DATA_DIR / "processed"
ARCHIVE_DIR = Path("archive")
LOG_DIR = Path("logs")
CONFIG_DIR = Path("config")

HOLIDAYS_NSE_FILE = CONFIG_DIR / "holidays_nse.json"
HOLIDAYS_MCX_FILE = CONFIG_DIR / "holidays_mcx.json"
AUDIT_JOURNAL_FILE = ARCHIVE_DIR / "ingestion_journal.jsonl"
AUDIT_CALENDAR_FILE = ARCHIVE_DIR / "audit_calendar.csv"


def incoming_date_dir(trading_date: date | str) -> Path:
    """Path to incoming daily extraction folder: data/incoming/date=YYYY-MM-DD/"""
    d_str = str(trading_date)[:10]
    return DATA_INCOMING_DIR / f"date={d_str}"


def processed_date_dir(trading_date: date | str) -> Path:
    """Path to processed daily folder after archive merge: data/processed/date=YYYY-MM-DD/"""
    d_str = str(trading_date)[:10]
    return DATA_PROCESSED_DIR / f"date={d_str}"


# ------------------------------------------------------------
# INDEX CONFIGURATION
# ------------------------------------------------------------
DEFAULT_UNDERLYINGS = [
    "NIFTY",
    "BANKNIFTY",
    "SENSEX",
]

UNDERLYINGS = {
    "NIFTY": {
        "symbol": "NSE:NIFTY50-INDEX",
        "exchange": "NSE",
    },
    "BANKNIFTY": {
        "symbol": "NSE:NIFTYBANK-INDEX",
        "exchange": "NSE",
    },
    "SENSEX": {
        "symbol": "BSE:SENSEX-INDEX",
        "exchange": "BSE",
    },
}

OPTIONS_EXCHANGE = {
    "NIFTY": "NSE",
    "BANKNIFTY": "NSE",
    "SENSEX": "BSE",
}

OPTIONS_FILENAMES = {
    "NSE": "options_nse.parquet",
    "BSE": "options_bse.parquet",
}

# ------------------------------------------------------------
# FUTURES CONFIGURATION
# ------------------------------------------------------------
FUTURES_UNDERLYINGS = [
    "NIFTY",
    "BANKNIFTY",
    "SENSEX",
]

FUTURES_SYMBOLS = {
    "NIFTY": {"root": "NIFTY", "exchange": "NSE", "segment": "NSE_FO"},
    "BANKNIFTY": {"root": "BANKNIFTY", "exchange": "NSE", "segment": "NSE_FO"},
    "SENSEX": {"root": "SENSEX", "exchange": "BSE", "segment": "BSE_FO"},
}

FUTURES_CONTRACT_SERIES = ["I", "II", "III"]
FUTURES_CONTRACT_COUNT = len(FUTURES_CONTRACT_SERIES)
FUTURES_FILENAME = "futures.parquet"

# ------------------------------------------------------------
# SPOT (INDEX UNDERLYING) CONFIGURATION
# ------------------------------------------------------------
SPOT_UNDERLYINGS = {
    "NIFTY": {"symbol": "NSE:NIFTY50-INDEX", "file_stem": "Nifty 50"},
    "BANKNIFTY": {"symbol": "NSE:NIFTYBANK-INDEX", "file_stem": "Nifty Bank"},
    "SENSEX": {"symbol": "BSE:SENSEX-INDEX", "file_stem": "Sensex"},
}

def spot_filename(file_stem: str) -> str:
    """Per-day spot CSV name for a given index file stem."""
    return f"spot_{file_stem}.csv"

# ------------------------------------------------------------
# NIFTY 50 STOCKS CONFIGURATION
# ------------------------------------------------------------
NIFTY50_STOCKS = [
    "ADANIENT", "ADANIPORTS", "APOLLOHOSP", "ASIANPAINT", "AXISBANK",
    "BAJAJ-AUTO", "BAJFINANCE", "BAJAJFINSV", "BEL", "BPCL",
    "BHARTIARTL", "BRITANNIA", "CIPLA", "COALINDIA", "DRREDDY",
    "EICHERMOT", "GRASIM", "HCLTECH", "HDFCBANK", "HDFCLIFE",
    "HEROMOTOCO", "HINDALCO", "HINDUNILVR", "ICICIBANK", "ITC",
    "INDUSINDBK", "INFY", "JSWSTEEL", "KOTAKBANK", "LT",
    "M&M", "MARUTI", "NTPC", "NESTLEIND", "ONGC",
    "POWERGRID", "RELIANCE", "SBILIFE", "SHRIRAMFIN", "SBIN",
    "SUNPHARMA", "TCS", "TATACONSUM", "TMPV", "TATASTEEL",
    "TECHM", "TITAN", "TRENT", "ULTRACEMCO", "WIPRO",
]

# ------------------------------------------------------------
# MCX COMMODITIES CONFIGURATION
# ------------------------------------------------------------
MCX_COMMODITIES = [
    "CRUDEOIL",
    "CRUDEOILM",
    "NATURALGAS",
    "NATGASMINI",
    "GOLD",
    "GOLDM",
    "SILVER",
    "SILVERM",
]

MCX_OPTIONS_COMMODITIES = [
    "CRUDEOIL",
    "CRUDEOILM",
    "NATURALGAS",
    "NATGASMINI",
    "GOLD",
    "GOLDM",
    "SILVER",
    "SILVERM",
]

# ------------------------------------------------------------
# SYMBOL MASTER URLS (CDN)
# ------------------------------------------------------------
SYMBOL_MASTER_URLS = {
    "NSE_FO": "https://public.fyers.in/sym_details/NSE_FO.csv",
    "BSE_FO": "https://public.fyers.in/sym_details/BSE_FO.csv",
    "MCX_COM": "https://public.fyers.in/sym_details/MCX_COM.csv",
}

# ------------------------------------------------------------
# SCHEMAS (ZERO REDUNDANT COLUMNS)
# ------------------------------------------------------------
OPTIONS_COLUMNS = [
    "Ticker",
    "Date",
    "Time",
    "Open",
    "High",
    "Low",
    "Close",
    "Volume",
    "OpenInterest",
    "Underlying",
    "Expiry",
    "Strike",
    "OptionType",
    "Trading_DTE",
    "Calendar_DTE",
]
COLUMNS = OPTIONS_COLUMNS  # Backward compatibility alias

# Futures: 13 columns. SourceFile is excluded.
FUTURES_COLUMNS = [
    "Ticker",
    "Date",
    "Time",
    "Open",
    "High",
    "Low",
    "Close",
    "Volume",
    "OpenInterest",
    "Underlying",
    "ContractSeries",
    "Trading_DTE",
    "Calendar_DTE",
]

# Spot: 6 columns
SPOT_COLUMNS = [
    "timestamp",
    "Open",
    "High",
    "Low",
    "Close",
    "Volume",
]

# ------------------------------------------------------------
# CALIBRATION & RATE LIMITS
# ------------------------------------------------------------
INDEX_STRIKE_COUNT = 25  # 25 strikes each side of ATM (50 total per expiry)
STOCK_STRIKE_COUNT = 10   # 10 strikes each side of ATM (20 total per stock)
MCX_STRIKE_COUNT = 10    # 10 strikes each side of ATM
STRIKE_COUNT = INDEX_STRIKE_COUNT

REQUEST_DELAY_SECONDS = 0.25
RATE_LIMIT_PER_MINUTE = 45   # FYERS Free Tier cap is 50 req/min
RATE_LIMIT_BURST_PER_SEC = 4 # FYERS Free Tier burst cap is 5 req/sec
RATE_LIMIT_429_SLEEP_SEC = 65

MAX_RETRIES = 4
INITIAL_RETRY_DELAY_SECONDS = 1.0

EXPECTED_INTRADAY_CANDLES = 385

# Current date in IST
TODAY_IST = datetime.now(IST).date().isoformat()
START_DATE = TODAY_IST
END_DATE = TODAY_IST
