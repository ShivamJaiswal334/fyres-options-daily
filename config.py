from datetime import datetime
import os
from pathlib import Path
from zoneinfo import ZoneInfo


# India market timezone. Declared first because the default
# collection window is derived from the current IST date.
IST = ZoneInfo("Asia/Kolkata")


APP_ID = os.getenv("APP_ID")
APP_TYPE = "100"

# Indexes collected when --underlying is not supplied.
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

# ------------------------------------------------------------
# DEFAULT COLLECTION WINDOW
#
# Defaults to the current IST trading date so the collector can
# be scheduled daily without editing this file.
#
# Override on the command line for backfills:
#   python production_collector.py --date 2026-08-19
#   python production_collector.py --start-date 2026-08-03 \
#                                  --end-date 2026-08-19
# ------------------------------------------------------------

TODAY_IST = datetime.now(IST).date().isoformat()

START_DATE = "2026-08-26"
END_DATE = "2026-08-26"

# Strikes fetched either side of ATM, per expiry, per index.
# 20 gives ~82 contracts per expiry (41 strikes x CE/PE), which covers
# any realistic strategy width. Going much higher mostly adds strikes
# that never trade intraday.
STRIKE_COUNT = 20

REQUEST_DELAY_SECONDS = 0.25
MAX_RETRIES = 4
INITIAL_RETRY_DELAY_SECONDS = 1.0

TOKEN_FILE = Path("fyers_access_token.json")
DATA_DIR = Path("data")
LOG_DIR = Path("logs")

EXPECTED_INTRADAY_CANDLES = 385

COLUMNS = [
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
]
