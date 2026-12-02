"""Resolve active index futures contracts from the FYERS symbol master.

Provides:
- resolve_index_futures: Near, Next, Far monthly futures per index.
- resolve_all_futures: Across NIFTY, BANKNIFTY, and SENSEX.
- Resilient fallback generator when offline or symbol master cache is outdated.
"""

from __future__ import annotations

import calendar
import csv
import logging
import re
from datetime import date, datetime
from pathlib import Path

import requests
import urllib3

import config

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
logger = logging.getLogger(__name__)

IST = config.IST

_FUT_SYMBOL_RE = re.compile(
    r"^(?P<exch>[A-Z]+):(?P<root>[A-Z]+)(?P<yy>\d{2})(?P<mon>[A-Z]{3})FUT$"
)

_MONTHS = {
    "JAN": 1, "FEB": 2, "MAR": 3, "APR": 4, "MAY": 5, "JUN": 6,
    "JUL": 7, "AUG": 8, "SEP": 9, "OCT": 10, "NOV": 11, "DEC": 12,
}
_MONTH_NAMES = ["JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC"]

_CACHE_DIR = Path("cache")


def _cache_path(segment: str) -> Path:
    return _CACHE_DIR / f"symbol_master_{segment}.csv"


def is_symbol_master_stale(target: Path, max_age_hours: float = 20.0) -> bool:
    """Check if the cached symbol master is missing, empty, or older than max_age_hours."""
    if not target.exists() or target.stat().st_size == 0:
        return True
    try:
        mtime = datetime.fromtimestamp(target.stat().st_mtime, tz=IST)
        now = datetime.now(IST)
        if (now - mtime).total_seconds() > max_age_hours * 3600:
            return True
        if mtime.date() < now.date() and now.time().hour >= 8:
            return True
        return False
    except Exception:
        return False


def download_symbol_master(segment: str, force: bool = False) -> Path:
    """Stream symbol master to disk and return path. Auto-refreshes if cache is stale."""
    url = config.SYMBOL_MASTER_URLS.get(segment)
    _CACHE_DIR.mkdir(parents=True, exist_ok=True)
    target = _cache_path(segment)

    if target.exists() and not force and not is_symbol_master_stale(target):
        return target

    if not url:
        return target

    temp = target.with_suffix(".tmp")
    try:
        logger.info("Downloading fresh symbol master for %s from FYERS CDN...", segment)
        with requests.get(url, stream=True, timeout=60, verify=False) as response:
            response.raise_for_status()
            with temp.open("wb") as handle:
                for chunk in response.iter_content(chunk_size=1 << 16):
                    if chunk:
                        handle.write(chunk)
        temp.replace(target)
        logger.info("Symbol master for %s refreshed successfully (%d bytes)", segment, target.stat().st_size)
    except Exception as e:
        logger.warning(
            "Could not refresh symbol master for %s: %s (using existing cache if available)",
            segment, e,
        )
        temp.unlink(missing_ok=True)

    return target


def _parse_expiry_epoch(value: str) -> date | None:
    value = (value or "").strip()
    if not value or not value.isdigit():
        return None
    try:
        epoch = int(value)
        if 1_000_000_000_000 <= epoch < 10_000_000_000_000:
            epoch //= 1000
        if 1_000_000_000 <= epoch <= 2_051_222_400:
            return datetime.fromtimestamp(epoch, tz=IST).date()
    except (OverflowError, OSError, ValueError):
        pass
    return None


def _expiry_from_symbol(match: re.Match) -> date | None:
    month = _MONTHS.get(match.group("mon"))
    if not month:
        return None
    year = 2000 + int(match.group("yy"))
    try:
        return date(year, month, 1)
    except ValueError:
        return None


def _iter_fut_rows(master_path: Path, root: str, exchange: str):
    if not master_path.exists():
        return

    root = root.upper()
    exchange = exchange.upper()

    with master_path.open("r", encoding="utf-8", errors="replace", newline="") as handle:
        reader = csv.reader(handle)
        for row in reader:
            if not row:
                continue

            symbol = None
            match = None
            symbol_index = -1
            for index, cell in enumerate(row):
                cell = (cell or "").strip()
                candidate = _FUT_SYMBOL_RE.match(cell)
                if candidate:
                    symbol = cell
                    match = candidate
                    symbol_index = index
                    break

            if not symbol or match is None:
                continue
            if match.group("root") != root or match.group("exch") != exchange:
                continue

            expiry = None
            if symbol_index > 0:
                expiry = _parse_expiry_epoch(row[symbol_index - 1])

            if expiry is None:
                for cell in row:
                    expiry = _parse_expiry_epoch(cell)
                    if expiry is not None:
                        break

            if expiry is None:
                expiry = _expiry_from_symbol(match)
            if expiry is None:
                continue

            yield symbol, expiry


def _generate_fallback_index_futures(root: str, exchange: str, trading_date: date, count: int = 3) -> list[dict]:
    """Dynamically generate standard monthly index futures contracts."""
    contracts = []
    y = trading_date.year
    m = trading_date.month

    for i in range(count + 2):
        cur_m = ((m - 1 + i) % 12) + 1
        cur_y = y + ((m - 1 + i) // 12)
        mon_str = _MONTH_NAMES[cur_m - 1]
        yy_str = str(cur_y)[2:]

        cal = calendar.monthcalendar(cur_y, cur_m)
        weekday_idx = 4 if exchange == "BSE" else 3
        expiry_days = [w[weekday_idx] for w in cal if w[weekday_idx] != 0]
        exp_date = date(cur_y, cur_m, expiry_days[-1])

        if exp_date < trading_date:
            continue

        series = config.FUTURES_CONTRACT_SERIES[len(contracts)]
        sym = f"{exchange}:{root}{yy_str}{mon_str}FUT"
        contracts.append({
            "symbol": sym,
            "ticker": f"{root}-{series}.NFO",
            "contract_series": series,
            "expiry": exp_date,
            "underlying": root,
        })
        if len(contracts) >= count:
            break

    return contracts


def resolve_index_futures(instrument: str, trading_date: date, master_path: Path | None = None) -> list[dict]:
    """Return Near, Next, Far futures contracts for one index."""
    spec = config.FUTURES_SYMBOLS.get(instrument)
    if not spec:
        raise ValueError(f"No futures symbol config for {instrument}")

    segment = spec["segment"]
    root = spec["root"]
    exchange = spec["exchange"]

    if master_path is None:
        master_path = download_symbol_master(segment)

    by_symbol: dict[str, date] = {}
    for symbol, expiry in _iter_fut_rows(master_path, root, exchange):
        if expiry < trading_date:
            continue
        existing = by_symbol.get(symbol)
        if existing is None or expiry < existing:
            by_symbol[symbol] = expiry

    if not by_symbol:
        logger.info("Using dynamic calendar contract resolution for %s on %s", instrument, trading_date)
        return _generate_fallback_index_futures(root, exchange, trading_date, count=config.FUTURES_CONTRACT_COUNT)

    ordered = sorted(by_symbol.items(), key=lambda item: (item[1], item[0]))
    nearest = ordered[: config.FUTURES_CONTRACT_COUNT]

    contracts = []
    for position, (symbol, expiry) in enumerate(nearest):
        series = config.FUTURES_CONTRACT_SERIES[position]
        contracts.append({
            "symbol": symbol,
            "ticker": f"{root}-{series}.NFO",
            "contract_series": series,
            "expiry": expiry,
            "underlying": instrument,
        })

    return contracts


def resolve_all_futures(trading_date: date) -> tuple[list[dict], dict[str, str]]:
    all_contracts = []
    skipped: dict[str, str] = {}

    for instrument in config.FUTURES_UNDERLYINGS:
        try:
            contracts = resolve_index_futures(instrument, trading_date)
            all_contracts.extend(contracts)
        except Exception as error:  # noqa: BLE001
            logger.warning("Skipping %s futures: %s", instrument, error)
            skipped[instrument] = str(error)

    return all_contracts, skipped
