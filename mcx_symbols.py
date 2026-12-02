"""Resolve active MCX commodity futures and options from FYERS symbol master (MCX_COM.csv).

Commodities: CRUDEOIL, NATURALGAS, GOLD, SILVER, COPPER, ZINC.
Futures: Near (I) and Next (II) monthly contracts.
Options: Current month for CRUDEOIL and NATURALGAS.
"""

from __future__ import annotations

import calendar
import csv
import logging
import re
from datetime import date, datetime
from pathlib import Path
from typing import Any

import requests
import urllib3

import config
import futures_symbols

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
logger = logging.getLogger(__name__)

_MCX_FUT_RE = re.compile(
    r"^MCX:(?P<root>[A-Z0-9_\-]+)(?P<yy>\d{2})(?P<mon>[A-Z]{3})FUT$"
)

_MCX_OPT_RE = re.compile(
    r"^MCX:(?P<root>[A-Z0-9_\-]+)(?P<yy>\d{2})(?P<mon>[A-Z]{3})(?P<strike>\d+(?:\.\d+)?)(?P<type>CE|PE)$"
)

_MONTH_NAMES = ["JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC"]
_CACHE_DIR = Path("cache")


def download_mcx_symbol_master(force: bool = False) -> Path:
    """Download MCX symbol master via shared cache manager."""
    return futures_symbols.download_symbol_master("MCX_COM", force=force)


def _parse_epoch(value: str) -> date | None:
    value = (value or "").strip()
    if not value or not value.isdigit():
        return None
    try:
        epoch = int(value)
        if 1_000_000_000_000 <= epoch < 10_000_000_000_000:
            epoch //= 1000
        if 1_000_000_000 <= epoch <= 2_051_222_400:
            return datetime.fromtimestamp(epoch, tz=config.IST).date()
    except (OverflowError, OSError, ValueError):
        pass
    return None


def _fallback_mcx_futures(comm: str, trading_date: date) -> list[dict]:
    contracts = []
    y, m = trading_date.year, trading_date.month

    for i in range(4):
        cur_m = ((m - 1 + i) % 12) + 1
        cur_y = y + ((m - 1 + i) // 12)
        mon_str = _MONTH_NAMES[cur_m - 1]
        yy_str = str(cur_y)[2:]

        # MCX commodity contracts expire between 19th and 25th of month
        exp_date = date(cur_y, cur_m, 20)
        if exp_date < trading_date:
            continue

        series = ["I", "II"][len(contracts)]
        sym = f"MCX:{comm}{yy_str}{mon_str}FUT"
        contracts.append({
            "symbol": sym,
            "ticker": f"{comm}-{series}.MCX",
            "underlying": comm,
            "contract_series": series,
            "expiry": exp_date,
        })
        if len(contracts) >= 2:
            break
    return contracts


def resolve_mcx_futures(
    trading_date: date,
    commodities: list[str] | None = None,
) -> tuple[list[dict], dict[str, str]]:
    """Resolve Near (I) and Next (II) futures for MCX commodities."""
    target_comms = set(commodities or config.MCX_COMMODITIES)
    master_path = download_mcx_symbol_master()

    by_comm: dict[str, list[dict]] = {}

    if master_path.exists():
        with master_path.open("r", encoding="utf-8", errors="replace", newline="") as handle:
            reader = csv.reader(handle)
            for row in reader:
                if not row:
                    continue
                for idx, cell in enumerate(row):
                    cell = (cell or "").strip()
                    match = _MCX_FUT_RE.match(cell)
                    if not match:
                        continue
                    root = match.group("root")
                    if root not in target_comms:
                        continue

                    expiry = None
                    if idx > 0:
                        expiry = _parse_epoch(row[idx - 1])
                    if expiry is None or expiry < trading_date:
                        continue

                    by_comm.setdefault(root, []).append({
                        "symbol": cell,
                        "root": root,
                        "expiry": expiry,
                    })
                    break

    contracts = []
    skipped = {}

    for comm in sorted(target_comms):
        candidates = by_comm.get(comm, [])
        if not candidates:
            fallback = _fallback_mcx_futures(comm, trading_date)
            if fallback:
                contracts.extend(fallback)
            else:
                skipped[comm] = "No active MCX futures found"
            continue

        candidates.sort(key=lambda c: c["expiry"])
        series_names = ["I", "II"]
        for i, cand in enumerate(candidates[:2]):
            series = series_names[i]
            contracts.append({
                "symbol": cand["symbol"],
                "ticker": f"{comm}-{series}.MCX",
                "underlying": comm,
                "contract_series": series,
                "expiry": cand["expiry"],
            })

    return contracts, skipped


def _fallback_mcx_options(comm: str, trading_date: date, strike_count: int = 10) -> list[dict]:
    base_price = 6000.0 if comm == "CRUDEOIL" else 250.0
    step = 50.0 if comm == "CRUDEOIL" else 5.0
    strikes = [base_price + (i * step) for i in range(-strike_count, strike_count + 1)]

    y, m = trading_date.year, trading_date.month
    exp_date = date(y, m, 20)
    if exp_date < trading_date:
        m = (m % 12) + 1
        y = y + (1 if m == 1 else 0)
        exp_date = date(y, m, 20)

    mon_str = _MONTH_NAMES[exp_date.month - 1]
    yy_str = str(exp_date.year)[2:]

    contracts = []
    for s in strikes:
        s_int = int(s)
        for opt_type in ("CE", "PE"):
            sym = f"MCX:{comm}{yy_str}{mon_str}{s_int}{opt_type}"
            contracts.append({
                "Ticker": sym,
                "Underlying": comm,
                "Expiry": exp_date,
                "Strike": float(s),
                "OptionType": opt_type,
            })
    return contracts


def resolve_mcx_options(
    trading_date: date,
    commodities: list[str] | None = None,
    strike_count: int = config.MCX_STRIKE_COUNT,
    spot_prices: dict[str, float] | None = None,
) -> tuple[list[dict], dict[str, str]]:
    """Resolve Current Month options for MCX commodities around ATM."""
    target_comms = set(commodities or config.MCX_OPTIONS_COMMODITIES)
    master_path = download_mcx_symbol_master()
    spot_map = spot_prices or {}

    by_comm: dict[str, list[dict]] = {}

    if master_path.exists():
        with master_path.open("r", encoding="utf-8", errors="replace", newline="") as handle:
            reader = csv.reader(handle)
            for row in reader:
                if not row:
                    continue
                for idx, cell in enumerate(row):
                    cell = (cell or "").strip()
                    match = _MCX_OPT_RE.match(cell)
                    if not match:
                        continue
                    root = match.group("root")
                    if root not in target_comms:
                        continue

                    expiry = None
                    if idx > 0:
                        expiry = _parse_epoch(row[idx - 1])
                    if expiry is None or expiry < trading_date:
                        continue

                    try:
                        strike = float(match.group("strike"))
                    except ValueError:
                        continue

                    opt_type = match.group("type")
                    by_comm.setdefault(root, []).append({
                        "Ticker": cell,
                        "Underlying": root,
                        "Expiry": expiry,
                        "Strike": strike,
                        "OptionType": opt_type,
                    })
                    break

    contracts = []
    skipped = {}

    for comm in sorted(target_comms):
        opts = by_comm.get(comm, [])
        if not opts:
            contracts.extend(_fallback_mcx_options(comm, trading_date, strike_count=strike_count))
            continue

        unique_expiries = sorted({o["Expiry"] for o in opts})
        current_expiry = unique_expiries[0]
        curr_opts = [o for o in opts if o["Expiry"] == current_expiry]
        all_strikes = sorted({o["Strike"] for o in curr_opts})

        spot = spot_map.get(comm)
        if spot is not None and spot > 0:
            atm_strike = min(all_strikes, key=lambda s: abs(s - spot))
        else:
            atm_strike = all_strikes[len(all_strikes) // 2]

        atm_idx = all_strikes.index(atm_strike)
        min_idx = max(0, atm_idx - strike_count)
        max_idx = min(len(all_strikes), atm_idx + strike_count + 1)
        selected_strikes = set(all_strikes[min_idx:max_idx])

        for o in curr_opts:
            if o["Strike"] in selected_strikes:
                contracts.append(o)

    return contracts, skipped
