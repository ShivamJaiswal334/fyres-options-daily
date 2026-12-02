"""Vectorized Days-To-Expiry (DTE) Engine.

Calculates:
1. Calendar_DTE: Absolute calendar days remaining until contract expiry.
2. Trading_DTE: Exchange business days remaining until contract expiry,
   excluding exchange holidays and weekends.

Universal Invariant:
Trading_DTE == 0 is the single definitive test that today is Expiry Day.
"""

from __future__ import annotations

import logging
from datetime import date, datetime
from typing import Any

import numpy as np
import pandas as pd

from calendar_manager import DailyCalendarManager, get_nse_calendar

logger = logging.getLogger(__name__)


def _to_date(val: Any) -> date:
    if isinstance(val, date):
        return val
    if isinstance(val, pd.Timestamp):
        return val.date()
    return datetime.strptime(str(val)[:10], "%Y-%m-%d").date()


def calculate_dte_single(
    trading_date: date | str,
    expiry_date: date | str,
    holiday_list: list[str] | None = None,
    weekmask: str = "1111100",
) -> tuple[int, int]:
    """Calculate (Trading_DTE, Calendar_DTE) for a single date pair.
    
    Both values are bounded >= 0.
    """
    d_start = _to_date(trading_date)
    d_end = _to_date(expiry_date)

    cal_dte = max(0, (d_end - d_start).days)

    if d_start >= d_end:
        return 0, cal_dte

    hols = holiday_list if holiday_list is not None else []
    try:
        tr_dte = int(np.busday_count(
            d_start.strftime("%Y-%m-%d"),
            d_end.strftime("%Y-%m-%d"),
            weekmask=weekmask,
            holidays=hols,
        ))
        tr_dte = max(0, tr_dte)
    except Exception as e:
        logger.warning("Error calculating busday_count for %s to %s: %s", d_start, d_end, e)
        tr_dte = cal_dte

    return tr_dte, cal_dte


def add_dte_columns(
    df: pd.DataFrame,
    calendar_mgr: DailyCalendarManager | None = None,
    date_col: str = "Date",
    expiry_col: str = "Expiry",
    weekmask: str = "1111100",
) -> pd.DataFrame:
    """Vectorized enrichment adding 'Trading_DTE' and 'Calendar_DTE' to DataFrame.

    Uses high-speed caching over unique (Date, Expiry) pairs.
    """
    if df.empty:
        df["Trading_DTE"] = pd.Series(dtype="int64")
        df["Calendar_DTE"] = pd.Series(dtype="int64")
        return df

    if calendar_mgr is None:
        calendar_mgr = get_nse_calendar()

    holiday_list = calendar_mgr.get_holidays_list()

    # Find unique (Date, Expiry) pairs
    unique_pairs = df[[date_col, expiry_col]].drop_duplicates()

    dte_lookup: dict[tuple[Any, Any], tuple[int, int]] = {}
    for _, row in unique_pairs.iterrows():
        d_val = row[date_col]
        e_val = row[expiry_col]
        d_date = _to_date(d_val)
        e_date = _to_date(e_val)

        tr_dte, cal_dte = calculate_dte_single(
            d_date, e_date, holiday_list=holiday_list, weekmask=weekmask
        )
        dte_lookup[(d_val, e_val)] = (tr_dte, cal_dte)

    # Fast mapping
    pair_series = list(zip(df[date_col], df[expiry_col]))
    results = [dte_lookup.get(pair, (0, 0)) for pair in pair_series]

    df["Trading_DTE"] = [r[0] for r in results]
    df["Calendar_DTE"] = [r[1] for r in results]

    df["Trading_DTE"] = df["Trading_DTE"].astype("int64")
    df["Calendar_DTE"] = df["Calendar_DTE"].astype("int64")

    return df
