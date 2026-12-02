"""Self-healing Exchange Calendar Manager for NSE and MCX.

Handles holiday lookup, trading day detection, special Saturday sessions,
and two-way self-healing:
1. Auto-removes a holiday if FYERS returns trades for that date (e.g. Diwali Muhurat trading).
2. Auto-registers an unscheduled closure if 0 trades are recorded across all assets on a weekday.
"""

from __future__ import annotations

import json
import logging
from datetime import date, datetime
from pathlib import Path
from typing import Any

import config

logger = logging.getLogger(__name__)


def _to_date(val: date | str) -> date:
    if isinstance(val, date):
        return val
    return datetime.strptime(str(val)[:10], "%Y-%m-%d").date()


class DailyCalendarManager:
    """Manages exchange holidays and trading schedules with persistent self-healing."""

    def __init__(self, calendar_path: Path | str):
        self.calendar_path = Path(calendar_path)
        self.description = ""
        self.holidays: dict[date, str] = {}
        self.special_saturdays: set[date] = set()
        self.load()

    def load(self) -> None:
        """Load holiday definitions from JSON."""
        if not self.calendar_path.exists():
            logger.warning("Calendar file not found: %s. Initializing empty.", self.calendar_path)
            self.holidays = {}
            self.special_saturdays = set()
            return

        with self.calendar_path.open("r", encoding="utf-8") as handle:
            data = json.load(handle)

        self.description = data.get("description", "")
        raw_holidays = data.get("holidays", {})
        self.holidays = {
            _to_date(d_str): reason for d_str, reason in raw_holidays.items()
        }

        raw_saturdays = data.get("special_saturdays", [])
        self.special_saturdays = {_to_date(s_str) for s_str in raw_saturdays}

    def save(self) -> None:
        """Atomically persist updated calendar state to JSON."""
        self.calendar_path.parent.mkdir(parents=True, exist_ok=True)
        temp_path = self.calendar_path.with_suffix(".tmp")

        payload = {
            "description": self.description,
            "holidays": {
                d.strftime("%Y-%m-%d"): reason
                for d, reason in sorted(self.holidays.items())
            },
            "special_saturdays": sorted(
                d.strftime("%Y-%m-%d") for d in self.special_saturdays
            ),
        }

        with temp_path.open("w", encoding="utf-8") as handle:
            json.dump(payload, handle, indent=2)

        temp_path.replace(self.calendar_path)
        logger.info("Calendar persisted to %s", self.calendar_path)

    def is_holiday(self, target_date: date | str) -> bool:
        """True if date is listed as an exchange holiday."""
        d = _to_date(target_date)
        return d in self.holidays

    def get_holiday_reason(self, target_date: date | str) -> str | None:
        """Return the reason/description of the holiday, or None."""
        d = _to_date(target_date)
        return self.holidays.get(d)

    def is_special_saturday(self, target_date: date | str) -> bool:
        """True if Saturday has an active special trading session."""
        d = _to_date(target_date)
        return d in self.special_saturdays

    def is_trading_day(self, target_date: date | str) -> bool:
        """Check if date is a valid trading day (considering weekends & holidays)."""
        d = _to_date(target_date)
        weekday = d.weekday()

        if weekday == 5:  # Saturday
            return self.is_special_saturday(d)
        if weekday == 6:  # Sunday
            return False

        # Monday through Friday
        return not self.is_holiday(d)

    def get_holidays_list(self) -> list[str]:
        """Return list of holiday strings 'YYYY-MM-DD' for NumPy busday_count."""
        return [d.strftime("%Y-%m-%d") for d in sorted(self.holidays.keys())]

    def validate_today(self, trade_count: int, trading_date: date | str) -> bool:
        """Two-way self-healing:
        - If trade_count > 0 on a scheduled holiday -> remove it from holidays.
        - If trade_count == 0 on a normal weekday -> register as unscheduled closure.
        Returns True if calendar was modified and saved.
        """
        d = _to_date(trading_date)
        d_str = d.strftime("%Y-%m-%d")
        modified = False

        if trade_count > 0:
            if d in self.holidays:
                reason = self.holidays.pop(d)
                logger.warning(
                    "Self-Healing Calendar: %s had %d trades but was listed as holiday (%s). "
                    "Auto-removed from %s.",
                    d_str, trade_count, reason, self.calendar_path.name
                )
                modified = True
        elif trade_count == 0:
            # Check if this was expected to be a trading day
            if d.weekday() < 5 and d not in self.holidays:
                self.holidays[d] = "Unscheduled Market Closure (Auto-Detected)"
                logger.warning(
                    "Self-Healing Calendar: %s had 0 trades across all symbols on a weekday. "
                    "Auto-registered as unscheduled closure in %s.",
                    d_str, self.calendar_path.name
                )
                modified = True

        if modified:
            self.save()

        return modified


# Singleton instances
_nse_calendar: DailyCalendarManager | None = None
_mcx_calendar: DailyCalendarManager | None = None


def get_nse_calendar() -> DailyCalendarManager:
    global _nse_calendar
    if _nse_calendar is None:
        _nse_calendar = DailyCalendarManager(config.HOLIDAYS_NSE_FILE)
    return _nse_calendar


def get_mcx_calendar() -> DailyCalendarManager:
    global _mcx_calendar
    if _mcx_calendar is None:
        _mcx_calendar = DailyCalendarManager(config.HOLIDAYS_MCX_FILE)
    return _mcx_calendar
