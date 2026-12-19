"""Small, fail-closed NSE equity session calendar.

The exchange holiday list is versioned in code for the current operating year
and can be extended without a code change through NSE_HOLIDAYS=YYYY-MM-DD,... .
Unknown future years intentionally fall back to weekdays plus the explicit
override rather than pretending that every weekday is a trading session.
"""
from __future__ import annotations

import os
from datetime import date


# NSE Capital Market holidays notified for calendar year 2026.  Weekend
# holidays are not included because weekends are rejected independently.
NSE_HOLIDAYS_2026 = frozenset({
    date(2026, 1, 26), date(2026, 3, 3), date(2026, 3, 26),
    date(2026, 3, 31), date(2026, 4, 3), date(2026, 4, 14),
    date(2026, 5, 1), date(2026, 5, 28), date(2026, 6, 26),
    date(2026, 9, 14), date(2026, 10, 2), date(2026, 10, 20),
    date(2026, 11, 10), date(2026, 11, 24), date(2026, 12, 25),
})


def _configured_holidays() -> set[date]:
    values: set[date] = set()
    for raw in os.environ.get("NSE_HOLIDAYS", "").split(","):
        raw = raw.strip()
        if not raw:
            continue
        try:
            values.add(date.fromisoformat(raw))
        except ValueError:
            continue
    return values


def is_regular_session(day: date) -> bool:
    if day.weekday() >= 5:
        return False
    if day in _configured_holidays():
        return False
    if day.year == 2026 and day in NSE_HOLIDAYS_2026:
        return False
    return True


def previous_regular_session(day: date) -> date:
    candidate = day
    while not is_regular_session(candidate):
        candidate = date.fromordinal(candidate.toordinal() - 1)
    return candidate
