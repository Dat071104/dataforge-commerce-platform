"""Calendar helpers for business-day seasonality and monthly output chunks."""

from __future__ import annotations

from calendar import monthrange
from datetime import date, timedelta
from math import floor
from typing import Any

TET_DATES = (date(2024, 2, 10), date(2025, 1, 29), date(2026, 2, 17))


def seasonality_multiplier(day: date) -> float:
    """Compound the documented holiday, payday, and weekend order multipliers."""
    result = 1.0
    for tet in TET_DATES:
        if tet - timedelta(days=14) <= day < tet:
            result *= 1.6
        if tet - timedelta(days=1) <= day <= tet + timedelta(days=5):
            result *= 0.4
    if (day.month, day.day) == (11, 11):
        result *= 3.0
    if (day.month, day.day) == (12, 12):
        result *= 2.5
    last_day = monthrange(day.year, day.month)[1]
    if day.day >= last_day - 2 or day.day <= 2:
        result *= 1.25
    if day.weekday() >= 5:
        result *= 1.1
    return result


def month_windows(start: date, end: date) -> list[tuple[date, date]]:
    """Return inclusive month windows clipped to the requested date range."""
    if end < start:
        raise ValueError("end must be on or after start")
    windows: list[tuple[date, date]] = []
    year, month = start.year, start.month
    while (year, month) <= (end.year, end.month):
        first = date(year, month, 1)
        last = date(year, month, monthrange(year, month)[1])
        windows.append((max(first, start), min(last, end)))
        if month == 12:
            year, month = year + 1, 1
        else:
            month += 1
    return windows


def allocate_monthly_counts(total: int, start: date, end: date) -> list[tuple[date, date, int]]:
    """Allocate an exact total across months in proportion to covered days."""
    windows = month_windows(start, end)
    days = [(right - left).days + 1 for left, right in windows]
    total_days = sum(days)
    exact = [total * count / total_days for count in days]
    counts = [floor(value) for value in exact]
    remainder = total - sum(counts)
    order = sorted(range(len(windows)), key=lambda index: (-(exact[index] - counts[index]), index))
    for index in order[:remainder]:
        counts[index] += 1
    return [(left, right, count) for (left, right), count in zip(windows, counts)]


def sample_dates(rng: Any, start: date, end: date, count: int) -> list[date]:
    """Sample dates with normalized seasonality weights from a table-month RNG."""
    import numpy as np

    day_count = (end - start).days + 1
    weights = np.asarray(
        [seasonality_multiplier(start + timedelta(days=offset)) for offset in range(day_count)],
        dtype=np.float64,
    )
    offsets = rng.choice(day_count, size=count, replace=True, p=weights / weights.sum())
    return [start + timedelta(days=int(offset)) for offset in offsets]


def month_key(day: date) -> str:
    return f"{day.year:04d}-{day.month:02d}"
