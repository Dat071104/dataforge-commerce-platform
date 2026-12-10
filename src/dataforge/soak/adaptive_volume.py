"""Pure advisory baseline calculation for the M8 post-D7 volume check."""

from __future__ import annotations

import json
import math
from collections.abc import Mapping, Sequence
from datetime import date, datetime, timedelta, timezone
from statistics import median
from typing import Any

METRIC_KEYS = {"commerce": "commerce_orders", "weather": "weather_rows"}


def _parse_date(value: Any) -> date | None:
    if not isinstance(value, (str, date, datetime)):
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    cleaned = value.strip()
    try:
        if len(cleaned) == 10:
            return date.fromisoformat(cleaned)
        if len(cleaned) > 10 and cleaned[10] in {"T", " "}:
            return datetime.fromisoformat(cleaned.replace("Z", "+00:00")).date()
    except ValueError:
        return None
    return None


def _parse_timestamp(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, str) and value.strip():
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            return None
    else:
        return None
    if parsed.tzinfo is None:
        return None
    return parsed.astimezone(timezone.utc)


def _parse_controls(value: Any) -> Mapping[str, Any] | None:
    if isinstance(value, Mapping):
        return value
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
        except json.JSONDecodeError:
            return None
        return parsed if isinstance(parsed, Mapping) else None
    return None


def select_daily_observations(
    rows: Sequence[Mapping[str, Any]],
    *,
    domain: str,
    tested_date: date,
    as_of_utc: datetime,
    window_days: int = 28,
) -> dict[date, int]:
    """Select one valid scheduled observation per prior elapsed date and domain.

    Duplicates are resolved by highest attempt, then latest valid ended_at, then
    lexicographically greatest run_id. Recovery, drill, diagnostic, failed,
    malformed, future, and tested-day rows are excluded before selection.
    """
    if domain not in METRIC_KEYS:
        raise ValueError(f"unsupported adaptive-volume domain: {domain!r}")
    if as_of_utc.tzinfo is None or as_of_utc.utcoffset() is None:
        raise ValueError("as_of_utc must be timezone aware")
    if isinstance(window_days, bool) or window_days < 1 or window_days > 90:
        raise ValueError("window_days must be between 1 and 90")
    metric_key = METRIC_KEYS[domain]
    first_day = tested_date - timedelta(days=window_days)
    chosen: dict[date, tuple[tuple[int, datetime, str], int]] = {}
    for row in rows:
        if row.get("run_classification") != "SCHEDULED":
            continue
        if row.get("slo_qualifying") is not True or row.get("is_late_recovery") is not False:
            continue
        if str(row.get("status", "")).upper() != "SUCCESS":
            continue
        logical_date = _parse_date(row.get("logical_date"))
        ended_at = _parse_timestamp(row.get("ended_at"))
        if logical_date is None or ended_at is None or ended_at > as_of_utc or not first_day <= logical_date < tested_date:
            continue
        attempt_value = row.get("attempt")
        if isinstance(attempt_value, bool) or not isinstance(attempt_value, (int, str)):
            continue
        try:
            attempt = int(attempt_value)
        except (TypeError, ValueError):
            continue
        if attempt < 1:
            continue
        controls = _parse_controls(row.get("actual_controls_json"))
        if controls is None:
            continue
        raw_value = controls.get(metric_key)
        if isinstance(raw_value, bool) or not isinstance(raw_value, (int, float, str)):
            continue
        try:
            value = int(raw_value)
        except (TypeError, ValueError, OverflowError):
            continue
        if isinstance(raw_value, float) and not raw_value.is_integer():
            continue
        if value < 0 or (isinstance(raw_value, float) and not math.isfinite(raw_value)):
            continue
        run_id = row.get("run_id")
        if not isinstance(run_id, str) or not run_id.strip():
            continue
        rank = (attempt, ended_at, run_id)
        previous = chosen.get(logical_date)
        if previous is None or rank > previous[0]:
            chosen[logical_date] = (rank, value)
    return {logical_date: ranked_value[1] for logical_date, ranked_value in chosen.items()}


def evaluate_adaptive_volume(
    rows: Sequence[Mapping[str, Any]],
    *,
    domain: str,
    tested_date: date,
    observed_value: int,
    as_of_utc: datetime,
    window_days: int = 28,
    min_observations: int = 7,
    k: float = 3.5,
    scale_floor: float = 1.0,
) -> dict[str, Any]:
    """Return a deterministic, warning-only median ± k·MAD decision."""
    if isinstance(min_observations, bool) or min_observations < 1:
        raise ValueError("min_observations must be positive")
    if not math.isfinite(k) or k <= 0:
        raise ValueError("k must be a finite positive number")
    if not math.isfinite(scale_floor) or scale_floor <= 0:
        raise ValueError("scale_floor must be a finite positive number")
    if isinstance(observed_value, bool) or observed_value < 0:
        raise ValueError("observed_value must be a non-negative integer")

    selected = select_daily_observations(
        rows, domain=domain, tested_date=tested_date, as_of_utc=as_of_utc, window_days=window_days
    )
    expected_days = [tested_date - timedelta(days=offset) for offset in range(window_days, 0, -1)]
    missing_days = [day.isoformat() for day in expected_days if day not in selected]
    values = [selected[day] for day in expected_days if day in selected]
    result: dict[str, Any] = {
        "label": "ADVISORY",
        "domain": domain,
        "metric": METRIC_KEYS.get(domain),
        "tested_date": tested_date.isoformat(),
        "window_days": window_days,
        "minimum_observations": min_observations,
        "observation_count": len(values),
        "selected_dates": [day.isoformat() for day in expected_days if day in selected],
        "missing_dates": missing_days,
        "observed_value": int(observed_value),
        "k": float(k),
        "scale_floor": float(scale_floor),
    }
    if len(values) < min_observations:
        return {**result, "status": "INSUFFICIENT_BASELINE", "median": None, "mad": None, "lower": None, "upper": None}

    center = float(median(values))
    mad = float(median([abs(value - center) for value in values]))
    scale = max(mad, float(scale_floor))
    radius = float(k) * scale
    lower = max(0.0, center - radius)
    upper = center + radius
    status = "OUTSIDE_RANGE" if observed_value < lower or observed_value > upper else "WITHIN_RANGE"
    return {
        **result,
        "status": status,
        "median": center,
        "mad": mad,
        "scale": scale,
        "lower": lower,
        "upper": upper,
    }
