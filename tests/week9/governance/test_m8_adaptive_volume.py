"""Offline tests for the post-D7 advisory adaptive volume check."""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone

import pytest

from dataforge.soak.adaptive_volume import evaluate_adaptive_volume, select_daily_observations
from scripts.m8_adaptive_volume_check import require_live_adaptive_window
from scripts.m8_restore_drill import RestoreDrillError


def _row(
    logical_date: date,
    value: int,
    *,
    run_id: str | None = None,
    attempt: int = 1,
    status: str = "SUCCESS",
    classification: str = "SCHEDULED",
    qualifying: bool = True,
    recovery: bool = False,
) -> dict[str, object]:
    return {
        "logical_date": logical_date.isoformat(),
        "ended_at": f"{logical_date.isoformat()}T10:00:00Z",
        "run_id": run_id or f"run-{logical_date:%Y%m%d}-{attempt}",
        "attempt": attempt,
        "status": status,
        "run_classification": classification,
        "slo_qualifying": qualifying,
        "is_late_recovery": recovery,
        "actual_controls_json": {"commerce_orders": value, "weather_rows": value},
    }


def _baseline(
    tested_date: date,
    values: list[int],
    *,
    domain: str = "commerce",
) -> list[dict[str, object]]:
    first_day = tested_date - timedelta(days=len(values))
    metric_key = "commerce_orders" if domain == "commerce" else "weather_rows"
    rows = []
    for offset, value in enumerate(values):
        row = _row(first_day + timedelta(days=offset), value)
        row["actual_controls_json"] = {metric_key: value}
        rows.append(row)
    return rows


def test_spike_is_outside_robust_advisory_range() -> None:
    tested = date(2026, 12, 17)
    result = evaluate_adaptive_volume(
        _baseline(tested, [10] * 7),
        domain="commerce",
        tested_date=tested, as_of_utc=datetime(2026, 12, 17, 23, tzinfo=timezone.utc),
        observed_value=30,
        min_observations=7,
    )
    assert result["status"] == "OUTSIDE_RANGE"
    assert result["label"] == "ADVISORY"
    assert result["median"] == 10.0
    assert result["mad"] == 0.0
    assert result["upper"] == 13.5


def test_constant_series_uses_scale_floor_without_false_spike() -> None:
    tested = date(2026, 12, 17)
    result = evaluate_adaptive_volume(
        _baseline(tested, [24] * 9, domain="weather"),
        domain="weather",
        tested_date=tested, as_of_utc=datetime(2026, 12, 17, 23, tzinfo=timezone.utc),
        observed_value=25,
        min_observations=7,
    )
    assert result["status"] == "WITHIN_RANGE"
    assert result["scale"] == 1.0
    assert result["lower"] == 20.5
    assert result["upper"] == 27.5


def test_duplicate_attempts_choose_latest_successful_row_and_exclude_recovery() -> None:
    tested = date(2026, 12, 17)
    rows = _baseline(tested, [10] * 7)
    duplicate_day = tested - timedelta(days=1)
    rows.extend(
        [
            _row(duplicate_day, 12, attempt=2),
            _row(duplicate_day, 99, attempt=3, classification="DRILL"),
            _row(tested - timedelta(days=2), 99, attempt=4, recovery=True),
            _row(tested - timedelta(days=3), 99, attempt=5, status="FAILED"),
        ]
    )
    selected = select_daily_observations(rows, domain="commerce", tested_date=tested, as_of_utc=datetime(2026, 12, 17, 23, tzinfo=timezone.utc))
    assert len(selected) == 7
    assert selected[duplicate_day] == 12
    assert selected[tested - timedelta(days=2)] == 10
    assert selected[tested - timedelta(days=3)] == 10


def test_missing_days_are_not_imputed_and_minimum_is_enforced() -> None:
    tested = date(2026, 12, 17)
    rows = _baseline(tested, [10] * 6)
    result = evaluate_adaptive_volume(
        rows,
        domain="commerce",
        tested_date=tested, as_of_utc=datetime(2026, 12, 17, 23, tzinfo=timezone.utc),
        observed_value=11,
        window_days=10,
        min_observations=7,
    )
    assert result["status"] == "INSUFFICIENT_BASELINE"
    assert result["observation_count"] == 6
    assert len(result["missing_dates"]) == 4
    assert result["median"] is None


def test_bigquery_datetime_values_are_accepted_and_invalid_rows_excluded() -> None:
    tested = date(2026, 12, 17)
    rows = _baseline(tested, [10] * 7)
    for row in rows:
        row["logical_date"] = date.fromisoformat(str(row["logical_date"]))
        row["ended_at"] = datetime(2026, 12, 16, 10, tzinfo=timezone.utc)
    invalid = _row(tested - timedelta(days=1), 99, attempt=2)
    invalid["ended_at"] = datetime(2026, 12, 16, 10)
    rows.append(invalid)
    invalid_id = _row(tested - timedelta(days=2), 99, attempt=2)
    invalid_id["run_id"] = None
    rows.append(invalid_id)
    result = evaluate_adaptive_volume(rows, domain="commerce", tested_date=tested, as_of_utc=datetime(2026, 12, 17, 23, tzinfo=timezone.utc), observed_value=10)
    assert result["status"] == "WITHIN_RANGE"
    assert result["observation_count"] == 7
    assert result["median"] == 10.0


@pytest.mark.parametrize(
    "kwargs",
    [
        {"min_observations": 0},
        {"k": 0},
        {"scale_floor": 0},
        {"window_days": 0},
    ],
)
def test_invalid_baseline_settings_are_rejected(kwargs: dict[str, object]) -> None:
    with pytest.raises(ValueError):
        evaluate_adaptive_volume(
            [], domain="commerce", tested_date=date(2026, 12, 17), as_of_utc=datetime(2026, 12, 17, 23, tzinfo=timezone.utc), observed_value=1, **kwargs
        )


def test_live_adaptive_gate_waits_for_d7_and_respects_p3() -> None:
    with pytest.raises(RestoreDrillError, match="D7"):
        require_live_adaptive_window(datetime(2026, 12, 16, 16, 59, tzinfo=timezone.utc))
    with pytest.raises(RestoreDrillError, match="08:55-10:15"):
        require_live_adaptive_window(datetime(2026, 12, 17, 2, 0, tzinfo=timezone.utc))
    assert require_live_adaptive_window(datetime(2026, 12, 17, 3, 16, tzinfo=timezone.utc)) == date(
        2026, 12, 17
    )


def test_future_completions_are_excluded_before_duplicate_selection() -> None:
    tested = date(2026, 12, 17)
    cutoff = datetime(2026, 12, 17, 4, tzinfo=timezone.utc)
    rows = _baseline(tested, [10] * 7)
    future = _row(tested - timedelta(days=1), 99, attempt=2)
    future["ended_at"] = "2027-01-01T00:00:00Z"
    malformed = _row(tested - timedelta(days=2), 99, attempt=2)
    malformed["ended_at"] = "invalid"
    result = evaluate_adaptive_volume(rows + [future, malformed], domain="commerce", tested_date=tested,
                                      observed_value=10, as_of_utc=cutoff)
    assert result["status"] == "WITHIN_RANGE" and result["observation_count"] == 7
    rows[0]["ended_at"] = "2027-01-01T00:00:00Z"
    assert evaluate_adaptive_volume(rows, domain="commerce", tested_date=tested, observed_value=10,
                                    as_of_utc=cutoff)["status"] == "INSUFFICIENT_BASELINE"
    with pytest.raises(ValueError, match="timezone aware"):
        select_daily_observations(rows, domain="commerce", tested_date=tested, as_of_utc=datetime(2026, 12, 17))
