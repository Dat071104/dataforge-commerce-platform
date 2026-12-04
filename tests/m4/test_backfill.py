from __future__ import annotations

from datetime import date, datetime, timezone
from decimal import Decimal

import pytest

from dataforge.incremental.backfill import late_dates, plan_dates, validate_replacement
from dataforge.incremental.updated_at import SourceRow

UTC = timezone.utc


def row(
    pk: str,
    business_date: date,
    amount: Decimal,
    *,
    hour: int = 10,
) -> SourceRow:
    return SourceRow(
        pk,
        datetime(2024, business_date.month, business_date.day, hour, tzinfo=UTC),
        business_date,
        amount,
        None,
        False,
    )


def test_plan_dates_is_inclusive_and_ordered() -> None:
    expected = tuple(date(2024, 1, day) for day in range(1, 31))

    assert plan_dates(date(2024, 1, 1), date(2024, 1, 30)) == expected
    assert len(expected) == 30


@pytest.mark.parametrize(
    ("start", "end", "max_days"),
    [
        (date(2024, 1, 2), date(2024, 1, 1), 366),
        (date(2024, 1, 1), date(2025, 1, 1), 366),
        (date(2024, 1, 1), date(2024, 1, 1), 0),
        (date(2024, 1, 1), date(2024, 1, 1), 367),
    ],
)
def test_plan_dates_rejects_reversed_excessive_or_invalid_bounds(
    start: date, end: date, max_days: int
) -> None:
    with pytest.raises(ValueError):
        plan_dates(start, end, max_days=max_days)


def test_late_dates_four_includes_d_minus_three_and_three_excludes_it() -> None:
    anchor = date(2024, 1, 10)

    assert late_dates(anchor, days=4) == tuple(
        date(2024, 1, day) for day in (7, 8, 9, 10)
    )
    three_day_control = late_dates(anchor, days=3)
    assert three_day_control == tuple(date(2024, 1, day) for day in (8, 9, 10))
    assert date(2024, 1, 7) not in three_day_control


@pytest.mark.parametrize("days", [0, 367])
def test_late_dates_rejects_days_outside_one_through_366(days: int) -> None:
    with pytest.raises(ValueError):
        late_dates(date(2024, 1, 10), days=days)


def test_empty_global_source_on_populated_target_is_rejected() -> None:
    before = [row("k", date(2024, 1, 1), Decimal("1.00"))]

    with pytest.raises(ValueError):
        validate_replacement(before, [], partitions=[])


def test_completely_emptied_populated_partition_is_rejected() -> None:
    before = [row("k", date(2024, 1, 1), Decimal("1.00"))]

    with pytest.raises(ValueError):
        validate_replacement(before, [], partitions=[date(2024, 1, 1)])


def test_duplicate_candidate_primary_keys_are_rejected() -> None:
    after = [
        row("k", date(2024, 1, 1), Decimal("1.00"), hour=10),
        row("k", date(2024, 1, 1), Decimal("2.00"), hour=11),
    ]

    with pytest.raises(ValueError):
        validate_replacement([], after, partitions=[date(2024, 1, 1)])


def test_changed_row_outside_declared_replacement_partitions_is_rejected() -> None:
    before = [row("k", date(2024, 1, 1), Decimal("1.00"))]
    after = [row("k", date(2024, 1, 1), Decimal("2.00"))]

    with pytest.raises(ValueError):
        validate_replacement(before, after, partitions=[date(2024, 1, 2)])


def test_date_movement_requires_old_and_new_partitions() -> None:
    before = [row("k", date(2024, 1, 1), Decimal("1.00"))]
    after = [row("k", date(2024, 1, 2), Decimal("2.00"))]

    with pytest.raises(ValueError):
        validate_replacement(before, after, partitions=[date(2024, 1, 2)])

    # Moving the row is in scope when both its old and new partitions are selected.
    validate_replacement(
        before, after, partitions=[date(2024, 1, 1), date(2024, 1, 2)]
    )
