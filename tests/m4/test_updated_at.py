from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from decimal import Decimal

import pytest

from dataforge.incremental.updated_at import (
    Cursor,
    SourceRow,
    merge_current,
    next_cursor,
    rows_hash,
    select_window,
)

UTC = timezone.utc


def ts(hour: int, *, day: int = 10, microsecond: int = 0) -> datetime:
    return datetime(2024, 1, day, hour, 0, microsecond, tzinfo=UTC)


def row(
    pk: str,
    updated_at: datetime,
    *,
    business_date: date = date(2024, 1, 10),
    amount: Decimal | None = None,
    status: str | None = None,
    is_deleted: bool = False,
) -> SourceRow:
    return SourceRow(pk, updated_at, business_date, amount, status, is_deleted)


def test_lower_key_arriving_at_seen_timestamp_is_inclusive() -> None:
    cursor = Cursor(ts(12), "z")
    lower_key = row("a", ts(12))

    selected = select_window([lower_key], cursor, upper=ts(12))

    assert selected == (lower_key,)


def test_selection_orders_composite_key_within_snapshot() -> None:
    rows = [row("z", ts(10)), row("a", ts(10)), row("m", ts(9))]

    selected = select_window(rows, None, upper=ts(10))

    assert [(item.updated_at, item.pk) for item in selected] == [
        (ts(9), "m"),
        (ts(10), "a"),
        (ts(10), "z"),
    ]


def test_merge_keeps_latest_version_of_each_key_and_ignores_older_versions() -> None:
    current = [row("k", ts(10), amount=Decimal("1.00"))]
    incoming = [
        row("k", ts(9), amount=Decimal("0.50")),
        row("k", ts(11), amount=Decimal("2.00")),
        row("b", ts(11), amount=Decimal("3.00")),
    ]

    merged = merge_current(current, incoming)

    assert [(item.pk, item.updated_at, item.amount) for item in merged] == [
        ("b", ts(11), Decimal("3.00")),
        ("k", ts(11), Decimal("2.00")),
    ]


def test_exact_duplicate_source_versions_collapse() -> None:
    duplicate = row(
        "k", ts(10), amount=Decimal("1.00"), status="paid"
    )

    assert select_window([duplicate, duplicate], None, upper=ts(10)) == (duplicate,)
    assert merge_current([], [duplicate, duplicate]) == (duplicate,)


def test_conflicting_equal_source_versions_raise_value_error() -> None:
    first = row("k", ts(10), amount=Decimal("1.00"), status="paid")
    conflict = row("k", ts(10), amount=Decimal("2.00"), status="paid")

    with pytest.raises(ValueError):
        select_window([first, conflict], None, upper=ts(10))
    with pytest.raises(ValueError):
        merge_current([], [first, conflict])
    with pytest.raises(ValueError):
        merge_current([first], [conflict])


def test_delayed_commit_inside_inclusive_24_hour_window_is_selected() -> None:
    cursor = Cursor(ts(12), "seen")
    delayed = row("late", datetime(2024, 1, 9, 13, tzinfo=UTC),
                  business_date=date(2024, 1, 9))

    selected = select_window(
        [delayed], cursor, upper=datetime(2024, 1, 11, 12, tzinfo=UTC)
    )

    assert selected == (delayed,)


def test_update_beyond_reopen_bound_is_deliberately_missed() -> None:
    cursor = Cursor(ts(12), "seen")
    too_late = row(
        "too_late",
        datetime(2024, 1, 9, 11, 59, 59, 999999, tzinfo=UTC),
        business_date=date(2024, 1, 9),
    )

    selected = select_window(
        [too_late], cursor, upper=datetime(2024, 1, 11, 12, tzinfo=UTC)
    )

    assert selected == ()


def test_tombstone_is_retained_but_absence_cannot_infer_hard_delete() -> None:
    live = row("k", ts(10), amount=Decimal("5.00"))
    tombstone = row("k", ts(11), amount=Decimal("5.00"), is_deleted=True)

    deleted_state = merge_current([live], [tombstone])
    absent_source_state = merge_current([live], [])

    assert deleted_state == (tombstone,)
    assert deleted_state[0].is_deleted is True
    assert absent_source_state == (live,)


def test_source_row_preserves_null_decimal_date_and_microsecond_values() -> None:
    typed = row(
        "typed",
        datetime(2024, 1, 10, 10, 0, 0, 123456, tzinfo=UTC),
        business_date=date(2024, 1, 9),
        amount=Decimal("12.30"),
        status=None,
    )

    selected = select_window([typed], None, upper=typed.updated_at)

    assert selected == (typed,)
    assert isinstance(selected[0].amount, Decimal)
    assert selected[0].amount == Decimal("12.30")
    assert selected[0].status is None
    assert isinstance(selected[0].business_date, date)
    assert selected[0].business_date == date(2024, 1, 9)
    assert selected[0].updated_at.microsecond == 123456


def test_invalid_decimal_scale_and_naive_timestamp_are_rejected() -> None:
    with pytest.raises(ValueError):
        invalid_amount = row("bad-decimal", ts(10), amount=Decimal("1.001"))
        select_window([invalid_amount], None, upper=ts(10))

    with pytest.raises(ValueError):
        non_finite = row("non-finite", ts(10), amount=Decimal("NaN"))
        select_window([non_finite], None, upper=ts(10))

    with pytest.raises(ValueError):
        too_many_digits = row(
            "too-many-digits", ts(10), amount=Decimal("10000000000000000.00")
        )
        select_window([too_many_digits], None, upper=ts(10))

    with pytest.raises(ValueError):
        naive = row("naive", datetime(2024, 1, 10, 10))
        select_window([naive], None, upper=ts(10))


def test_rows_hash_is_order_stable_duplicate_sensitive_and_null_distinct() -> None:
    zero_null = row("a", ts(10), amount=Decimal("0.00"), status=None)
    other = row("b", ts(11), amount=Decimal("4.20"), status="paid")
    zero_empty = row("a", ts(10), amount=Decimal("0.00"), status="")
    null_amount = row("a", ts(10), amount=None, status=None)

    assert rows_hash([zero_null, other]) == rows_hash([other, zero_null])
    assert rows_hash([zero_null]) != rows_hash([zero_null, zero_null])
    assert rows_hash([zero_null]) != rows_hash([zero_empty])
    assert rows_hash([zero_null]) != rows_hash([null_amount])


def test_cursor_does_not_regress_and_empty_poll_keeps_previous_cursor() -> None:
    previous = Cursor(ts(12), "z")
    older = row("a", ts(11))

    assert next_cursor([older], previous) == previous
    assert next_cursor([], previous) == previous
    assert next_cursor([], None) is None


def test_three_polls_and_replay_preserve_current_rows_hash_and_cursor() -> None:
    first = row("a", ts(10), amount=Decimal("1.00"))
    changed_a = row("a", ts(11), amount=Decimal("2.00"))
    added_b = row("b", ts(11), amount=Decimal("3.00"))

    poll1_current = merge_current([], [first])
    poll1_cursor = next_cursor([first], None)
    assert poll1_current == (first,)
    assert poll1_cursor == Cursor(ts(10), "a")

    poll2_batch = [changed_a, added_b]
    poll2_current = merge_current(poll1_current, poll2_batch)
    poll2_cursor = next_cursor(poll2_batch, poll1_cursor)
    assert [(item.pk, item.amount) for item in poll2_current] == [
        ("a", Decimal("2.00")),
        ("b", Decimal("3.00")),
    ]
    assert poll2_cursor == Cursor(ts(11), "b")
    expected_hash = rows_hash(poll2_current)

    poll3_current = merge_current(poll2_current, [])
    poll3_cursor = next_cursor([], poll2_cursor)
    assert poll3_current == poll2_current
    assert poll3_cursor == poll2_cursor

    replay_current = merge_current(poll2_current, poll2_batch)
    replay_cursor = next_cursor(poll2_batch, poll3_cursor)
    assert replay_current == poll2_current
    assert rows_hash(replay_current) == expected_hash
    assert replay_cursor == poll3_cursor


def test_negative_lookback_is_rejected() -> None:
    with pytest.raises(ValueError):
        select_window([row("a", ts(10))], None, upper=ts(10),
                      lookback=timedelta(seconds=-1))
