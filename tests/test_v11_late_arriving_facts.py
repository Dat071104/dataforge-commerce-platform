"""v1.1.0 late-arriving facts: bounded 7-14d partition reopen (ADR-0041).

Offline only: the Python reference engine mirrors the dbt
``insert_overwrite`` model ``fct_order_lifecycle_daily`` semantics, and
the SQL layer is verified statically (Jinja render + optional dbt parse).
"""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
from datetime import date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

import pytest
import sqlglot
import yaml
from jinja2 import Environment

from dataforge.warehouse.late_arriving import (
    DEFAULT_LOOKBACK_DAYS,
    LateArrivingEngine,
    LateEvent,
    OrderFactRow,
)
from scripts.m3_preflight import _assert_read_only_query

ROOT = Path(__file__).resolve().parents[1]
D = date(2025, 1, 6)  # Day D (original order_date)
MACRO_PATH = ROOT / "dbt/dataforge/macros/late_arriving_window.sql"
MODEL_PATH = ROOT / "dbt/dataforge/models/marts/commerce/fct_order_lifecycle_daily.sql"
EXCEPTIONS_PATH = ROOT / "dbt/dataforge/models/marts/commerce/fct_late_arrival_exceptions.sql"
SCHEMA_PATH = ROOT / "dbt/dataforge/models/marts/commerce/_m3_late_facts.yml"


def _ts(day: date, hour: int = 9) -> datetime:
    return datetime(day.year, day.month, day.day, hour)


def _row(
    order_id: str,
    line: str,
    day: date,
    gross: str,
    status: str = "delivered",
    net: str | None = None,
) -> OrderFactRow:
    return OrderFactRow(
        order_id=order_id,
        order_line_id=line,
        order_date=day,
        order_status=status,
        gross_amount=Decimal(gross),
        refund_amount=Decimal("0"),
        last_event_ts=_ts(day),
        last_source_lsn=1,
        net_order_amount=Decimal(net) if net is not None else Decimal(gross),
    )


def _initial_rows() -> list[OrderFactRow]:
    return [
        _row("ORD-A", "A1", D, "100.00"),
        _row("ORD-B", "B1", D, "80.00"),
        _row("ORD-C", "C1", D + timedelta(days=1), "50.00"),
        _row("ORD-E", "E1", D + timedelta(days=2), "40.00"),
    ]


def _engine() -> LateArrivingEngine:
    engine = LateArrivingEngine()
    engine.load_initial(_initial_rows())
    return engine


def _assert_no_duplicates(engine: LateArrivingEngine) -> None:
    for rows in engine.partitions().values():
        keys = [row.key for row in rows]
        assert len(keys) == len(set(keys))


# Test 1: Day D+7 late cancellation rewrites ONLY partition D.
def test_day7_late_cancellation_rewrites_only_partition_d() -> None:
    engine = _engine()
    before_other = engine.partition(D + timedelta(days=1))
    cancel = LateEvent(
        order_id="ORD-A", order_line_id="A1",
        event_ts=_ts(D + timedelta(days=7)), source_lsn=7,
        event_kind="cancellation",
    )
    receipt = engine.apply_events([cancel])

    assert receipt.partitions_touched == frozenset({D})
    row = engine.row("ORD-A", "A1")
    assert row.order_status == "cancelled"
    assert row.net_revenue == Decimal("0")
    assert row.is_late_adjusted is True
    assert row.arrival_lag_days == 7
    assert engine.partition(D + timedelta(days=1)) == before_other
    _assert_no_duplicates(engine)


# Test 2: Day D+13 boundary refund succeeds and matches the full-refresh oracle.
def test_day13_boundary_refund_matches_full_refresh_oracle() -> None:
    # Inclusive 14-partition window [D, D+13]: lag 13 is the last in-window day.
    engine = _engine()
    partial = LateEvent(
        order_id="ORD-B", order_line_id="B1",
        event_ts=_ts(D + timedelta(days=13)), source_lsn=13,
        event_kind="partial_refund", refund_amount=Decimal("30.00"),
    )
    full = LateEvent(
        order_id="ORD-C", order_line_id="C1",
        event_ts=_ts(D + timedelta(days=1) + timedelta(days=13)), source_lsn=14,
        event_kind="full_refund",
    )
    receipt = engine.apply_events([partial, full])

    assert receipt.partitions_touched == frozenset({D, D + timedelta(days=1)})
    row_b = engine.row("ORD-B", "B1")
    assert row_b.arrival_lag_days == 13
    assert row_b.refund_amount == Decimal("30.00")
    assert row_b.net_revenue == Decimal("50.00")
    assert engine.row("ORD-C", "C1").net_revenue == Decimal("0")
    oracle = LateArrivingEngine.full_refresh_oracle(_initial_rows(), [partial, full])
    assert engine.partitions() == oracle
    _assert_no_duplicates(engine)


# Test 2b: Day D+14 is already outside the inclusive 14-partition window.
def test_day14_out_of_window_event_emits_explicit_exception() -> None:
    engine = _engine()
    before = engine.canonical_bytes()
    late = LateEvent(
        order_id="ORD-B", order_line_id="B1",
        event_ts=_ts(D + timedelta(days=14)), source_lsn=14,
        event_kind="partial_refund", refund_amount=Decimal("30.00"),
    )
    receipt = engine.apply_events([late])

    assert receipt.partitions_touched == frozenset()
    assert receipt.exceptions_emitted == 1
    assert engine.canonical_bytes() == before
    assert engine.dead_letter[-1].order_date == D
    assert engine.dead_letter[-1].arrival_lag_days == 14


# Test 3: Day D+15 out-of-window event dead-letters explicitly, partition untouched.
def test_day15_out_of_window_event_emits_explicit_exception() -> None:
    engine = _engine()
    before = engine.canonical_bytes()
    late = LateEvent(
        order_id="ORD-A", order_line_id="A1",
        event_ts=_ts(D + timedelta(days=15)), source_lsn=15,
        event_kind="cancellation",
    )
    receipt = engine.apply_events([late])

    assert receipt.partitions_touched == frozenset()
    assert receipt.exceptions_emitted == 1
    assert engine.canonical_bytes() == before
    assert engine.row("ORD-A", "A1").order_status == "delivered"
    exc = engine.dead_letter[-1]
    assert exc.recommended_backfill_partition == D
    assert exc.order_date == D
    assert exc.arrival_lag_days == 15
    assert exc.key == ("ORD-A", "A1")


# Test 4: explicit backfill resolves the D+15 exception and matches the oracle.
def test_explicit_backfill_resolves_out_of_window_exception() -> None:
    engine = _engine()
    late = LateEvent(
        order_id="ORD-A", order_line_id="A1",
        event_ts=_ts(D + timedelta(days=15)), source_lsn=15,
        event_kind="cancellation",
    )
    engine.apply_events([late])
    assert len(engine.dead_letter) == 1

    receipt = engine.backfill([D], [late])
    assert receipt.mode == "backfill"
    assert receipt.partitions_touched == frozenset({D})
    assert engine.dead_letter == []
    row = engine.row("ORD-A", "A1")
    assert row.order_status == "cancelled"
    assert row.arrival_lag_days == 15
    oracle = LateArrivingEngine.full_refresh_oracle(_initial_rows(), [late])
    assert engine.partitions() == oracle
    _assert_no_duplicates(engine)


# Test 5: replay + out-of-order stale events never regress or duplicate state.
def test_replay_and_out_of_order_events_are_idempotent() -> None:
    engine = _engine()
    cancel = LateEvent(
        order_id="ORD-A", order_line_id="A1",
        event_ts=_ts(D + timedelta(days=7)), source_lsn=7,
        event_kind="cancellation",
    )
    refund = LateEvent(
        order_id="ORD-B", order_line_id="B1",
        event_ts=_ts(D + timedelta(days=13)), source_lsn=13,
        event_kind="partial_refund", refund_amount=Decimal("30.00"),
    )
    stale = LateEvent(  # older ts/lsn arriving late must not regress state
        order_id="ORD-B", order_line_id="B1",
        event_ts=_ts(D + timedelta(days=3)), source_lsn=3,
        event_kind="partial_refund", refund_amount=Decimal("10.00"),
    )
    engine.apply_events([cancel, refund])
    settled = engine.canonical_bytes()
    for _ in range(3):
        receipt = engine.apply_events([refund, stale, cancel])
        assert receipt.partitions_touched == frozenset()
        assert engine.canonical_bytes() == settled
    assert engine.row("ORD-B", "B1").refund_amount == Decimal("30.00")
    _assert_no_duplicates(engine)
    total = sum(len(rows) for rows in engine.partitions().values())
    assert total == len(_initial_rows())


def test_configurable_lookback_window() -> None:
    assert DEFAULT_LOOKBACK_DAYS == 14
    engine = LateArrivingEngine(lookback_days=7)
    engine.load_initial(_initial_rows())
    event = LateEvent(
        order_id="ORD-A", order_line_id="A1",
        event_ts=_ts(D + timedelta(days=10)), source_lsn=10,
        event_kind="cancellation",
    )
    receipt = engine.apply_events([event])
    assert receipt.exceptions_emitted == 1  # lag 10 > configured 7


# W15B audit-fix tests: P0-1 financial basis, P1-1..P1-6 alignment/validation.
def test_discounted_full_return_parity_nets_zero() -> None:
    # gross 100.00 with a 10% discount -> post-discount basis 90.00; a full
    # (completed) refund of 90.00 must net 0.00, never the 10.00 discount.
    engine = LateArrivingEngine()
    engine.load_initial([_row("ORD-DISC", "D1", D, "100.00", net="90.00")])
    full = LateEvent(
        order_id="ORD-DISC", order_line_id="D1",
        event_ts=_ts(D + timedelta(days=7)), source_lsn=7,
        event_kind="full_refund",
    )
    engine.apply_events([full])
    row = engine.row("ORD-DISC", "D1")
    assert row.gross_amount == Decimal("100.00")
    assert row.effective_net_order_amount == Decimal("90.00")
    assert row.refund_amount == Decimal("90.00")
    assert row.net_revenue == Decimal("0.00")
    oracle = LateArrivingEngine.full_refresh_oracle(
        [_row("ORD-DISC", "D1", D, "100.00", net="90.00")], [full]
    )
    assert engine.partitions() == oracle
    _assert_no_duplicates(engine)


def test_multi_event_same_order_reversed_input_matches_oracle() -> None:
    engine = _engine()
    partial = LateEvent(
        order_id="ORD-A", order_line_id="A1",
        event_ts=_ts(D + timedelta(days=5)), source_lsn=5,
        event_kind="partial_refund", refund_amount=Decimal("30.00"),
    )
    cancel = LateEvent(
        order_id="ORD-A", order_line_id="A1",
        event_ts=_ts(D + timedelta(days=7)), source_lsn=7,
        event_kind="cancellation",
    )
    # Reversed input order must still apply D+5 before D+7.
    engine.apply_events([cancel, partial])
    row = engine.row("ORD-A", "A1")
    assert row.order_status == "cancelled"
    # Cancellation without an explicit refund keeps the actual completed
    # refund (30.00) while forcing net_revenue to 0.
    assert row.refund_amount == Decimal("30.00")
    assert row.net_revenue == Decimal("0")
    assert row.arrival_lag_days == 7
    oracle = LateArrivingEngine.full_refresh_oracle(_initial_rows(), [cancel, partial])
    assert engine.partitions() == oracle


def test_cancelled_order_records_actual_refund_not_gross() -> None:
    engine = _engine()
    cancel = LateEvent(
        order_id="ORD-A", order_line_id="A1",
        event_ts=_ts(D + timedelta(days=7)), source_lsn=7,
        event_kind="cancellation",
    )
    engine.apply_events([cancel])
    row = engine.row("ORD-A", "A1")
    assert row.order_status == "cancelled"
    assert row.refund_amount == Decimal("0")  # cancelled without a return
    assert row.net_revenue == Decimal("0")

    explicit = LateArrivingEngine()
    explicit.load_initial(_initial_rows())
    cancel_with_refund = LateEvent(
        order_id="ORD-A", order_line_id="A1",
        event_ts=_ts(D + timedelta(days=7)), source_lsn=7,
        event_kind="cancellation", refund_amount=Decimal("25.00"),
    )
    explicit.apply_events([cancel_with_refund])
    assert explicit.row("ORD-A", "A1").refund_amount == Decimal("25.00")
    assert explicit.row("ORD-A", "A1").net_revenue == Decimal("0")


def test_negative_lag_rejected_in_engine_and_oracle() -> None:
    engine = _engine()
    before = engine.canonical_bytes()
    # Event dated before order_date; also stale vs the stored row, so this
    # proves the ValueError is raised before the stale check.
    negative = LateEvent(
        order_id="ORD-A", order_line_id="A1",
        event_ts=_ts(D - timedelta(days=1)), source_lsn=99,
        event_kind="partial_refund", refund_amount=Decimal("10.00"),
    )
    with pytest.raises(ValueError, match="precedes order_date"):
        engine.apply_events([negative])
    assert engine.canonical_bytes() == before
    with pytest.raises(ValueError, match="precedes order_date"):
        LateArrivingEngine.full_refresh_oracle(_initial_rows(), [negative])


def test_lag_zero_applies_without_late_flag_and_boundaries() -> None:
    engine = _engine()
    same_day = LateEvent(
        order_id="ORD-A", order_line_id="A1",
        event_ts=_ts(D, hour=10), source_lsn=2,
        event_kind="partial_refund", refund_amount=Decimal("10.00"),
    )
    engine.apply_events([same_day])
    row = engine.row("ORD-A", "A1")
    assert row.arrival_lag_days == 0
    assert row.is_late_adjusted is False
    assert row.refund_amount == Decimal("10.00")

    boundary = _engine()
    at_13 = LateEvent(
        order_id="ORD-A", order_line_id="A1",
        event_ts=_ts(D + timedelta(days=13)), source_lsn=13,
        event_kind="partial_refund", refund_amount=Decimal("10.00"),
    )
    boundary.apply_events([at_13])
    assert boundary.row("ORD-A", "A1").arrival_lag_days == 13
    assert boundary.row("ORD-A", "A1").is_late_adjusted is True

    out = _engine()
    at_14 = LateEvent(
        order_id="ORD-A", order_line_id="A1",
        event_ts=_ts(D + timedelta(days=14)), source_lsn=14,
        event_kind="partial_refund", refund_amount=Decimal("10.00"),
    )
    out.apply_events([at_14])
    assert len(out.dead_letter) == 1
    assert out.dead_letter[0].arrival_lag_days == 14


def test_as_of_window_dead_letters_lag14_event_processed_late() -> None:
    engine = _engine()
    before = engine.canonical_bytes()
    event_at_14 = LateEvent(
        order_id="ORD-A", order_line_id="A1",
        event_ts=_ts(D + timedelta(days=14)), source_lsn=14,
        event_kind="partial_refund", refund_amount=Decimal("10.00"),
    )
    # as_of = D+21 -> reopen window [D+8, D+21]; partition D is outside it,
    # so the lag-14 event must dead-letter, never be silently dropped.
    receipt = engine.apply_events(
        [event_at_14], as_of_date=D + timedelta(days=21)
    )
    assert receipt.exceptions_emitted == 1
    assert receipt.partitions_touched == frozenset()
    assert engine.canonical_bytes() == before
    assert len(engine.dead_letter) == 1
    assert engine.dead_letter[0].recommended_backfill_partition == D
    assert engine.dead_letter[0].arrival_lag_days == 14

    # lag >= lookback_days is out-of-window even without as_of.
    lag_only = _engine()
    lag_only.apply_events([event_at_14])
    assert lag_only.row("ORD-A", "A1").refund_amount == Decimal("0")
    assert len(lag_only.dead_letter) == 1

    # lag 13 is in-window at as_of D+13 ([D, D+13]), but the same event
    # dead-letters when the run date is D+14 ([D+1, D+14]) because
    # partition D is now outside the inclusive 14-partition window.
    event_at_13 = LateEvent(
        order_id="ORD-A", order_line_id="A1",
        event_ts=_ts(D + timedelta(days=13)), source_lsn=13,
        event_kind="partial_refund", refund_amount=Decimal("10.00"),
    )
    no_as_of = _engine()
    no_as_of.apply_events([event_at_13])
    assert no_as_of.row("ORD-A", "A1").refund_amount == Decimal("10.00")

    in_window = _engine()
    in_window.apply_events([event_at_13], as_of_date=D + timedelta(days=13))
    assert in_window.row("ORD-A", "A1").refund_amount == Decimal("10.00")

    late_run = _engine()
    late_run.apply_events([event_at_13], as_of_date=D + timedelta(days=14))
    assert late_run.row("ORD-A", "A1").refund_amount == Decimal("0")
    assert len(late_run.dead_letter) == 1
    assert late_run.dead_letter[0].arrival_lag_days == 13


def test_refund_bounds_and_cumulative_partial_non_regression() -> None:
    engine = LateArrivingEngine()
    engine.load_initial([_row("ORD-DISC", "D1", D, "100.00", net="90.00")])
    over_net = LateEvent(
        order_id="ORD-DISC", order_line_id="D1",
        event_ts=_ts(D + timedelta(days=3)), source_lsn=3,
        event_kind="partial_refund", refund_amount=Decimal("90.01"),
    )
    with pytest.raises(ValueError, match="net_order_amount"):
        engine.apply_events([over_net])
    negative_refund = LateEvent(
        order_id="ORD-DISC", order_line_id="D1",
        event_ts=_ts(D + timedelta(days=3)), source_lsn=3,
        event_kind="partial_refund", refund_amount=Decimal("-1.00"),
    )
    with pytest.raises(ValueError, match="net_order_amount"):
        engine.apply_events([negative_refund])
    assert engine.row("ORD-DISC", "D1").refund_amount == Decimal("0")

    first = LateEvent(
        order_id="ORD-DISC", order_line_id="D1",
        event_ts=_ts(D + timedelta(days=3)), source_lsn=3,
        event_kind="partial_refund", refund_amount=Decimal("30.00"),
    )
    second = LateEvent(
        order_id="ORD-DISC", order_line_id="D1",
        event_ts=_ts(D + timedelta(days=5)), source_lsn=5,
        event_kind="partial_refund", refund_amount=Decimal("50.00"),
    )
    engine.apply_events([first, second])
    assert engine.row("ORD-DISC", "D1").refund_amount == Decimal("50.00")
    assert engine.row("ORD-DISC", "D1").net_revenue == Decimal("40.00")

    regressing = LateEvent(
        order_id="ORD-DISC", order_line_id="D1",
        event_ts=_ts(D + timedelta(days=6)), source_lsn=6,
        event_kind="partial_refund", refund_amount=Decimal("20.00"),
    )
    with pytest.raises(ValueError, match="must not regress"):
        engine.apply_events([regressing])
    assert engine.row("ORD-DISC", "D1").refund_amount == Decimal("50.00")
    oracle = LateArrivingEngine.full_refresh_oracle(
        [_row("ORD-DISC", "D1", D, "100.00", net="90.00")], [first, second]
    )
    assert engine.partitions() == oracle


def test_dead_letter_replay_is_idempotent() -> None:
    engine = _engine()
    late = LateEvent(
        order_id="ORD-A", order_line_id="A1",
        event_ts=_ts(D + timedelta(days=15)), source_lsn=15,
        event_kind="partial_refund", refund_amount=Decimal("30.00"),
    )
    first_receipt = engine.apply_events([late])
    second_receipt = engine.apply_events([late])
    assert first_receipt.exceptions_emitted == 1
    assert second_receipt.exceptions_emitted == 0
    assert len(engine.dead_letter) == 1


def test_backfill_superseding_event_clears_older_dead_letter() -> None:
    engine = _engine()
    older = LateEvent(
        order_id="ORD-A", order_line_id="A1",
        event_ts=_ts(D + timedelta(days=15)), source_lsn=15,
        event_kind="partial_refund", refund_amount=Decimal("30.00"),
    )
    engine.apply_events([older])
    assert len(engine.dead_letter) == 1
    newer = LateEvent(
        order_id="ORD-A", order_line_id="A1",
        event_ts=_ts(D + timedelta(days=16)), source_lsn=16,
        event_kind="partial_refund", refund_amount=Decimal("50.00"),
    )
    engine.backfill([D], [newer])
    assert engine.dead_letter == []
    assert engine.row("ORD-A", "A1").refund_amount == Decimal("50.00")
    oracle = LateArrivingEngine.full_refresh_oracle(_initial_rows(), [older, newer])
    assert engine.partitions() == oracle


def test_bool_lookback_days_rejected() -> None:
    with pytest.raises(TypeError, match="not bool"):
        LateArrivingEngine(lookback_days=True)


def test_conflicting_duplicate_same_ts_lsn_rejected() -> None:
    engine = _engine()
    before = engine.canonical_bytes()
    partial = LateEvent(
        order_id="ORD-A", order_line_id="A1",
        event_ts=_ts(D + timedelta(days=7)), source_lsn=7,
        event_kind="partial_refund", refund_amount=Decimal("30.00"),
    )
    cancel = LateEvent(
        order_id="ORD-A", order_line_id="A1",
        event_ts=_ts(D + timedelta(days=7)), source_lsn=7,
        event_kind="cancellation",
    )
    with pytest.raises(ValueError, match="conflicting events"):
        engine.apply_events([partial, cancel])
    assert engine.canonical_bytes() == before
    with pytest.raises(ValueError, match="conflicting events"):
        LateArrivingEngine.full_refresh_oracle(_initial_rows(), [partial, cancel])

    # Identical duplicates are idempotent replays, not conflicts.
    replay_engine = _engine()
    replay_engine.apply_events([partial, partial])
    assert replay_engine.row("ORD-A", "A1").refund_amount == Decimal("30.00")


def test_sql_static_semantics_qualify_completed_and_as_of() -> None:
    model = " ".join(MODEL_PATH.read_text(encoding="utf-8").upper().split())
    exceptions_sql = " ".join(
        EXCEPTIONS_PATH.read_text(encoding="utf-8").upper().split()
    )
    macro_sql = " ".join(MACRO_PATH.read_text(encoding="utf-8").upper().split())
    # P0-1: post-discount basis + completed refunds only, greatest-clamped.
    assert "SUM(NET_ORDER_VALUE) AS NET_ORDER_AMOUNT" in model
    assert "SUM(COMPLETED_REFUND_AMOUNT) AS COMPLETED_REFUND_AMOUNT" in model
    assert "SUM(REFUND_AMOUNT)" not in model
    assert "GREATEST(" in model
    assert "- COALESCE(R.COMPLETED_REFUND_AMOUNT, NUMERIC '0')" in model
    # P1-1: late columns from ONE latest-change row; no independent MAX().
    assert "QUALIFY ROW_NUMBER()" in model
    assert "QUALIFY ROW_NUMBER()" in exceptions_sql
    assert "MAX(" not in model
    assert "MAX(" not in exceptions_sql
    assert "COALESCE(A.ARRIVAL_LAG_DAYS, 0) > 0 AS IS_LATE_ADJUSTED" in model
    # P1-1(d): late_event_count counts only late changes (lag > 0).
    assert "DATE_DIFF(DATE(C.RECORDED_AT), O.ORDER_DATE, DAY) > 0" in exceptions_sql
    # P1-2: as_of window predicate in the exceptions view.
    assert "LATE_ARRIVAL_AS_OF_DATE" in exceptions_sql
    assert "L.ARRIVAL_LAG_DAYS >=" in exceptions_sql
    assert "L.ARRIVAL_LAG_DAYS > 0 AND L.ORDER_DATE < DATE_SUB( CAST(" in exceptions_sql
    # P2-4: canonical lookback validation + ISO date validation (in the
    # macro helpers the exceptions view invokes).
    assert "LATE_ARRIVAL_LOOKBACK_DAYS()" in exceptions_sql
    assert "CANONICAL INTEGER" in macro_sql
    assert "FROMISOFORMAT" in macro_sql
    assert "SET OFFSET = LOOKBACK - 1" in macro_sql


# Test 6: dbt SQL/macro static verification (Jinja render; dbt parse if present).
def _macro_context(variables: dict, **extra: object) -> dict:
    def _raise(message: str) -> None:
        raise AssertionError(message)

    context = {
        "var": lambda name, default=None: variables.get(name, default),
        "exceptions": SimpleNamespace(raise_compiler_error=_raise),
        "modules": SimpleNamespace(datetime=SimpleNamespace(date=date)),
    }
    context.update(extra)
    return context


def _render_macro(variables: dict, **extra: object) -> str:
    macro = MACRO_PATH.read_text(encoding="utf-8")
    module = Environment().from_string(macro).make_module(
        _macro_context(variables, **extra)
    )
    return str(module.late_arriving_partition_filter("order_date")).strip()


def _render_lower_bound(variables: dict, **extra: object) -> str:
    macro = MACRO_PATH.read_text(encoding="utf-8")
    module = Environment().from_string(macro).make_module(
        _macro_context(variables, **extra)
    )
    return str(module.late_arriving_partition_lower_bound("return_date")).strip()


def _render_late_as_of(variables: dict, **extra: object) -> str:
    macro = MACRO_PATH.read_text(encoding="utf-8")
    module = Environment().from_string(macro).make_module(
        _macro_context(variables, **extra)
    )
    return str(module.late_arrival_as_of_date()).strip()


def _render_m3_filter(variables: dict, **extra: object) -> str:
    path = ROOT / "dbt/dataforge/macros/m3/m3_incremental_window.sql"
    module = Environment().from_string(path.read_text(encoding="utf-8")).make_module(
        _macro_context(variables, **extra)
    )
    return str(module.m3_incremental_date_filter("order_date")).strip()


def test_macro_renders_bounded_window_and_backfill_modes() -> None:
    normal = _render_macro({"late_arrival_as_of_date": "2027-01-14"})
    assert "date_sub(cast('2027-01-14' as date), interval 13 day)" in normal
    assert "and cast('2027-01-14' as date)" in normal
    assert "order_date between" in normal
    assert "2026-12-31" not in normal

    via_ds = _render_macro({"ds": "2027-01-01"})
    assert "date_sub(cast('2027-01-01' as date), interval 13 day)" in via_ds
    assert "and cast('2027-01-01' as date)" in via_ds
    assert "2026-12-31" not in via_ds

    via_run = _render_macro({}, run_started_at=datetime(2027, 6, 15, 9, 0))
    assert "date_sub(cast('2027-06-15' as date), interval 13 day)" in via_run
    assert "and cast('2027-06-15' as date)" in via_run
    assert "2026-12-31" not in via_run

    assert _render_late_as_of({"ds": "2027-01-14"}) == "2027-01-14"
    assert _render_late_as_of({}, run_started_at=datetime(2027, 1, 14, 9, 0)) == "2027-01-14"
    with pytest.raises(AssertionError, match="must supply a valid ISO date"):
        _render_late_as_of({})

    custom = _render_macro({"late_arrival_lookback_days": 7, "ds": "2027-01-14"})
    assert "interval 6 day" in custom

    backfill = _render_macro({"late_arrival_backfill_dates": "2025-01-06, 2025-01-20"})
    assert backfill == "order_date in (date '2025-01-06', date '2025-01-20')"

    with pytest.raises(AssertionError, match="canonical integer"):
        _render_macro({"late_arrival_lookback_days": "fourteen"})

    with pytest.raises(ValueError):
        _render_macro({"late_arrival_as_of_date": "2025-13-40"})

    with pytest.raises(ValueError):
        _render_macro({"late_arrival_backfill_dates": "2025-01-06, garbage"})

    with pytest.raises(AssertionError, match="must supply a valid ISO date"):
        _render_macro({})

    backfill_lower = _render_lower_bound(
        {"late_arrival_backfill_dates": "2027-01-05, 2027-01-01"}
    )
    assert backfill_lower == "return_date >= date '2027-01-01'"
    normal_lower = _render_lower_bound({"ds": "2027-01-15"})
    assert normal_lower == (
        "return_date >= date_sub(cast('2027-01-15' as date), interval 13 day)"
    )
    assert "2026-12-31" not in normal_lower
    assert _render_lower_bound(
        {}, run_started_at=datetime(2027, 6, 15, 9, 0)
    ) == "return_date >= date_sub(cast('2027-06-15' as date), interval 13 day)"
    with pytest.raises(AssertionError, match="must supply a valid ISO date"):
        _render_lower_bound({})
    with pytest.raises(ValueError):
        _render_lower_bound({"late_arrival_backfill_dates": "2027-01-01, garbage"})


def test_m3_incremental_window_uses_ds_fallback_and_fails_closed() -> None:
    rendered = _render_m3_filter({"ds": "2027-06-15"})
    normalized = " ".join(rendered.split())
    assert (
        "between date_sub(cast('2027-06-15' as date), interval 2 day) "
        "and cast('2027-06-15' as date)"
    ) in normalized
    assert "2026-12-31" not in rendered

    explicit = _render_m3_filter({"m3_as_of_date": "2027-01-01", "ds": "2027-06-15"})
    assert "cast('2027-01-01' as date)" in explicit

    via_run = _render_m3_filter({}, run_started_at=datetime(2027, 1, 1, 9, 0))
    assert "cast('2027-01-01' as date)" in via_run

    with pytest.raises(AssertionError, match="must supply a valid ISO date"):
        _render_m3_filter({})

    with pytest.raises(ValueError):
        _render_m3_filter({"ds": "not-a-date"})


def _render_commerce_model(path: Path, incremental: bool, variables: dict) -> str:
    def _raise(message: str) -> None:
        raise AssertionError(message)

    context = {
        "var": lambda name, default=None: variables.get(name, default),
        "exceptions": SimpleNamespace(raise_compiler_error=_raise),
        "modules": SimpleNamespace(datetime=SimpleNamespace(date=date)),
        "config": lambda **kwargs: "",
        "ref": lambda name: f"`p1.m3_dev.{name}`",
        "is_incremental": lambda: incremental,
    }
    macro = Environment().from_string(MACRO_PATH.read_text(encoding="utf-8"))
    module = macro.make_module(context)
    for name in (
        "late_arriving_partition_filter",
        "late_arriving_partition_lower_bound",
        "late_arrival_lookback_days",
        "late_arrival_as_of_date",
    ):
        context[name] = getattr(module, name)
    return Environment().from_string(path.read_text(encoding="utf-8")).render(context)


def test_lifecycle_incremental_pushes_partition_filter_into_source_ctes() -> None:
    sql = _render_commerce_model(MODEL_PATH, True, {"ds": "2027-01-15"})
    _assert_read_only_query("lifecycle-incremental", sql)
    normalized = " ".join(sql.split())
    assert "2026-12-31" not in sql
    line_start = normalized.index("with line_agg as (")
    line_where = normalized.index(
        "from `p1.m3_dev.fct_order_line` where order_date between "
        "date_sub(cast('2027-01-15' as date), interval 13 day) "
        "and cast('2027-01-15' as date)",
        line_start,
    )
    line_group = normalized.index(
        "group by order_id, order_date, order_date_key", line_where
    )
    assert line_where < line_group

    refund_start = normalized.index("refund_agg as (")
    refund_where = normalized.index(
        "from `p1.m3_dev.fct_return` where return_date >= "
        "date_sub(cast('2027-01-15' as date), interval 13 day) "
        "and (order_date between date_sub(cast('2027-01-15' as date), "
        "interval 13 day) and cast('2027-01-15' as date))",
        refund_start,
    )
    refund_group = normalized.index("group by order_id", refund_where)
    assert refund_where < refund_group
    assert "return_date between" not in normalized

    assert (
        "where l.order_date >= date '2022-01-01' and (l.order_date between "
        "date_sub(cast('2027-01-15' as date), interval 13 day) "
        "and cast('2027-01-15' as date))"
    ) in normalized
    parsed = sqlglot.parse(sql, read="bigquery")
    assert len(parsed) == 1


def test_lifecycle_backfill_uses_min_return_date_lower_bound_not_in_list() -> None:
    sql = _render_commerce_model(
        MODEL_PATH,
        True,
        {"late_arrival_backfill_dates": "2027-01-05,2027-01-01"},
    )
    _assert_read_only_query("lifecycle-backfill", sql)
    normalized = " ".join(sql.split())
    assert "2026-12-31" not in sql
    assert "return_date in (" not in normalized
    assert "return_date between" not in normalized

    line_start = normalized.index("with line_agg as (")
    line_where = normalized.index(
        "from `p1.m3_dev.fct_order_line` where order_date in "
        "(date '2027-01-05', date '2027-01-01')",
        line_start,
    )
    line_group = normalized.index(
        "group by order_id, order_date, order_date_key", line_where
    )
    assert line_where < line_group

    refund_start = normalized.index("refund_agg as (")
    refund_where = normalized.index(
        "from `p1.m3_dev.fct_return` where return_date >= date '2027-01-01' "
        "and (order_date in (date '2027-01-05', date '2027-01-01'))",
        refund_start,
    )
    refund_group = normalized.index("group by order_id", refund_where)
    assert refund_where < refund_group

    assert (
        "where l.order_date >= date '2022-01-01' and "
        "(l.order_date in (date '2027-01-05', date '2027-01-01'))"
    ) in normalized
    assert len(sqlglot.parse(sql, read="bigquery")) == 1


def test_lifecycle_backfill_reconciles_late_refund_after_order_date() -> None:
    order_day = date(2027, 1, 1)
    refund_day = date(2027, 1, 20)
    initial = [_row("ORD-LATE", "L1", order_day, "100.00")]
    engine = LateArrivingEngine()
    engine.load_initial(initial)
    refund = LateEvent(
        order_id="ORD-LATE",
        order_line_id="L1",
        event_ts=_ts(refund_day),
        source_lsn=20,
        event_kind="partial_refund",
        refund_amount=Decimal("30.00"),
    )

    # lag 19 >= 14 dead-letters; recommended backfill partition is order_date.
    first = engine.apply_events([refund])
    assert first.partitions_touched == frozenset()
    assert len(engine.dead_letter) == 1
    assert engine.dead_letter[0].recommended_backfill_partition == order_day

    receipt = engine.backfill([order_day], [refund])
    assert receipt.mode == "backfill"
    assert receipt.partitions_touched == frozenset({order_day})
    assert engine.dead_letter == []
    row = engine.row("ORD-LATE", "L1")
    assert row.arrival_lag_days == 19
    assert row.refund_amount == Decimal("30.00")
    assert row.net_revenue == Decimal("70.00")
    oracle = LateArrivingEngine.full_refresh_oracle(initial, [refund])
    assert engine.partitions() == oracle

    # The rendered SQL backfill predicate includes a return_date on 2027-01-20
    # for the reopened 2027-01-01 order cohort.
    sql = _render_commerce_model(
        MODEL_PATH, True, {"late_arrival_backfill_dates": "2027-01-01"}
    )
    _assert_read_only_query("lifecycle-backfill-late-refund", sql)
    normalized = " ".join(sql.split())
    assert (
        "refund_agg as ( select order_id, "
        "sum(completed_refund_amount) as completed_refund_amount "
        "from `p1.m3_dev.fct_return` "
        "where return_date >= date '2027-01-01' "
        "and (order_date in (date '2027-01-01')) group by order_id"
    ) in normalized
    assert refund_day >= date.fromisoformat("2027-01-01")


def test_lifecycle_full_refresh_and_exceptions_view_use_no_future_cap() -> None:
    full_sql = _render_commerce_model(MODEL_PATH, False, {})
    _assert_read_only_query("lifecycle-full-refresh", full_sql)
    normalized = " ".join(full_sql.split())
    assert "where order_date >= date '2022-01-01'" in normalized
    assert "where return_date >= date '2022-01-01'" in normalized
    assert "2026-12-31" not in full_sql
    assert "2025-12-31" not in full_sql
    assert len(sqlglot.parse(full_sql, read="bigquery")) == 1

    exceptions_sql = _render_commerce_model(
        EXCEPTIONS_PATH, False, {"ds": "2027-01-14"}
    )
    _assert_read_only_query("exceptions-view", exceptions_sql)
    normalized_exceptions = " ".join(exceptions_sql.split())
    assert "l.arrival_lag_days >= 14" in normalized_exceptions
    assert "cast('2027-01-14' as date), interval 13 day" in normalized_exceptions
    assert "2026-12-31" not in exceptions_sql
    assert len(sqlglot.parse(exceptions_sql, read="bigquery")) == 1


def test_dbt_models_use_insert_overwrite_and_partition_filter() -> None:
    model = MODEL_PATH.read_text(encoding="utf-8")
    exceptions = EXCEPTIONS_PATH.read_text(encoding="utf-8")
    project = (ROOT / "dbt/dataforge/dbt_project.yml").read_text(encoding="utf-8")
    assert "materialized='incremental'" in model
    assert "incremental_strategy='insert_overwrite'" in model
    assert "require_partition_filter=true" in model
    assert "late_arriving_partition_filter('l.order_date')" in model
    assert "late_arrival_lookback_days" in project
    assert "late_arrival_lookback_days" in exceptions
    assert "recommended_backfill_partition" in exceptions


def test_new_model_columns_are_classified() -> None:
    schema = yaml.safe_load(SCHEMA_PATH.read_text(encoding="utf-8"))
    expected = {
        "fct_order_lifecycle_daily": {
            "order_id", "order_date_key", "order_date", "customer_key",
            "province_id", "order_status", "gross_amount", "net_order_amount",
            "refund_amount", "net_revenue", "is_late_adjusted", "arrival_lag_days",
            "last_event_ts", "last_source_lsn",
        },
        "fct_late_arrival_exceptions": {
            "order_id", "order_date", "arrival_lag_days",
            "recommended_backfill_partition", "last_event_ts",
            "last_source_lsn", "late_event_count",
        },
    }
    by_name = {}
    for model in schema["models"]:
        columns = {}
        for col in model["columns"]:
            meta = col["config"]["meta"]
            assert set(meta) == {"classification", "pii_type", "purpose", "retention_days"}, col["name"]
            columns[col["name"]] = meta
        by_name[model["name"]] = columns
    assert by_name.keys() == expected.keys()
    for name, cols in expected.items():
        assert set(by_name[name]) == cols


def test_dbt_parse_when_available() -> None:
    # importlib.util.find_spec("dbt") also matches this repo's own dbt/
    # directory, so require the real dbt-core console script instead.
    dbt_exe = shutil.which("dbt") or (
        str(Path(sys.executable).parent / "dbt.exe")
        if (Path(sys.executable).parent / "dbt.exe").is_file() else None
    )
    if dbt_exe is None:
        pytest.skip("dbt not installed in this venv; Jinja static checks above cover the macro/model")
    profiles = ROOT / "dbt/dataforge/profiles.example.yml"
    if not profiles.is_file():
        pytest.skip("dbt profiles.example.yml not present")
    env = {**os.environ, "DBT_PROFILES_DIR": str(profiles.parent)}
    result = subprocess.run(
        [dbt_exe, "parse", "--target", "offline",
         "--project-dir", str(ROOT / "dbt/dataforge"), "--profiles-dir", str(profiles.parent)],
        capture_output=True, text=True, timeout=300, env=env, cwd=str(ROOT),
    )
    assert result.returncode == 0, result.stdout[-2000:] + result.stderr[-2000:]
