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
import yaml
from jinja2 import Environment

from dataforge.warehouse.late_arriving import (
    DEFAULT_LOOKBACK_DAYS,
    LateArrivingEngine,
    LateEvent,
    OrderFactRow,
)

ROOT = Path(__file__).resolve().parents[1]
D = date(2025, 1, 6)  # Day D (original order_date)
MACRO_PATH = ROOT / "dbt/dataforge/macros/late_arriving_window.sql"
MODEL_PATH = ROOT / "dbt/dataforge/models/marts/commerce/fct_order_lifecycle_daily.sql"
EXCEPTIONS_PATH = ROOT / "dbt/dataforge/models/marts/commerce/fct_late_arrival_exceptions.sql"
SCHEMA_PATH = ROOT / "dbt/dataforge/models/marts/commerce/_m3_late_facts.yml"


def _ts(day: date, hour: int = 9) -> datetime:
    return datetime(day.year, day.month, day.day, hour)


def _row(order_id: str, line: str, day: date, gross: str, status: str = "delivered") -> OrderFactRow:
    return OrderFactRow(
        order_id=order_id,
        order_line_id=line,
        order_date=day,
        order_status=status,
        gross_amount=Decimal(gross),
        refund_amount=Decimal("0"),
        last_event_ts=_ts(day),
        last_source_lsn=1,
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


# Test 2: Day D+14 boundary refund succeeds and matches the full-refresh oracle.
def test_day14_boundary_refund_matches_full_refresh_oracle() -> None:
    engine = _engine()
    partial = LateEvent(
        order_id="ORD-B", order_line_id="B1",
        event_ts=_ts(D + timedelta(days=14)), source_lsn=14,
        event_kind="partial_refund", refund_amount=Decimal("30.00"),
    )
    full = LateEvent(
        order_id="ORD-C", order_line_id="C1",
        event_ts=_ts(D + timedelta(days=1) + timedelta(days=14)), source_lsn=15,
        event_kind="full_refund",
    )
    receipt = engine.apply_events([partial, full])

    assert receipt.partitions_touched == frozenset({D, D + timedelta(days=1)})
    row_b = engine.row("ORD-B", "B1")
    assert row_b.arrival_lag_days == 14
    assert row_b.refund_amount == Decimal("30.00")
    assert row_b.net_revenue == Decimal("50.00")
    assert engine.row("ORD-C", "C1").net_revenue == Decimal("0")
    oracle = LateArrivingEngine.full_refresh_oracle(_initial_rows(), [partial, full])
    assert engine.partitions() == oracle
    _assert_no_duplicates(engine)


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
        event_ts=_ts(D + timedelta(days=14)), source_lsn=14,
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


# Test 6: dbt SQL/macro static verification (Jinja render; dbt parse if present).
def _render_macro(variables: dict) -> str:
    macro = MACRO_PATH.read_text(encoding="utf-8")

    def _raise(message: str) -> None:
        raise AssertionError(message)

    module = Environment().from_string(macro).make_module({
        "var": lambda name, default=None: variables.get(name, default),
        "exceptions": SimpleNamespace(raise_compiler_error=_raise),
    })
    return str(module.late_arriving_partition_filter("order_date")).strip()


def test_macro_renders_bounded_window_and_backfill_modes() -> None:
    normal = _render_macro({})
    assert "date_sub(cast('2025-12-31' as date), interval 14 day)" in normal
    assert "order_date between" in normal

    custom = _render_macro({"late_arrival_lookback_days": 7})
    assert "interval 7 day" in custom

    backfill = _render_macro({"late_arrival_backfill_dates": "2025-01-06, 2025-01-20"})
    assert backfill == "order_date in (date '2025-01-06', date '2025-01-20')"

    with pytest.raises(AssertionError, match="canonical integer"):
        _render_macro({"late_arrival_lookback_days": "fourteen"})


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
            "province_id", "order_status", "gross_amount", "refund_amount",
            "net_revenue", "is_late_adjusted", "arrival_lag_days",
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
