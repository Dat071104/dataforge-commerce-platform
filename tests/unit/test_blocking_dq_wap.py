"""Blocking DQ enforcement, WAP fail-closed publication, and clean DAG contracts."""

from __future__ import annotations

import importlib
import json
import sys
from copy import deepcopy
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from zoneinfo import ZoneInfo

import pytest
from google.cloud import bigquery

from dataforge.soak import dag_runtime
from dataforge.soak.adapters import (
    GateCheckOutcome,
    MockSoakBoundaries,
    SoakBoundaryError,
    classify_gate_verdicts,
)
from dataforge.soak.live import LiveSoakBoundaries
from tests.test_m5_live_boundary_fakes import _BigQueryFake, _FakeDbtRunner
from tests.test_m5_soak_live import _FakeStorageClient
from tests.test_m5_soak_skeleton import _install_airflow_sdk_stub

ROOT = Path(__file__).resolve().parents[2]
DAG_PATH = ROOT / "dags" / "dataforge_daily_platform.py"
PROJECT = "demo-project"
TOKEN = "m5token1"
BUCKET = f"{PROJECT}-dataforge-m5-{TOKEN}"
RETENTION = "2027-01-01T00:00:00Z"

ORDERS_SCHEMA = [
    bigquery.SchemaField("order_id", "STRING"),
    bigquery.SchemaField("customer_id", "STRING"),
    bigquery.SchemaField("order_date", "DATE"),
    bigquery.SchemaField("province_id", "STRING"),
    bigquery.SchemaField("status", "STRING"),
    bigquery.SchemaField("order_net_amount", "NUMERIC"),
    bigquery.SchemaField("is_deleted", "BOOL"),
    bigquery.SchemaField("change_seq", "INT64"),
    bigquery.SchemaField("source_updated_at", "TIMESTAMP"),
]
PAYMENTS_SCHEMA = [
    bigquery.SchemaField("payment_id", "STRING"),
    bigquery.SchemaField("order_id", "STRING"),
    bigquery.SchemaField("payment_date", "DATE"),
    bigquery.SchemaField("amount", "NUMERIC"),
    bigquery.SchemaField("status", "STRING"),
    bigquery.SchemaField("method", "STRING"),
    bigquery.SchemaField("is_deleted", "BOOL"),
    bigquery.SchemaField("change_seq", "INT64"),
]
WEATHER_SCHEMA = [
    bigquery.SchemaField("province_id", "STRING"),
    bigquery.SchemaField("observation_date", "DATE"),
    bigquery.SchemaField("business_date", "DATE"),
    bigquery.SchemaField("precipitation_mm", "FLOAT64"),
    bigquery.SchemaField("temp_max_c", "FLOAT64"),
    bigquery.SchemaField("source", "STRING"),
    bigquery.SchemaField("model", "STRING"),
    bigquery.SchemaField("request_id", "STRING"),
    bigquery.SchemaField("source_sha256", "STRING"),
    bigquery.SchemaField("manifest_uri", "STRING"),
    bigquery.SchemaField("manifest_generation", "INT64"),
    bigquery.SchemaField("landed_at", "TIMESTAMP"),
]
CANDIDATE_SCHEMA = [
    bigquery.SchemaField("order_date", "DATE"),
    bigquery.SchemaField("province_id", "STRING"),
    bigquery.SchemaField("order_count", "INT64"),
    bigquery.SchemaField("net_sales_vnd", "NUMERIC"),
    bigquery.SchemaField("observation_date", "DATE"),
    bigquery.SchemaField("precipitation_mm", "FLOAT64"),
    bigquery.SchemaField("temp_max_c", "FLOAT64"),
]
POINTER_SCHEMA = [
    bigquery.SchemaField("pointer_key", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("run_id", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("business_date", "DATE", mode="REQUIRED"),
    bigquery.SchemaField("content_hash", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("publication_version", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("candidate_table", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("published_at", "TIMESTAMP", mode="REQUIRED"),
]
ENFORCED_GATES = {
    "SAFETY_PROTECTED_DATASET",
    "SAFETY_TYPE_DRIFT",
    "SAFETY_CURSOR_CONFLICT",
    "SAFETY_EMPTY_SOURCE",
    "SAFETY_DUPLICATE_PK",
    "G0_RAW_SCHEMA_CONTRACT",
    "G2_MART_RECONCILIATION",
}


def _order_row(
    order_id: str = "OK-1",
    *,
    amount: str = "100000.00",
    change_seq: int = 1,
) -> dict[str, Any]:
    return {
        "order_id": order_id,
        "customer_id": "C1",
        "order_date": "2026-12-05",
        "province_id": "HCM",
        "status": "delivered",
        "order_net_amount": Decimal(amount),
        "is_deleted": False,
        "change_seq": change_seq,
        "source_updated_at": "2026-12-05T01:00:00Z",
    }


def _payment_row(
    payment_id: str = "P-1",
    *,
    order_id: str = "OK-1",
    amount: str = "100000.00",
    change_seq: int = 2,
) -> dict[str, Any]:
    return {
        "payment_id": payment_id,
        "order_id": order_id,
        "payment_date": "2026-12-05",
        "amount": Decimal(amount),
        "status": "success",
        "method": "card",
        "is_deleted": False,
        "change_seq": change_seq,
    }


def _weather_row() -> dict[str, Any]:
    return {
        "province_id": "HCM",
        "observation_date": "2026-12-05",
        "business_date": "2026-12-05",
        "precipitation_mm": 1.5,
        "temp_max_c": 29.0,
        "source": "open_meteo_era5",
        "model": "era5",
        "request_id": "req-1",
        "source_sha256": "a" * 64,
        "manifest_uri": f"gs://{BUCKET}/bronze/weather/x.parquet",
        "manifest_generation": 1,
        "landed_at": "2026-12-05T02:00:00Z",
    }


def _candidate_row(
    *,
    order_count: int = 1,
    net_sales: str = "100000.00",
) -> dict[str, Any]:
    return {
        "order_date": "2026-12-05",
        "province_id": "HCM",
        "order_count": order_count,
        "net_sales_vnd": Decimal(net_sales),
        "observation_date": "2026-12-05",
        "precipitation_mm": 1.5,
        "temp_max_c": 29.0,
    }


def _boundaries(bq: _BigQueryFake, storage: _FakeStorageClient) -> LiveSoakBoundaries:
    return LiveSoakBoundaries(
        project_id=PROJECT,
        run_token=TOKEN,
        bucket_name=BUCKET,
        r_timestamp=RETENTION,
        soak_start_date="2026-12-05",
        storage_client=storage,
        bigquery_client=bq,
    )


def _seed_prior_good_pointer(
    bq: _BigQueryFake,
) -> tuple[str, str, dict[str, Any], list[dict[str, Any]]]:
    pointer_table = f"{PROJECT}.m_soak_marts.wap_publication_pointer"
    consumer_mart = f"{PROJECT}.m_soak_marts.mart_soak_commerce_weather_daily"
    prior_pointer = {
        "pointer_key": "m_soak_marts",
        "run_id": "prior-good-run",
        "business_date": "2026-12-04",
        "content_hash": "1" * 64,
        "publication_version": "v" + ("1" * 24),
        "candidate_table": f"{PROJECT}.m_soak_marts.candidate_{'1' * 24}",
        "published_at": "2026-12-05T02:30:00Z",
    }
    prior_consumer_rows = [
        {
            "order_date": "2026-12-04",
            "province_id": "HCM",
            "order_count": 10,
            "net_sales_vnd": Decimal("1000.00"),
            "observation_date": "2026-12-04",
            "precipitation_mm": 0.5,
            "temp_max_c": 31.0,
        }
    ]
    bq.add_table(pointer_table, POINTER_SCHEMA, [dict(prior_pointer)])
    bq.pointer = dict(prior_pointer)
    bq.add_table(consumer_mart, CANDIDATE_SCHEMA, deepcopy(prior_consumer_rows))
    return pointer_table, consumer_mart, prior_pointer, prior_consumer_rows


def _seed_source_tables(
    bq: _BigQueryFake,
    *,
    orders_schema: list[Any] | None = None,
    orders_rows: list[dict[str, Any]] | None = None,
    candidate_rows: list[dict[str, Any]] | None = None,
    committed_seq: int = 2,
) -> str:
    orders_table = f"{PROJECT}.m_soak_raw.commerce_orders"
    payments_table = f"{PROJECT}.m_soak_raw.commerce_payment_events"
    weather_table = f"{PROJECT}.m_soak_raw.weather_landing"
    checkpoint_table = f"{PROJECT}.m_soak_dq.commerce_checkpoints"
    candidate_table = f"{PROJECT}.m_soak_marts.candidate_{'c' * 24}"
    bq.add_table(
        orders_table,
        orders_schema if orders_schema is not None else ORDERS_SCHEMA,
        deepcopy(orders_rows) if orders_rows is not None else [_order_row()],
    )
    bq.add_table(payments_table, PAYMENTS_SCHEMA, [_payment_row(change_seq=committed_seq)])
    bq.add_table(weather_table, WEATHER_SCHEMA, [_weather_row()])
    bq.add_table(
        checkpoint_table,
        [bigquery.SchemaField("committed_seq", "INT64")],
        [{"committed_seq": committed_seq}],
    )
    bq.checkpoint = committed_seq
    bq.add_table(
        candidate_table,
        CANDIDATE_SCHEMA,
        deepcopy(candidate_rows) if candidate_rows is not None else [_candidate_row()],
    )
    return candidate_table


def _spec(run_id: str, *, dq_mode: str | None = "enforce") -> dict[str, Any]:
    spec: dict[str, Any] = {
        "run_id": run_id,
        "dag_run_id": "scheduled__2026-12-06T02:00:00",
        "logical_date": "2026-12-06",
        "business_date": "2026-12-05",
        "dry_run": False,
    }
    if dq_mode is not None:
        spec["dq_mode"] = dq_mode
    return spec


def _dbt_build(
    candidate_table: str,
    consumer_mart: str,
    *,
    expected_orders: int = 1,
    actual_orders: int = 1,
    expected_weather: int = 1,
    actual_weather: int = 1,
) -> dict[str, Any]:
    return {
        "candidate_table": candidate_table,
        "cand_mart_table": f"{PROJECT}.m_soak_marts.cand_mart_soak_commerce_weather_daily",
        "mart_table": consumer_mart,
        "expected_controls": {
            "commerce_orders": expected_orders,
            "weather_rows": expected_weather,
        },
        "actual_controls": {
            "commerce_orders": actual_orders,
            "weather_rows": actual_weather,
        },
        "layer_counts": {"raw": 2, "core": 2, "marts": 1, "dq": 1},
        "job_ids": [],
        "billed_bytes": 0,
        "slot_ms": 0,
        "content_hash": "c" * 64,
    }


def _quarantine_objects(storage: _FakeStorageClient, run_id: str) -> list[str]:
    prefix = f"quarantine/{run_id}/gate_failure_"
    return [
        name
        for name in storage.bucket(BUCKET).objects
        if name.startswith(prefix) and name.endswith(".json")
    ]


def _dq_row(bq: _BigQueryFake, check_id: str) -> dict[str, Any]:
    rows = bq.rows[f"{PROJECT}.m_soak_dq.dq_results"]
    return next(row for row in rows if row["check_id"] == check_id)


def _assert_publish_blocked_without_side_effects(
    boundaries: LiveSoakBoundaries,
    bq: _BigQueryFake,
    spec: dict[str, Any],
    gated: dict[str, Any],
    prior_pointer: dict[str, Any],
    consumer_mart: str,
    prior_consumer_rows: list[dict[str, Any]],
) -> None:
    write_count = len(bq.write_log)
    with pytest.raises(SoakBoundaryError, match="WAP publication aborted"):
        boundaries.publish_wap(spec, gated)
    assert bq.write_log[write_count:] == []
    assert bq.pointer == prior_pointer
    assert bq.rows[consumer_mart] == prior_consumer_rows


@pytest.mark.parametrize("dq_mode", ["warn", "enforce", "block"])
def test_p1_failure_blocks_publication_in_every_mode(dq_mode: str) -> None:
    verdict = classify_gate_verdicts(
        [
            GateCheckOutcome("G2_MART_RECONCILIATION", False, "ENFORCED_SAFETY"),
            GateCheckOutcome("G1_COMMERCE_CONTROLS", True, "SHADOW_ADVISORY"),
        ],
        dq_mode=dq_mode,
    )

    assert verdict["enforced_safety_verdict"] == "FAIL"
    assert verdict["shadow_dq_verdict"] == "PASS"
    assert verdict["publication_blocked"] is True


@pytest.mark.parametrize(
    ("dq_mode", "blocked"), [("warn", False), ("enforce", False), ("block", True)]
)
def test_p2_failure_blocks_publication_only_in_block_mode(dq_mode: str, blocked: bool) -> None:
    verdict = classify_gate_verdicts(
        [
            GateCheckOutcome("G2_MART_RECONCILIATION", True, "ENFORCED_SAFETY"),
            GateCheckOutcome("G1_COMMERCE_CONTROLS", False, "SHADOW_ADVISORY"),
        ],
        dq_mode=dq_mode,
    )

    assert verdict["enforced_safety_verdict"] == "PASS"
    assert verdict["shadow_dq_verdict"] == "WARN"
    assert verdict["shadow_failures"] == ["G1_COMMERCE_CONTROLS"]
    assert verdict["publication_blocked"] is blocked


@pytest.mark.parametrize(("dq_mode", "blocked"), [(None, False), ("block", True)])
def test_live_p2_only_failure_warns_by_default_and_quarantines_in_block_mode(
    dq_mode: str | None, blocked: bool
) -> None:
    storage = _FakeStorageClient()
    bq = _BigQueryFake(PROJECT)
    _, consumer_mart, prior_pointer, prior_consumer_rows = _seed_prior_good_pointer(bq)
    candidate_table = _seed_source_tables(bq)
    boundaries = _boundaries(bq, storage)
    spec = _spec("p2-only-run-001", dq_mode=dq_mode)

    gated = boundaries.evaluate_dq_gates(
        spec,
        _dbt_build(candidate_table, consumer_mart, expected_orders=2, actual_orders=1),
    )

    p2_row = _dq_row(bq, "G1_COMMERCE_CONTROLS")
    assert (p2_row["severity"], p2_row["status"]) == ("P2", "WARN")
    assert gated["enforced_safety_verdict"] == "PASS"
    assert gated["shadow_dq_verdict"] == "WARN"
    assert gated["publication_blocked"] is blocked
    assert len(_quarantine_objects(storage, spec["run_id"])) == int(blocked)
    if blocked:
        _assert_publish_blocked_without_side_effects(
            boundaries, bq, spec, gated, prior_pointer, consumer_mart, prior_consumer_rows
        )
    else:
        assert boundaries.publish_wap(spec, gated)["wap_action"] == "PUBLISHED"
        assert bq.pointer is not None
        assert bq.pointer["run_id"] == spec["run_id"]


def test_dirty_net_sales_reconciliation_blocks_wap_and_preserves_pointer() -> None:
    storage = _FakeStorageClient()
    bq = _BigQueryFake(PROJECT)
    _, consumer_mart, prior_pointer, prior_consumer_rows = _seed_prior_good_pointer(bq)
    candidate_table = _seed_source_tables(
        bq,
        orders_rows=[_order_row(amount="100000.00")],
        candidate_rows=[_candidate_row(net_sales="99999.99")],
    )
    boundaries = _boundaries(bq, storage)
    spec = _spec("dirty-g2-run-001", dq_mode="enforce")

    gated = boundaries.evaluate_dq_gates(spec, _dbt_build(candidate_table, consumer_mart))

    assert gated["stage"] == "dq_gates_enforce"
    assert gated["gate_verdicts"]["G2_MART_RECONCILIATION"] == "FAIL"
    assert gated["enforced_safety_verdict"] == "FAIL"
    assert gated["publication_blocked"] is True
    g2_row = _dq_row(bq, "G2_MART_RECONCILIATION")
    assert g2_row["severity"] == "P1"
    assert g2_row["status"] == "FAIL"
    quarantined = _quarantine_objects(storage, spec["run_id"])
    assert len(quarantined) == 1
    document = json.loads(storage.bucket(BUCKET).objects[quarantined[0]]["payload"])
    assert document["run_id"] == spec["run_id"]
    assert document["verdicts"]["publication_blocked"] is True
    _assert_publish_blocked_without_side_effects(
        boundaries, bq, spec, gated, prior_pointer, consumer_mart, prior_consumer_rows
    )


def test_duplicate_primary_key_blocks_wap_and_preserves_pointer() -> None:
    storage = _FakeStorageClient()
    bq = _BigQueryFake(PROJECT)
    _, consumer_mart, prior_pointer, prior_consumer_rows = _seed_prior_good_pointer(bq)
    duplicate_orders = [
        _order_row("DUP-1", amount="500.00", change_seq=1),
        _order_row("DUP-1", amount="500.00", change_seq=2),
    ]
    candidate_table = _seed_source_tables(
        bq,
        orders_rows=duplicate_orders,
        candidate_rows=[
            _candidate_row(order_count=1, net_sales="500.00"),
            _candidate_row(order_count=1, net_sales="500.00"),
        ],
    )
    boundaries = _boundaries(bq, storage)
    spec = _spec("duplicate-pk-run-001", dq_mode="enforce")

    gated = boundaries.evaluate_dq_gates(
        spec,
        _dbt_build(
            candidate_table,
            consumer_mart,
            expected_orders=2,
            actual_orders=2,
        ),
    )

    assert gated["gate_verdicts"]["SAFETY_DUPLICATE_PK"] == "FAIL"
    assert gated["gate_verdicts"]["G2_MART_RECONCILIATION"] == "PASS"
    assert gated["enforced_safety_verdict"] == "FAIL"
    assert gated["publication_blocked"] is True
    dup_row = _dq_row(bq, "SAFETY_DUPLICATE_PK")
    assert dup_row["severity"] == "P1"
    assert dup_row["status"] == "FAIL"
    assert dup_row["failing_rows"] == 2
    assert _dq_row(bq, "G2_MART_RECONCILIATION")["failing_rows"] == 0
    assert len(_quarantine_objects(storage, spec["run_id"])) == 1
    _assert_publish_blocked_without_side_effects(
        boundaries, bq, spec, gated, prior_pointer, consumer_mart, prior_consumer_rows
    )


def test_raw_schema_contract_drift_blocks_wap_and_preserves_pointer() -> None:
    storage = _FakeStorageClient()
    bq = _BigQueryFake(PROJECT)
    _, consumer_mart, prior_pointer, prior_consumer_rows = _seed_prior_good_pointer(bq)
    drifted_schema = [
        field for field in ORDERS_SCHEMA if field.name != "source_updated_at"
    ]
    candidate_table = _seed_source_tables(bq, orders_schema=drifted_schema)
    boundaries = _boundaries(bq, storage)
    spec = _spec("schema-drift-run-001", dq_mode="enforce")

    gated = boundaries.evaluate_dq_gates(spec, _dbt_build(candidate_table, consumer_mart))

    assert gated["gate_verdicts"]["G0_RAW_SCHEMA_CONTRACT"] == "FAIL"
    assert gated["gate_verdicts"]["SAFETY_TYPE_DRIFT"] == "FAIL"
    assert gated["publication_blocked"] is True
    g0_row = _dq_row(bq, "G0_RAW_SCHEMA_CONTRACT")
    assert g0_row["severity"] == "P1"
    assert g0_row["status"] == "FAIL"
    assert len(_quarantine_objects(storage, spec["run_id"])) == 1
    _assert_publish_blocked_without_side_effects(
        boundaries, bq, spec, gated, prior_pointer, consumer_mart, prior_consumer_rows
    )


def test_clean_run_with_default_enforce_mode_passes_all_safety_gates_and_publishes() -> None:
    storage = _FakeStorageClient()
    bq = _BigQueryFake(PROJECT)
    pointer_table, consumer_mart, _, _ = _seed_prior_good_pointer(bq)
    candidate_table = _seed_source_tables(bq)
    boundaries = _boundaries(bq, storage)
    spec = _spec("clean-run-001", dq_mode=None)

    gated = boundaries.evaluate_dq_gates(spec, _dbt_build(candidate_table, consumer_mart))

    assert gated["enforced_safety_verdict"] == "PASS"
    assert gated["shadow_dq_verdict"] == "PASS"
    assert gated["publication_blocked"] is False
    assert set(gated["gate_verdicts"]) >= ENFORCED_GATES
    assert all(gated["gate_verdicts"][gate] == "PASS" for gate in ENFORCED_GATES)
    dq_rows = bq.rows[f"{PROJECT}.m_soak_dq.dq_results"]
    enforced_rows = [row for row in dq_rows if row["check_id"] in ENFORCED_GATES]
    assert len(enforced_rows) == 7
    assert all(row["severity"] == "P1" for row in enforced_rows)
    assert all(row["status"] == "PASS" for row in enforced_rows)
    assert _quarantine_objects(storage, "clean-run-001") == []

    published = boundaries.publish_wap(spec, gated)

    assert published["stage"] == "wap_publish"
    assert published["wap_action"] == "PUBLISHED"
    assert published["published"] is True
    assert bq.pointer is not None
    assert bq.pointer["run_id"] == spec["run_id"]
    assert bq.pointer["content_hash"] == gated["content_hash"]
    assert bq.pointer["candidate_table"] == candidate_table
    assert ("tx_merge:pointer", pointer_table) in bq.write_log
    assert bq.rows[consumer_mart] == bq.rows[candidate_table]


def test_dag_is_clean_under_150_lines_defaults_enforce_and_propagates_ds(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    source = DAG_PATH.read_text(encoding="utf-8")
    assert len(source.splitlines()) < 150
    assert "dq_gates_shadow" not in source
    assert "MockSoakBoundaries" not in source
    assert "CIFixtureSoakBoundaries" not in source
    assert "DEFAULT_SOAK_START_DATE" not in source
    assert 'task_id="dq_gates_enforce"' in source
    assert 'Param("enforce"' in source

    monkeypatch.setenv("DATAFORGE_SOAK_START_DATE", "2026-12-05")
    monkeypatch.delenv("DATAFORGE_DAG_START_DATE", raising=False)
    captured = _install_airflow_sdk_stub(monkeypatch)
    sys.modules.pop("dags.dataforge_daily_platform", None)
    importlib.import_module("dags.dataforge_daily_platform")

    dag_kwargs = captured["dag_kwargs"]
    assert dag_kwargs["params"]["dq_mode"] == (
        "Param",
        "enforce",
        {"type": "string", "enum": ["enforce", "warn", "block"]},
    )
    assert "dry_run" not in dag_kwargs["params"]
    assert dag_kwargs["default_args"]["owner"] == "dataforge-platform"
    assert dag_kwargs["tags"] == ["dataforge", "commerce", "daily", "wap"]
    assert "dq_gates_enforce" in captured["tasks"]

    context = {
        "dag_run": SimpleNamespace(
            run_id="scheduled__2026-12-05T02:00:00",
            run_type="scheduled",
            conf={"dry_run": True},
        ),
        "logical_date": datetime(2026, 12, 5, 9, 0, tzinfo=ZoneInfo("Asia/Ho_Chi_Minh")),
        "params": {"dq_mode": "enforce"},
    }
    monkeypatch.setattr(dag_runtime, "get_current_context", lambda: context)
    spec = captured["tasks"]["resolve_soak_run"].fn()
    assert spec["logical_date"] == "2026-12-05"
    assert spec["ds"] == "2026-12-05"
    assert spec["dbt_vars"] == {"ds": "2026-12-05"}
    assert spec["run_envelope"]["dbt_vars"] == {"ds": "2026-12-05"}
    assert spec["dq_mode"] == "enforce"


def test_live_dbt_build_forwards_envelope_ds_and_fails_closed_when_missing(
    tmp_path: Path,
) -> None:
    storage = _FakeStorageClient()
    bq = _BigQueryFake(PROJECT)
    _seed_source_tables(bq)
    dbt_runner = _FakeDbtRunner(bq, PROJECT)
    boundaries = LiveSoakBoundaries(
        project_id=PROJECT,
        run_token=TOKEN,
        bucket_name=BUCKET,
        r_timestamp=RETENTION,
        soak_start_date="2026-12-05",
        dbt_project_dir=tmp_path / "dbt",
        dbt_profiles_dir=tmp_path / "profiles",
        storage_client=storage,
        bigquery_client=bq,
        dbt_runner=dbt_runner,
    )
    spec = {
        "run_id": "ds-forward-run-001",
        "dag_run_id": "scheduled__2026-12-06T02:00:00",
        "logical_date": "2026-12-06",
        "business_date": "2026-12-05",
        "dry_run": False,
        "head_sha": "a" * 40,
        "image_digest": "sha256:" + "b" * 64,
        "run_envelope": {
            "dry_run": False,
            "logical_date": "2026-12-06",
            "dbt_vars": {"ds": "2026-12-06"},
        },
    }
    upstreams = [
        {
            "stage": "commerce_incremental_extract_bronze",
            "rows_extracted": 1,
            "expected_controls": {"commerce_orders": 1, "weather_rows": 1},
        },
        {
            "stage": "weather_cloud_run",
            "weather_rows": 1,
            "expected_controls": {"weather_rows": 1},
        },
    ]

    built = boundaries.run_dbt_soak_candidate(spec, upstreams)

    assert built["stage"] == "dbt_candidate_build"
    expected_vars = {"ds": "2026-12-06", "soak_t0_date": "2026-12-05"}
    assert dbt_runner.build_vars == [expected_vars]
    build_cmd = dbt_runner.commands[0]
    assert build_cmd[1] == "build"
    assert build_cmd[build_cmd.index("--target") + 1] == "soak"
    assert json.loads(build_cmd[build_cmd.index("--vars") + 1]) == expected_vars
    commands_before_missing = len(dbt_runner.commands)
    with pytest.raises(ValueError, match="requires ds or logical_date"):
        boundaries.run_dbt_soak_candidate(
            {
                "run_id": "missing-ds-run",
                "business_date": "2026-12-05",
                "dry_run": False,
                "run_envelope": {"dry_run": False},
            },
            upstreams,
        )
    assert len(dbt_runner.commands) == commands_before_missing


def test_evaluate_dq_unwraps_envelope_mode_and_marks_shadow_warnings() -> None:
    storage = _FakeStorageClient()
    bq = _BigQueryFake(PROJECT)
    _, consumer_mart, _, _ = _seed_prior_good_pointer(bq)
    candidate_table = _seed_source_tables(bq)
    boundaries = _boundaries(bq, storage)
    spec = _spec("shadow-warn-run-001", dq_mode=None)
    spec["run_envelope"] = {"dq_mode": "warn"}
    dbt_build = _dbt_build(
        candidate_table,
        consumer_mart,
        expected_orders=2,
        actual_orders=1,
    )

    warned = boundaries.evaluate_dq_gates(spec, dbt_build)

    assert warned["gate_verdicts"]["G1_COMMERCE_CONTROLS"] == "WARN"
    assert warned["gate_verdicts"]["G2_MART_RECONCILIATION"] == "PASS"
    assert warned["shadow_dq_verdict"] == "WARN"
    assert warned["publication_blocked"] is False
    assert _dq_row(bq, "G1_COMMERCE_CONTROLS")["status"] == "WARN"
    assert _dq_row(bq, "G1_COMMERCE_CONTROLS")["severity"] == "P2"
    assert _dq_row(bq, "G1_COMMERCE_CONTROLS")["failing_rows"] == 1
    assert _quarantine_objects(storage, spec["run_id"]) == []

    spec["run_envelope"] = {"dq_mode": "enforce"}
    enforced = boundaries.evaluate_dq_gates(spec, dbt_build)
    assert enforced["gate_verdicts"]["G1_COMMERCE_CONTROLS"] == "WARN"
    assert enforced["publication_blocked"] is False
    assert _quarantine_objects(storage, spec["run_id"]) == []

    spec["run_envelope"] = {"dq_mode": "block"}
    blocked = boundaries.evaluate_dq_gates(spec, dbt_build)
    assert blocked["gate_verdicts"]["G1_COMMERCE_CONTROLS"] == "WARN"
    assert blocked["publication_blocked"] is True
    assert len(_quarantine_objects(storage, spec["run_id"])) == 1


def test_get_runtime_boundaries_fails_closed_without_explicit_dry_run(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    guard_calls: list[bool] = []

    def _forbid_live() -> object:
        guard_calls.append(True)
        raise SoakBoundaryError("live boundary guard")

    monkeypatch.setattr(dag_runtime, "require_authorized_live_boundaries", _forbid_live)
    for payload in ({}, None, {"dry_run": False}, {"dry_run": 0}, {"dry_run": "true"}):
        with pytest.raises(SoakBoundaryError, match="live boundary guard"):
            dag_runtime.get_runtime_boundaries(payload)
    assert len(guard_calls) == 5
    assert isinstance(
        dag_runtime.get_runtime_boundaries({"dry_run": True}), MockSoakBoundaries
    )


def test_get_runtime_boundaries_missing_dry_run_hits_live_guard(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("DATAFORGE_SOAK_EXECUTION_MODE", raising=False)
    monkeypatch.delenv("DATAFORGE_M8_CI_FIXTURE", raising=False)
    for payload in ({}, None, {"dry_run": False}):
        with pytest.raises(NotImplementedError, match="authorized_vm"):
            dag_runtime.get_runtime_boundaries(payload)
