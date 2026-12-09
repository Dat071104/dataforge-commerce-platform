"""Offline guards for the M6.2 BigQuery query templates and byte budget."""

from __future__ import annotations

import json
import re

import pytest

import labs.bq_perf_m6.runner as m6_runner
from labs.bq_perf_m6.queries import (
    TABLES,
    build_ctas_sql,
    build_query_specs,
    render_query_spec,
    validate_project_id,
)
from labs.bq_perf_m6.runner import (
    CUMULATIVE_BYTES_CAP,
    MAXIMUM_BYTES_BILLED,
    ByteLedger,
    _collect_dbt_invocation,
    _job_total_slot_ms,
    _parse_cli_timestamp,
    _query_config,
    run_guard_dbt,
)

PROJECT = "dataforge-test-123"


@pytest.mark.parametrize("variant", tuple(TABLES))
def test_ctas_templates_project_only_m6_and_preserve_all_rows(variant: str) -> None:
    table, sql = build_ctas_sql(PROJECT, variant)
    assert table == TABLES[variant]
    assert f"`{PROJECT}.m3_dev.fct_order_line`" in sql
    assert f"`{PROJECT}.m6_perf.{table}`" in sql
    assert "WHERE order_date BETWEEN DATE '2022-01-01' AND DATE '2026-12-31'" in sql
    assert not re.search(r"\bSELECT\s+\*", sql, flags=re.IGNORECASE)
    assert '"phase", "m6"' in sql
    if variant == "unpartitioned":
        assert "PARTITION BY" not in sql
        assert "CLUSTER BY" not in sql
    elif variant == "partitioned":
        assert "PARTITION BY order_date" in sql
        assert "CLUSTER BY" not in sql
    else:
        assert "PARTITION BY order_date" in sql
        assert "CLUSTER BY product_id, customer_id" in sql


def test_project_id_is_validated_before_sql_rendering() -> None:
    assert validate_project_id(PROJECT) == PROJECT
    with pytest.raises(ValueError, match="project identifier"):
        build_ctas_sql("bad-project; DROP SCHEMA", "unpartitioned")


def test_five_query_specs_are_column_projected_and_partition_bounded() -> None:
    sample = {
        "order_date": "2025-11-10",
        "product_id": "P002500",
        "order_item_id": "OI-SAMPLE-1",
    }
    specs = build_query_specs(PROJECT, TABLES["partitioned_clustered"], sample)
    assert len(specs) == 5
    assert {spec.name for spec in specs} == {
        "q1_point_lookup",
        "q2_date_range",
        "q3_cluster_filter",
        "q4_monthly_aggregate",
        "q5_dimension_join",
    }
    for spec in specs:
        sql = render_query_spec(PROJECT, TABLES["partitioned_clustered"], spec)
        assert "m6_perf.fct_order_line_part_clust" in sql
        assert "order_date" in sql
        assert not re.search(r"\bSELECT\s+\*", sql, flags=re.IGNORECASE)
    assert "order_item_id" in render_query_spec(
        PROJECT, TABLES["partitioned_clustered"], specs[0]
    )


def test_query_config_sets_phase_label_cache_off_and_20_gib_cap() -> None:
    config = _query_config(purpose="m6-2-query")
    assert config.use_query_cache is False
    assert config.maximum_bytes_billed == MAXIMUM_BYTES_BILLED
    assert config.labels == {
        "team": "dataforge",
        "phase": "m6",
        "purpose": "m6-2-query",
    }


def test_bytes_ledger_enforces_cumulative_cap_and_tracks_rows(tmp_path) -> None:
    ledger = ByteLedger(tmp_path)
    ledger.reserve(
        {
            "job_id": "m6p2_test_1",
            "purpose": "m6-2-query",
            "maximum_bytes_billed": MAXIMUM_BYTES_BILLED,
            "dry_run_bytes": 100,
        }
    )
    ledger.complete("m6p2_test_1", {"total_bytes_billed": 100, "total_slot_ms": 20})
    assert ledger.cumulative_billed_bytes == 100
    ledger.ensure_capacity(CUMULATIVE_BYTES_CAP - 100)
    with pytest.raises(RuntimeError, match="cap"):  # wrapped as BudgetPlanError
        ledger.ensure_capacity(CUMULATIVE_BYTES_CAP)
    ledger.fail("m6p2_failed_metadata", {"total_bytes_billed": 25, "total_slot_ms": 4})
    assert ledger.cumulative_billed_bytes == 125
    assert any(
        entry["job_id"] == "m6p2_failed_metadata" and entry["status"] == "FAILED"
        for entry in ledger.entries
    )


def test_bigquery_query_job_slot_metric_uses_client_property() -> None:
    class _Job:
        slot_millis = 987

    assert _job_total_slot_ms(_Job()) == 987


def test_bigquery_query_job_slot_metric_has_rest_fallback() -> None:
    class _Job:
        _properties = {"statistics": {"totalSlotMs": "321"}}

    assert _job_total_slot_ms(_Job()) == 321


def test_powershell_timestamp_round_trip_is_normalized_for_bigquery() -> None:
    value = _parse_cli_timestamp("2026-12-09T07:11:27.6961097Z")
    assert value.isoformat() == "2026-12-09T07:11:27.696109+00:00"


def test_dbt_guard_counts_unique_run_indices_and_rejects_completed_index(monkeypatch, tmp_path) -> None:
    private_dir = tmp_path / "private"
    private_dir.mkdir()
    (private_dir / "dry_run_plan.json").write_text(
        '{"dbt_full_refresh_dry_run_bytes": 100, "dbt_incremental_dry_run_bytes": 10}',
        encoding="utf-8",
    )
    duplicate = {"run_type": "full_refresh", "run_index": 1}
    (private_dir / "dbt_invocations.json").write_text(
        json.dumps([duplicate, duplicate]), encoding="utf-8"
    )
    monkeypatch.setattr(m6_runner, "PRIVATE_RUN_DIR", private_dir)
    monkeypatch.setattr(m6_runner, "_ledger", lambda: ByteLedger(private_dir / "ledger"))

    result = run_guard_dbt("full_refresh", 2)
    assert result["completed_runs"] == 1
    assert result["remaining_runs"] == 2
    assert result["projected_bytes_with_reserve"] == (
        2 * 100 + 3 * 10 + m6_runner.SAFETY_RESERVE_BYTES
    )
    with pytest.raises(RuntimeError, match="already captured"):
        run_guard_dbt("full_refresh", 1)


def test_dbt_collector_reuses_captured_run_without_another_metadata_job(monkeypatch, tmp_path) -> None:
    private_dir = tmp_path / "private"
    private_dir.mkdir()
    invocation = {
        "run_type": "incremental",
        "run_index": 1,
        "started_at_utc": "2026-12-09T07:32:48.1316425Z",
        "ended_at_utc": "2026-12-09T07:33:06.2297877Z",
        "jobs": [{"job_id": "captured-job"}],
    }
    (private_dir / "dbt_invocations.json").write_text(
        json.dumps([invocation]), encoding="utf-8"
    )
    monkeypatch.setattr(m6_runner, "PRIVATE_RUN_DIR", private_dir)
    monkeypatch.setattr(m6_runner, "_target_config", lambda: (PROJECT, "m6_perf"))
    monkeypatch.setattr(m6_runner, "_load_bigquery", lambda: (object(), None))
    monkeypatch.setattr(
        m6_runner,
        "_run_job",
        lambda *args, **kwargs: pytest.fail("idempotent replay must not submit another query"),
    )

    actual = _collect_dbt_invocation(
        object(),
        run_type="incremental",
        run_index=1,
        started_at_utc=invocation["started_at_utc"],
        ended_at_utc=invocation["ended_at_utc"],
    )
    assert actual == invocation
