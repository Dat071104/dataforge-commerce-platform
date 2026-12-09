"""Offline guards for the M6.2 BigQuery query templates and byte budget."""

from __future__ import annotations

import json
import re
from datetime import UTC, datetime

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
    _build_final_results,
    _collect_dbt_invocation,
    _job_total_slot_ms,
    _parse_cli_timestamp,
    _query_config,
    _run_job,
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


def test_dbt_model_declares_partition_cluster_and_bounded_incremental_window() -> None:
    model_path = m6_runner.ROOT / "labs" / "bq_perf_dbt" / "models" / "fct_order_line_m6_dbt.sql"
    model = model_path.read_text(encoding="utf-8")

    assert re.search(r"materialized\s*=\s*'incremental'", model)
    assert re.search(r"incremental_strategy\s*=\s*'insert_overwrite'", model)
    assert re.search(r"'field'\s*:\s*'order_date'", model)
    assert re.search(r"cluster_by\s*=\s*\[\s*'product_id'\s*,\s*'customer_id'\s*\]", model)
    incremental_branch = re.search(
        r"\{% if is_incremental\(\) %\}(.*?)\{% else %\}", model, flags=re.DOTALL
    )
    assert incremental_branch is not None
    assert "m6_window_start" in incremental_branch.group(1)
    assert "m6_window_end" in incremental_branch.group(1)
    assert (
        "where order_date between date('{{ m6_window_start }}') "
        "and date('{{ m6_window_end }}')"
    ) in incremental_branch.group(1)
    assert "var('m6_window_start', '2025-12-29')" in model
    assert "var('m6_window_end', '2025-12-31')" in model
    assert "var('m6_full_refresh_start', '2022-01-01')" in model
    assert "var('m6_full_refresh_end', '2026-12-31')" in model
    full_refresh_branch = re.search(
        r"\{% else %\}(.*?)\{% endif %\}", model, flags=re.DOTALL
    )
    assert full_refresh_branch is not None
    assert (
        "where order_date between date('{{ m6_full_refresh_start }}') "
        "and date('{{ m6_full_refresh_end }}')"
    ) in full_refresh_branch.group(1)


def _seed_final_results_inputs(tmp_path, run_count: int) -> tuple[dict, dict]:
    private_dir = tmp_path / "private"
    evidence_dir = tmp_path / "evidence"
    private_dir.mkdir(parents=True)
    evidence_dir.mkdir(parents=True)

    runs = [
        {
            "job_id": f"query-{index}",
            "variant": "unpartitioned",
            "query": "q1",
            "repetition": index,
        }
        for index in range(1, run_count + 1)
    ]
    (private_dir / "query_runs_work.json").write_text(
        json.dumps({"runs": runs}), encoding="utf-8"
    )
    (private_dir / "ctas_results.json").write_text("{}", encoding="utf-8")
    (private_dir / "point_lookup_sample.json").write_text(
        json.dumps({"job_id": "sample", "dry_run_bytes": 10, "result_row_count": 1}),
        encoding="utf-8",
    )
    variants = {variant: {} for variant in TABLES}
    variants["unpartitioned"] = {"q1": {"dry_run_bytes": 9}}
    (private_dir / "dry_run_plan.json").write_text(
        json.dumps({"variants": variants}), encoding="utf-8"
    )
    (evidence_dir / "m6_2_preflight.json").write_text(
        json.dumps(
            {
                "location": "us-central1",
                "source_tables": {
                    "fct_order_line": {
                        "row_count": 3,
                        "logical_bytes": 30,
                        "columns": [],
                    }
                },
            }
        ),
        encoding="utf-8",
    )
    jobs = [
        {
            "job_id": f"query-{index}",
            "total_bytes_processed": index * 10,
            "total_bytes_billed": index * 10,
            "total_slot_ms": index,
            "elapsed_ms": index * 100,
            "labels": [],
        }
        for index in range(1, run_count + 1)
    ]
    return {"private_dir": private_dir, "evidence_dir": evidence_dir}, {
        "jobs": jobs,
        "cumulative_bytes_billed": sum(job["total_bytes_billed"] for job in jobs),
    }


def test_build_final_results_uses_median_max_p95_and_requires_three_runs(
    monkeypatch, tmp_path
) -> None:
    paths, job_stats = _seed_final_results_inputs(tmp_path, run_count=3)
    monkeypatch.setattr(m6_runner, "PRIVATE_RUN_DIR", paths["private_dir"])
    monkeypatch.setattr(m6_runner, "PUBLIC_EVIDENCE_DIR", paths["evidence_dir"])
    monkeypatch.setattr(m6_runner, "_ledger", lambda: ByteLedger(tmp_path / "ledger"))

    results = _build_final_results(job_stats)

    summary = results["queries"][0]
    assert summary["n"] == 3
    assert summary["median_bytes_billed"] == 20
    assert summary["p95_bytes_billed"] == 30
    assert summary["median_slot_ms"] == 2
    assert summary["p95_slot_ms"] == 3
    assert summary["median_elapsed_ms"] == 200
    assert summary["p95_elapsed_ms"] == 300

    short_paths, short_job_stats = _seed_final_results_inputs(tmp_path / "short", run_count=2)
    monkeypatch.setattr(m6_runner, "PRIVATE_RUN_DIR", short_paths["private_dir"])
    monkeypatch.setattr(m6_runner, "PUBLIC_EVIDENCE_DIR", short_paths["evidence_dir"])
    with pytest.raises(RuntimeError, match="expected 3 query runs"):
        _build_final_results(short_job_stats)


@pytest.mark.parametrize(
    ("hour", "minute", "second", "blocked"),
    [
        (1, 54, 59, False),
        (1, 55, 0, True),
        (3, 14, 59, True),
        (3, 15, 0, False),
    ],
)
def test_bigquery_soak_window_guard_boundaries(hour, minute, second, blocked) -> None:
    now = datetime(2026, 12, 9, hour, minute, second, tzinfo=UTC)
    if blocked:
        with pytest.raises(RuntimeError, match="01:55-03:15 UTC"):
            m6_runner._assert_outside_bigquery_soak_window(now)
    else:
        m6_runner._assert_outside_bigquery_soak_window(now)


def test_run_job_refuses_submission_during_soak_window(monkeypatch, tmp_path) -> None:
    check_window = m6_runner._assert_outside_bigquery_soak_window

    def blocked_guard() -> None:
        check_window(datetime(2026, 12, 9, 2, 30, tzinfo=UTC))

    monkeypatch.setattr(m6_runner, "_assert_outside_bigquery_soak_window", blocked_guard)
    monkeypatch.setattr(
        m6_runner,
        "_load_bigquery",
        lambda: pytest.fail("soak guard must run before any BigQuery client access"),
    )
    with pytest.raises(RuntimeError, match="01:55-03:15 UTC"):
        _run_job(
            object(),
            ByteLedger(tmp_path / "ledger"),
            job_id="must-not-submit",
            purpose="m6-2-query",
            sql="SELECT 1",
        )
