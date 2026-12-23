"""Offline contracts for the M8 CI-only daily-DAG fixture boundaries."""

from __future__ import annotations

import pytest

from dataforge.soak.adapters import SoakBoundaryError
from dataforge.soak.m8_fixture import ci_fixture_mode_enabled
from dataforge.soak.m8_lineage import CI_FIXTURE_NAMESPACE, TASK_DATASETS, datasets_for_task


def test_ci_fixture_is_opt_in_and_requires_local_postgres_dsn() -> None:
    assert not ci_fixture_mode_enabled({})
    with pytest.raises(SoakBoundaryError, match="local PostgreSQL DSN"):
        ci_fixture_mode_enabled({"DATAFORGE_M8_CI_FIXTURE": "1"})


def test_ci_fixture_refuses_live_execution_mode_or_schedule() -> None:
    env = {
        "DATAFORGE_M8_CI_FIXTURE": "1",
        "DATAFORGE_M8_FIXTURE_PG_DSN": "dbname=fixture",
        "DATAFORGE_SOAK_EXECUTION_MODE": "authorized_vm",
    }
    with pytest.raises(SoakBoundaryError, match="authorized VM"):
        ci_fixture_mode_enabled(env)

    env["DATAFORGE_SOAK_EXECUTION_MODE"] = ""
    env["DATAFORGE_SOAK_LIVE_SCHEDULE"] = "enabled"
    with pytest.raises(SoakBoundaryError, match="live schedule"):
        ci_fixture_mode_enabled(env)


def test_lineage_map_covers_daily_dag_task_ids_and_has_nonempty_edges() -> None:
    assert set(TASK_DATASETS) == {
        "resolve_soak_run",
        "commerce_generator_daily",
        "commerce_pg16_load",
        "commerce_incremental_extract_bronze",
        "weather_cloud_run",
        "dbt_candidate_build",
        "dq_gates_enforce",
        "wap_publish",
        "write_run_metadata",
        "notify_soak_status",
    }
    assert datasets_for_task("dq_gates_shadow") == datasets_for_task("dq_gates_enforce")
    assert datasets_for_task("dbt_candidate_build").inputs == (
        "bronze_orders",
        "weather_daily",
    )
    assert datasets_for_task("wap_publish").outputs == ("mart_daily",)
    assert CI_FIXTURE_NAMESPACE == "urn:dataforge:m8:ci_fixture"
    assert all(edge.inputs or edge.outputs for edge in TASK_DATASETS.values())


def test_lineage_map_refuses_unknown_task() -> None:
    with pytest.raises(ValueError, match="unsupported M8 fixture task_id"):
        datasets_for_task("unreviewed_task")
