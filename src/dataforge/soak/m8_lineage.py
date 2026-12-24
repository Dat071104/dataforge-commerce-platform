"""Static, synthetic dataset map for the M8 CI lineage fixture."""

from __future__ import annotations

from dataclasses import dataclass

CI_FIXTURE_NAMESPACE = "urn:dataforge:m8:ci_fixture"


@dataclass(frozen=True)
class TaskDatasets:
    """Dataset edges emitted for one existing daily DAG task."""

    inputs: tuple[str, ...] = ()
    outputs: tuple[str, ...] = ()


TASK_DATASETS: dict[str, TaskDatasets] = {
    "resolve_soak_run": TaskDatasets(outputs=("run_spec",)),
    "commerce_generator_daily": TaskDatasets(outputs=("generated_orders",)),
    "commerce_pg16_load": TaskDatasets(
        inputs=("generated_orders",), outputs=("commerce_orders",)
    ),
    "commerce_incremental_extract_bronze": TaskDatasets(
        inputs=("commerce_orders",), outputs=("bronze_orders",)
    ),
    "weather_cloud_run": TaskDatasets(outputs=("weather_daily",)),
    "dbt_candidate_build": TaskDatasets(
        inputs=("bronze_orders", "weather_daily"), outputs=("candidate_daily",)
    ),
    "dq_gates_enforce": TaskDatasets(
        inputs=("candidate_daily",), outputs=("dq_results",)
    ),
    "wap_publish": TaskDatasets(inputs=("candidate_daily", "dq_results"), outputs=("mart_daily",)),
    "write_run_metadata": TaskDatasets(
        inputs=("mart_daily",), outputs=("run_metadata",)
    ),
    "notify_soak_status": TaskDatasets(inputs=("run_metadata",)),
}

# Preserve historical fixture replay compatibility without requiring an obsolete task in live DAG runs.
_LEGACY_TASK_DATASETS: dict[str, TaskDatasets] = {
    "dq_gates_shadow": TASK_DATASETS["dq_gates_enforce"],
}


def datasets_for_task(task_id: str) -> TaskDatasets:
    """Return known fixture edges, rejecting task IDs outside the daily graph."""
    if task_id in TASK_DATASETS:
        return TASK_DATASETS[task_id]
    if task_id in _LEGACY_TASK_DATASETS:
        return _LEGACY_TASK_DATASETS[task_id]
    raise ValueError(f"unsupported M8 fixture task_id: {task_id!r}")
