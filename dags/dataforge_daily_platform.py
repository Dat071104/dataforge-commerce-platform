"""Daily DataForge warehouse pipeline DAG (Airflow 3.4.0 TaskFlow)."""

from __future__ import annotations

from datetime import timedelta
from typing import Any

from airflow.sdk import Param, dag, task
from airflow.timetables.trigger import CronTriggerTimetable

from dataforge.soak import dag_runtime
from dataforge.soak.platform import DOMAINS, resolve_domain_stage_tasks

DAG_ID = "dataforge_daily_platform"
TIMEZONE = "Asia/Ho_Chi_Minh"


@dag(
    dag_id=DAG_ID,
    description="Daily DataForge warehouse pipeline across commerce and weather domains.",
    schedule=CronTriggerTimetable("0 9 * * *", timezone=TIMEZONE),
    start_date=dag_runtime.resolve_dag_start_date(),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=2,
    dagrun_timeout=timedelta(hours=2),
    deadline=dag_runtime.resolve_dag_deadline_alert(),
    is_paused_upon_creation=True,
    params={
        "dq_mode": Param("enforce", type="string", enum=["enforce", "warn", "block"]),
        "is_recovery": Param(False, type="boolean"),
        "recovery_business_date": Param(None, type=["null", "string"]),
        "allow_off_slo_diagnostic": Param(False, type="boolean"),
    },
    default_args={
        "owner": "dataforge-platform",
        "depends_on_past": False,
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
        "execution_timeout": timedelta(minutes=20),
        "on_failure_callback": dag_runtime.local_soak_failure_log,
    },
    tags=["dataforge", "commerce", "daily", "wap"],
)
def dataforge_daily_platform() -> None:
    domain_tasks = resolve_domain_stage_tasks(DOMAINS)

    @task(task_id="resolve_soak_run", retries=0, execution_timeout=timedelta(minutes=5))
    def resolve_soak_run() -> dict[str, Any]:
        return dag_runtime.build_daily_run_envelope()

    run_spec = resolve_soak_run()
    domain_outputs: list[dict[str, Any]] = []
    for domain in DOMAINS:
        previous = run_spec
        for task_id in domain_tasks[domain]:
            task_kwargs: dict[str, Any] = {
                "task_id": task_id,
                "execution_timeout": timedelta(minutes=20),
            }
            if task_id == "weather_cloud_run":
                task_kwargs["pool"] = "cloud_run_submissions"

            @task(**task_kwargs)
            def domain_stage(
                upstream_payload: dict[str, Any], _stage: str = task_id
            ) -> dict[str, Any]:
                return dag_runtime.dispatch_domain_stage(_stage, upstream_payload)

            previous = domain_stage(previous)
        domain_outputs.append(previous)

    @task(task_id="dbt_candidate_build", execution_timeout=timedelta(minutes=25))
    def dbt_candidate_build(
        spec_payload: dict[str, Any], upstream: list[dict[str, Any]]
    ) -> dict[str, Any]:
        return dag_runtime.get_runtime_boundaries(spec_payload).run_dbt_soak_candidate(
            spec_payload, upstream
        )

    @task(task_id="dq_gates_enforce", execution_timeout=timedelta(minutes=10))
    def dq_gates_enforce(build_result: dict[str, Any]) -> dict[str, Any]:
        boundaries = dag_runtime.get_runtime_boundaries(build_result)
        return boundaries.evaluate_dq_gates(build_result, build_result)

    @task(task_id="wap_publish", retries=0, execution_timeout=timedelta(minutes=10))
    def wap_publish(gate_result: dict[str, Any]) -> dict[str, Any]:
        boundaries = dag_runtime.get_runtime_boundaries(gate_result)
        return boundaries.publish_wap(gate_result, gate_result)

    @task(
        task_id="write_run_metadata",
        trigger_rule="all_done",
        execution_timeout=timedelta(minutes=20),
    )
    def write_run_metadata(
        spec_payload: dict[str, Any] | None = None,
        publish_result: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        return dag_runtime.finalize_run_metadata(spec_payload, publish_result)

    @task(
        task_id="notify_soak_status",
        retries=0,
        trigger_rule="all_done",
        execution_timeout=timedelta(minutes=5),
    )
    def notify_soak_status(metadata: dict[str, Any] | None) -> dict[str, Any]:
        return dag_runtime.emit_run_notifications(metadata)

    built = dbt_candidate_build(run_spec, domain_outputs)
    gated = dq_gates_enforce(built)
    published = wap_publish(gated)
    metadata = write_run_metadata(run_spec, published)
    notify_soak_status(metadata)


dataforge_daily_platform()
