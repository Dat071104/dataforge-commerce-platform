"""M5 daily platform soak DAG skeleton (Airflow 3.4.0 TaskFlow)."""

from __future__ import annotations

import json
import logging
from datetime import date, timedelta
from typing import Any

from airflow.sdk import (
    DeadlineAlert,
    DeadlineReference,
    Param,
    SyncCallback,
    dag,
    get_current_context,
    task,
)

from dataforge.soak.platform import (
    DOMAINS,
    build_run_spec,
    resolve_domain_stage_tasks,
    run_local_dry_run,
)

DAG_ID = "dataforge_daily_platform"
TIMEZONE = "Asia/Ho_Chi_Minh"
_LOGGER = logging.getLogger("airflow.task")


def local_soak_failure_log(context: dict[str, Any]) -> None:
    """Emit redacted local failure metadata without leaking payloads or secrets."""
    ti = context.get("task_instance")
    dag_run = context.get("dag_run")
    exc = context.get("exception")
    payload = {
        "event_type": "SOAK_TASK_FAILED",
        "phase": "m5",
        "dag_id": getattr(dag_run, "dag_id", DAG_ID),
        "run_id": getattr(dag_run, "run_id", None),
        "task_id": getattr(ti, "task_id", None),
        "try_number": getattr(ti, "try_number", None),
        "error_class": type(exc).__name__ if exc is not None else None,
    }
    _LOGGER.error("DATAFORGE_SOAK_FAILURE %s", json.dumps(payload, sort_keys=True))


def local_soak_deadline_log(**kwargs: Any) -> None:
    """Emit redacted DeadlineAlert metadata aligned with the 10:00 ICT SLO."""
    ctx = kwargs.get("context") or kwargs
    dag_run = ctx.get("dag_run") if isinstance(ctx, dict) else getattr(ctx, "dag_run", None)
    payload = {
        "event_type": "SOAK_DEADLINE_MISSED",
        "phase": "m5",
        "dag_id": getattr(dag_run, "dag_id", DAG_ID),
        "run_id": getattr(dag_run, "run_id", None),
    }
    _LOGGER.error("DATAFORGE_SOAK_DEADLINE %s", json.dumps(payload, sort_keys=True))


@dag(
    dag_id=DAG_ID,
    description="M5 daily soak orchestrator across commerce and weather domains.",
    schedule="0 9 * * *",
    catchup=False,
    max_active_runs=1,
    max_active_tasks=2,
    dagrun_timeout=timedelta(hours=2),
    deadline=DeadlineAlert(
        reference=DeadlineReference.DAGRUN_QUEUED_AT,
        interval=timedelta(minutes=60),
        callback=SyncCallback(local_soak_deadline_log),
    ),
    is_paused_upon_creation=True,
    params={
        "dq_mode": Param("warn", type="string", enum=["warn", "block"]),
        "dry_run": Param(True, type="boolean"),
    },
    default_args={
        "owner": "dataforge-m5-soak",
        "depends_on_past": False,
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
        "execution_timeout": timedelta(minutes=20),
        "on_failure_callback": local_soak_failure_log,
    },
    tags=["dataforge", "m5", "soak"],
)
def dataforge_daily_platform() -> None:
    """Define the ordered M5 soak pipeline; live adapters attach in M5.2."""
    domain_tasks = resolve_domain_stage_tasks(DOMAINS)

    @task(task_id="resolve_soak_run", retries=0, execution_timeout=timedelta(minutes=5))
    def resolve_soak_run() -> dict[str, Any]:
        context = get_current_context()
        dag_run = context["dag_run"]
        params = context.get("params", {})
        logical_dt = context["logical_date"].date()
        spec = build_run_spec(
            logical_date=logical_dt if isinstance(logical_dt, date) else date.today(),
            dag_run_id=str(dag_run.run_id),
            dq_mode=str(params.get("dq_mode", "warn")),
            dry_run=bool(params.get("dry_run", True)),
            domains=DOMAINS,
        )
        return {
            "run_id": spec.run_id,
            "dag_run_id": spec.dag_run_id,
            "logical_date": spec.logical_date.isoformat(),
            "business_date": spec.business_date.isoformat(),
            "dq_mode": spec.dq_mode,
            "dry_run": spec.dry_run,
        }

    run_spec = resolve_soak_run()
    domain_outputs = []

    for domain in DOMAINS:
        previous = run_spec
        for task_id in domain_tasks[domain]:

            @task(task_id=task_id, execution_timeout=timedelta(minutes=20))
            def domain_stage(spec_payload: dict[str, Any], _stage: str = task_id) -> dict[str, Any]:
                return {"stage": _stage, "run_id": spec_payload["run_id"], "status": "READY"}

            previous = domain_stage(previous)
        domain_outputs.append(previous)

    @task(task_id="dbt_candidate_build", execution_timeout=timedelta(minutes=25))
    def dbt_candidate_build(
        spec_payload: dict[str, Any], upstream: list[dict[str, Any]]
    ) -> dict[str, Any]:
        return {"run_id": spec_payload["run_id"], "upstream": len(upstream), "target": "m_soak"}

    @task(task_id="dq_gates_shadow", execution_timeout=timedelta(minutes=10))
    def dq_gates_shadow(build_result: dict[str, Any]) -> dict[str, Any]:
        return {**build_result, "g0": "PASS", "g1": "PASS", "g2": "PASS", "mode": "warn"}

    @task(task_id="wap_publish", retries=0, execution_timeout=timedelta(minutes=10))
    def wap_publish(gate_result: dict[str, Any]) -> dict[str, Any]:
        return {**gate_result, "published": True}

    @task(task_id="write_run_metadata", execution_timeout=timedelta(minutes=5))
    def write_run_metadata(
        spec_payload: dict[str, Any], publish_result: dict[str, Any]
    ) -> dict[str, Any]:
        logical = date.fromisoformat(spec_payload["logical_date"])
        return run_local_dry_run(
            logical,
            dag_run_id=spec_payload["dag_run_id"],
            dq_mode=spec_payload["dq_mode"],
        )["run_metadata"] | {"published": publish_result["published"]}

    @task(task_id="notify_soak_status", retries=0, execution_timeout=timedelta(minutes=5))
    def notify_soak_status(metadata: dict[str, Any]) -> dict[str, Any]:
        event = {
            "event_type": "SOAK_HEARTBEAT",
            "phase": "m5",
            "run_id": metadata["run_id"],
            "status": metadata["status"],
        }
        _LOGGER.info("DATAFORGE_SOAK_HEARTBEAT %s", json.dumps(event, sort_keys=True))
        return event

    built = dbt_candidate_build(run_spec, domain_outputs)
    gated = dq_gates_shadow(built)
    published = wap_publish(gated)
    metadata = write_run_metadata(run_spec, published)
    notify_soak_status(metadata)


dataforge_daily_platform()
