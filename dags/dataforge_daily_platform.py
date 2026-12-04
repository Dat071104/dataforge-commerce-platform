"""M5 daily platform soak DAG skeleton (Airflow 3.4.0 TaskFlow)."""

from __future__ import annotations

import json
import logging
import os
from datetime import date, timedelta
from typing import Any

import pendulum
from airflow.sdk import (
    DeadlineAlert,
    DeadlineReference,
    Param,
    SyncCallback,
    dag,
    get_current_context,
    task,
)
from airflow.timetables.trigger import CronTriggerTimetable

from dataforge.soak.platform import (
    DOMAINS,
    build_run_spec,
    classify_soak_run,
    resolve_domain_stage_tasks,
    run_local_dry_run,
)

DAG_ID = "dataforge_daily_platform"
TIMEZONE = "Asia/Ho_Chi_Minh"
DEFAULT_SOAK_START_DATE = "2026-12-05"
SLO_DEADLINE_INTERVAL = timedelta(minutes=60)
_LOGGER = logging.getLogger("airflow.task")


def resolve_dag_deadline(
    logical_date: Any,
    queued_at: Any | None = None,
    *,
    run_type: str = "scheduled",
    is_recovery: bool = False,
    allow_off_slo_diagnostic: bool = False,
) -> tuple[Any, Any] | None:
    """Resolve 10:00 ICT (and UTC) SLO deadline under canonical logical-date enforcement."""
    _ = queued_at
    decision = classify_soak_run(
        logical_date=logical_date,
        run_type=run_type,
        is_recovery=is_recovery,
        allow_off_slo_diagnostic=allow_off_slo_diagnostic,
    )
    if decision.slo_deadline_ict is None or decision.slo_deadline_utc is None:
        return None
    return decision.slo_deadline_ict, decision.slo_deadline_utc


def _resolve_soak_start_date(raw_value: str | None = None) -> Any:
    """Resolve tz-aware DAG start_date from DATAFORGE_SOAK_START_DATE or safe default."""
    candidate = (raw_value if raw_value is not None else os.environ.get("DATAFORGE_SOAK_START_DATE", "")).strip()
    target = candidate or DEFAULT_SOAK_START_DATE
    parsed = pendulum.parse(target, tz=TIMEZONE)
    if not hasattr(parsed, "year"):
        raise ValueError(f"Invalid DATAFORGE_SOAK_START_DATE: {target!r}")
    return pendulum.datetime(int(parsed.year), int(parsed.month), int(parsed.day), 9, 0, tz=TIMEZONE)


def _require_skeleton_dry_run(payload: dict[str, Any]) -> None:
    if not payload.get("dry_run", False):
        raise NotImplementedError(
            "M5.2 live soak task adapters are not yet wired into this M5.1 DAG skeleton"
        )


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
    description="M5 daily soak orchestrator skeleton across commerce and weather domains.",
    schedule=CronTriggerTimetable("0 9 * * *", timezone=TIMEZONE),
    start_date=_resolve_soak_start_date(),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=2,
    dagrun_timeout=timedelta(hours=2),
    deadline=DeadlineAlert(
        reference=DeadlineReference.DAGRUN_LOGICAL_DATE,
        interval=SLO_DEADLINE_INTERVAL,
        callback=SyncCallback(local_soak_deadline_log),
    ),
    is_paused_upon_creation=True,
    params={
        "dq_mode": Param("warn", type="string", enum=["warn", "block"]),
        "dry_run": Param(True, type="boolean"),
        "is_recovery": Param(False, type="boolean"),
        "allow_off_slo_diagnostic": Param(False, type="boolean"),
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
        raw_logical = context.get("logical_date")
        run_type = str(getattr(dag_run, "run_type", "scheduled") or "scheduled")
        is_recovery = bool(params.get("is_recovery", False))
        allow_off_slo_diag = bool(params.get("allow_off_slo_diagnostic", False))
        clock_decision = classify_soak_run(
            logical_date=raw_logical,
            run_type=run_type,
            is_recovery=is_recovery,
            allow_off_slo_diagnostic=allow_off_slo_diag,
        )
        logical_dt = (
            raw_logical.date()
            if raw_logical is not None and hasattr(raw_logical, "date")
            else date.today()
        )
        dry_run = bool(params.get("dry_run", True))
        if not dry_run:
            raise NotImplementedError(
                "M5.2 live soak task adapters are not yet wired into this M5.1 DAG skeleton"
            )
        spec = build_run_spec(
            logical_date=logical_dt if isinstance(logical_dt, date) else date.today(),
            dag_run_id=str(dag_run.run_id),
            dq_mode=str(params.get("dq_mode", "warn")),
            dry_run=dry_run,
            domains=DOMAINS,
        )
        dl_ict = clock_decision.slo_deadline_ict
        dl_utc = clock_decision.slo_deadline_utc
        return {
            "run_id": spec.run_id,
            "dag_run_id": spec.dag_run_id,
            "logical_date": spec.logical_date.isoformat(),
            "business_date": spec.business_date.isoformat(),
            "run_classification": clock_decision.run_classification,
            "slo_qualifying": clock_decision.slo_qualifying,
            "is_late_recovery": clock_decision.is_late_recovery,
            "slo_deadline_ict": dl_ict.isoformat() if dl_ict is not None else None,
            "slo_deadline_utc": (
                dl_utc.isoformat().replace("+00:00", "Z") if dl_utc is not None else None
            ),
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
                _require_skeleton_dry_run(spec_payload)
                return {
                    "stage": _stage,
                    "run_id": spec_payload["run_id"],
                    "dry_run": True,
                    "status": "DRY_RUN_SKELETON",
                }

            previous = domain_stage(previous)
        domain_outputs.append(previous)

    @task(task_id="dbt_candidate_build", execution_timeout=timedelta(minutes=25))
    def dbt_candidate_build(
        spec_payload: dict[str, Any], upstream: list[dict[str, Any]]
    ) -> dict[str, Any]:
        _require_skeleton_dry_run(spec_payload)
        return {
            "run_id": spec_payload["run_id"],
            "upstream": len(upstream),
            "target": "m_soak",
            "dry_run": True,
            "status": "DRY_RUN_SKELETON",
        }

    @task(task_id="dq_gates_shadow", execution_timeout=timedelta(minutes=10))
    def dq_gates_shadow(build_result: dict[str, Any]) -> dict[str, Any]:
        _require_skeleton_dry_run(build_result)
        return {
            **build_result,
            "g0": "DRY_RUN",
            "g1": "DRY_RUN",
            "g2": "DRY_RUN",
            "mode": "warn",
            "status": "DRY_RUN_SKELETON",
        }

    @task(task_id="wap_publish", retries=0, execution_timeout=timedelta(minutes=10))
    def wap_publish(gate_result: dict[str, Any]) -> dict[str, Any]:
        _require_skeleton_dry_run(gate_result)
        return {**gate_result, "published": False, "status": "DRY_RUN_SKELETON"}

    @task(task_id="write_run_metadata", execution_timeout=timedelta(minutes=5))
    def write_run_metadata(
        spec_payload: dict[str, Any], publish_result: dict[str, Any]
    ) -> dict[str, Any]:
        _require_skeleton_dry_run(spec_payload)
        logical = date.fromisoformat(spec_payload["logical_date"])
        return run_local_dry_run(
            logical,
            dag_run_id=spec_payload["dag_run_id"],
            dq_mode=spec_payload["dq_mode"],
        )["run_metadata"] | {"published": publish_result["published"]}

    @task(task_id="notify_soak_status", retries=0, execution_timeout=timedelta(minutes=5))
    def notify_soak_status(metadata: dict[str, Any]) -> dict[str, Any]:
        if metadata.get("status") != "DRY_RUN_SKELETON":
            raise NotImplementedError(
                "M5.2 live notification adapter is not wired into the M5.1 DAG skeleton"
            )
        event = {
            "event_type": "SOAK_HEARTBEAT",
            "phase": "m5",
            "run_id": metadata["run_id"],
            "status": metadata["status"],
            "skeleton": True,
        }
        _LOGGER.info("DATAFORGE_SOAK_HEARTBEAT %s", json.dumps(event, sort_keys=True))
        return event

    built = dbt_candidate_build(run_spec, domain_outputs)
    gated = dq_gates_shadow(built)
    published = wap_publish(gated)
    metadata = write_run_metadata(run_spec, published)
    notify_soak_status(metadata)


dataforge_daily_platform()
