"""M5 daily platform soak DAG skeleton (Airflow 3.4.0 TaskFlow)."""

from __future__ import annotations

import logging
import os
from collections.abc import Mapping
from datetime import date, datetime, timedelta, timezone
from typing import Any
from zoneinfo import ZoneInfo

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

from dataforge.soak.adapters import (
    MockSoakBoundaries,
    build_fallback_run_spec,
    build_soak_log_payload,
    derive_upstream_terminal_outcome,
    emit_soak_structured_log,
    require_authorized_live_boundaries,
)
from dataforge.soak.m8_fixture import CIFixtureSoakBoundaries, ci_fixture_mode_enabled
from dataforge.soak.platform import (
    DOMAINS,
    SOAK_WINDOW_DAYS,
    build_run_spec,
    classify_soak_run,
    normalize_enum_text,
    parse_validated_recovery_business_date,
    resolve_domain_stage_tasks,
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
    recovery_business_date: date | None = None,
) -> tuple[Any, Any] | None:
    """Resolve 10:00 ICT (and UTC) SLO deadline under canonical logical-date enforcement."""
    _ = queued_at
    decision = classify_soak_run(
        logical_date=logical_date,
        run_type=run_type,
        is_recovery=is_recovery,
        allow_off_slo_diagnostic=allow_off_slo_diagnostic,
        recovery_business_date=recovery_business_date,
    )
    if decision.slo_deadline_ict is None or decision.slo_deadline_utc is None:
        return None
    return decision.slo_deadline_ict, decision.slo_deadline_utc


def _resolve_soak_window_bounds() -> tuple[date, date]:
    """Return [T0, E) ICT dates for the active soak window."""
    t0_date = _resolve_soak_start_date().date()
    raw_e = os.environ.get("DATAFORGE_SOAK_E_TIMESTAMP", "").strip()
    if raw_e:
        parsed_e = datetime.fromisoformat(raw_e.replace("Z", "+00:00"))
        if parsed_e.tzinfo is not None:
            e_date = parsed_e.astimezone(ZoneInfo(TIMEZONE)).date()
            return date(t0_date.year, t0_date.month, t0_date.day), e_date
    start_dt = date(t0_date.year, t0_date.month, t0_date.day)
    return start_dt, start_dt + timedelta(days=SOAK_WINDOW_DAYS)


def _resolve_conf_or_param(
    dag_run: Any,
    params: Mapping[str, Any],
    key: str,
    default: Any = None,
) -> Any:
    run_conf = getattr(dag_run, "conf", None)
    if isinstance(run_conf, dict) and key in run_conf:
        return run_conf[key]
    return params.get(key, default)


def _resolve_soak_start_date(raw_value: str | None = None) -> Any:
    """Resolve tz-aware DAG start_date from DATAFORGE_SOAK_START_DATE or safe default."""
    candidate = (raw_value if raw_value is not None else os.environ.get("DATAFORGE_SOAK_START_DATE", "")).strip()
    target = candidate or DEFAULT_SOAK_START_DATE
    parsed = pendulum.parse(target, tz=TIMEZONE)
    if not hasattr(parsed, "year"):
        raise ValueError(f"Invalid DATAFORGE_SOAK_START_DATE: {target!r}")
    return pendulum.datetime(int(parsed.year), int(parsed.month), int(parsed.day), 9, 0, tz=TIMEZONE)


def _get_boundaries(payload: dict[str, Any]) -> Any:
    if ci_fixture_mode_enabled(os.environ):
        if not payload.get("dry_run", True):
            raise RuntimeError("M8 CI fixture mode requires dry_run=true")
        return CIFixtureSoakBoundaries()
    if not payload.get("dry_run", True):
        return require_authorized_live_boundaries()
    return MockSoakBoundaries()


def _context_is_dry_run(context: Any) -> bool:
    """Resolve dry_run from explicit run conf or the authorized schedule activation flag."""
    if not isinstance(context, dict):
        return True
    dag_run = context.get("dag_run")
    conf = getattr(dag_run, "conf", None)
    if isinstance(conf, dict) and "dry_run" in conf:
        return bool(conf["dry_run"])
    live_schedule = (
        os.environ.get("DATAFORGE_SOAK_EXECUTION_MODE", "").strip() == "authorized_vm"
        and os.environ.get("DATAFORGE_SOAK_LIVE_SCHEDULE", "").strip() == "enabled"
    )
    return not live_schedule


def _safe_current_context() -> dict[str, Any]:
    try:
        ctx = get_current_context()
        return ctx if isinstance(ctx, dict) else {}
    except Exception:
        return {}


def local_soak_failure_log(context: dict[str, Any]) -> None:
    """Emit redacted local failure metadata and record non-secret terminal event XCom.

    Note for LocalExecutor: Airflow runs failure callbacks asynchronously; the
    all_done finalizer retries XCom pull briefly and degrades fail-closed to
    status='FAILED' (never passing SLO or notification) if the event lags.
    """
    ti = context.get("task_instance")
    dag_run = context.get("dag_run")
    exc = context.get("exception")
    err_class = type(exc).__name__ if exc is not None else None
    is_timeout = bool(err_class and "timeout" in err_class.lower())
    task_id = getattr(ti, "task_id", None)
    if ti is not None and callable(getattr(ti, "xcom_push", None)):
        try:
            ti.xcom_push(
                key="soak_terminal_event",
                value={
                    "task_id": task_id,
                    "error_class": err_class,
                    "timed_out": is_timeout,
                },
            )
        except Exception:
            pass
    payload = build_soak_log_payload(
        event_type="DQ_GATE_FAILED",
        severity="P1",
        dag_id=getattr(dag_run, "dag_id", DAG_ID),
        run_id=getattr(dag_run, "run_id", None),
        task_id=task_id,
        try_number=getattr(ti, "try_number", None),
        error_class=err_class,
        timed_out=is_timeout,
        failure_scope="SOAK_TASK_FAILED",
    )
    is_dry_run = _context_is_dry_run(context)
    emit_soak_structured_log(payload, logger=_LOGGER, dry_run=is_dry_run)


def local_soak_deadline_log(**kwargs: Any) -> None:
    """Emit redacted DeadlineAlert metadata aligned with the 10:00 ICT SLO."""
    ctx = kwargs.get("context") or kwargs
    dag_run = ctx.get("dag_run") if isinstance(ctx, dict) else getattr(ctx, "dag_run", None)
    payload = build_soak_log_payload(
        event_type="SOAK_DEADLINE_MISSED",
        severity="P1",
        dag_id=getattr(dag_run, "dag_id", DAG_ID),
        run_id=getattr(dag_run, "run_id", None),
    )
    is_dry_run = _context_is_dry_run(ctx)
    emit_soak_structured_log(payload, logger=_LOGGER, dry_run=is_dry_run)


def _resolve_dag_deadline_alert() -> Any:
    """Return the 10:00 ICT DeadlineAlert unless Airflow 3.4.0 selftest `dags test` disables it.

    In Apache Airflow 3.4.0, `DAG.test()` leaves `scheduler_dag.deadline` as raw dicts
    instead of UUID strings while `DagRun.update_state()` queries `DeadlineAlertModel.get_by_id`
    with `deadline_alert.id = %(id_1)s::UUID`, causing `psycopg2.ProgrammingError` (upstream
    report not verified). Runtime scheduled/triggered runs load UUID-backed DAGs from
    `SerializedDagModel`, so non-selftest execution must always register the DeadlineAlert.
    """
    disable_flag = os.environ.get("DATAFORGE_SOAK_SELFTEST_DISABLE_DEADLINE", "").strip()
    execution_mode = os.environ.get("DATAFORGE_SOAK_EXECUTION_MODE", "").strip()
    if disable_flag == "1":
        if execution_mode:
            raise ValueError(
                "DATAFORGE_SOAK_SELFTEST_DISABLE_DEADLINE=1 is forbidden when "
                f"DATAFORGE_SOAK_EXECUTION_MODE={execution_mode!r}"
            )
        return None
    return DeadlineAlert(
        reference=DeadlineReference.DAGRUN_LOGICAL_DATE,
        interval=SLO_DEADLINE_INTERVAL,
        callback=SyncCallback(local_soak_deadline_log),
    )


@dag(
    dag_id=DAG_ID,
    description="M5 daily soak orchestrator skeleton across commerce and weather domains.",
    schedule=CronTriggerTimetable("0 9 * * *", timezone=TIMEZONE),
    start_date=_resolve_soak_start_date(),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=2,
    dagrun_timeout=timedelta(hours=2),
    deadline=_resolve_dag_deadline_alert(),
    is_paused_upon_creation=True,
    params={
        "dq_mode": Param("warn", type="string", enum=["warn", "block"]),
        "dry_run": Param(True, type="boolean"),
        "is_recovery": Param(False, type="boolean"),
        "recovery_business_date": Param(None, type=["null", "string"]),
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
        run_type = normalize_enum_text(getattr(dag_run, "run_type", None), default="scheduled")
        run_conf = getattr(dag_run, "conf", None)
        raw_recovery = _resolve_conf_or_param(dag_run, params, "is_recovery", False)
        raw_off_slo_diagnostic = _resolve_conf_or_param(dag_run, params, "allow_off_slo_diagnostic", False)
        raw_recovery_business_date = _resolve_conf_or_param(dag_run, params, "recovery_business_date", None)
        allow_weather_smoke = (
            run_type == "manual"
            and isinstance(run_conf, dict)
            and run_conf.get("allow_weather_cloud_smoke") is True
        )
        is_recovery = raw_recovery is True
        allow_off_slo_diag = raw_off_slo_diagnostic is True
        soak_start_dt, soak_end_dt = _resolve_soak_window_bounds()
        today_ict = datetime.now(ZoneInfo(TIMEZONE)).date()
        recovery_biz_dt = parse_validated_recovery_business_date(
            raw_recovery_business_date,
            run_type=run_type,
            is_recovery=is_recovery,
            soak_start_date=soak_start_dt,
            soak_end_date=soak_end_dt,
            today_ict=today_ict,
        )
        dag_run_id = str(getattr(dag_run, "run_id", "") or "").strip()
        if recovery_biz_dt is not None and not dag_run_id:
            raise ValueError("recovery_business_date requires a new non-empty dag_run run_id")
        clock_decision = classify_soak_run(
            logical_date=raw_logical,
            run_type=run_type,
            is_recovery=is_recovery,
            allow_off_slo_diagnostic=allow_off_slo_diag,
            recovery_business_date=recovery_biz_dt,
        )
        if raw_logical is not None and hasattr(raw_logical, "astimezone") and getattr(raw_logical, "tzinfo", None) is not None:
            logical_dt = raw_logical.astimezone(ZoneInfo(TIMEZONE)).date()
        elif raw_logical is not None and hasattr(raw_logical, "date"):
            logical_dt = raw_logical.date()
        else:
            logical_dt = today_ict
        dry_run = _context_is_dry_run(context)
        if not dry_run:
            require_authorized_live_boundaries()
        spec = build_run_spec(
            logical_date=logical_dt if isinstance(logical_dt, date) else today_ict,
            dag_run_id=str(dag_run.run_id),
            business_date=recovery_biz_dt,
            dq_mode=str(_resolve_conf_or_param(dag_run, params, "dq_mode", "warn")),
            dry_run=dry_run,
            domains=DOMAINS,
        )
        dl_ict = clock_decision.slo_deadline_ict
        dl_utc = clock_decision.slo_deadline_utc
        envelope = {
            "run_id": spec.run_id,
            "dag_run_id": spec.dag_run_id,
            "logical_date": spec.logical_date.isoformat(),
            "business_date": spec.business_date.isoformat(),
            "started_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
            "run_classification": clock_decision.run_classification,
            "slo_qualifying": clock_decision.slo_qualifying,
            "is_late_recovery": clock_decision.is_late_recovery,
            "slo_deadline_ict": dl_ict.isoformat() if dl_ict is not None else None,
            "slo_deadline_utc": (
                dl_utc.isoformat().replace("+00:00", "Z") if dl_utc is not None else None
            ),
            "dq_mode": spec.dq_mode,
            "dry_run": spec.dry_run,
            "run_type": run_type,
            "allow_weather_cloud_smoke": allow_weather_smoke,
            "expected_controls": {},
            "head_sha": os.environ.get("DATAFORGE_HEAD_SHA", "local-dry-run"),
            "image_digest": os.environ.get("DATAFORGE_IMAGE_DIGEST", "local-dry-run"),
        }
        return {
            **envelope,
            "run_envelope": dict(envelope),
        }

    run_spec = resolve_soak_run()
    domain_outputs = []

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
                boundaries = _get_boundaries(upstream_payload)
                if _stage == "commerce_generator_daily":
                    return boundaries.generate_daily_commerce(upstream_payload)
                if _stage == "commerce_pg16_load":
                    return boundaries.load_pg16_commerce(upstream_payload, upstream_payload)
                if _stage == "commerce_incremental_extract_bronze":
                    return boundaries.extract_bronze_commerce(upstream_payload, upstream_payload)
                if _stage == "weather_cloud_run":
                    task_context = get_current_context()
                    weather_spec = dict(upstream_payload)
                    task_instance = task_context.get("task_instance")
                    weather_spec["try_number"] = max(1, int(getattr(task_instance, "try_number", 1) or 1))
                    return boundaries.invoke_weather_cloud_run(weather_spec)
                raise ValueError(f"unsupported stage: {_stage}")

            previous = domain_stage(previous)
        domain_outputs.append(previous)

    @task(task_id="dbt_candidate_build", execution_timeout=timedelta(minutes=25))
    def dbt_candidate_build(
        spec_payload: dict[str, Any], upstream: list[dict[str, Any]]
    ) -> dict[str, Any]:
        return _get_boundaries(spec_payload).run_dbt_soak_candidate(spec_payload, upstream)

    @task(task_id="dq_gates_shadow", execution_timeout=timedelta(minutes=10))
    def dq_gates_shadow(build_result: dict[str, Any]) -> dict[str, Any]:
        return _get_boundaries(build_result).evaluate_dq_gates(build_result, build_result)

    @task(task_id="wap_publish", retries=0, execution_timeout=timedelta(minutes=10))
    def wap_publish(gate_result: dict[str, Any]) -> dict[str, Any]:
        return _get_boundaries(gate_result).publish_wap(gate_result, gate_result)

    @task(
        task_id="write_run_metadata",
        trigger_rule="all_done",
        execution_timeout=timedelta(minutes=20),
    )
    def write_run_metadata(
        spec_payload: dict[str, Any] | None = None,
        publish_result: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        ctx = _safe_current_context()
        terminal_status, terminal_error, upstream_verdicts = derive_upstream_terminal_outcome(
            ctx,
            spec_payload_missing=(spec_payload is None),
            poll_delay_s=0.25,
        )
        resolved_spec = (
            dict(spec_payload)
            if isinstance(spec_payload, dict)
            else build_fallback_run_spec(ctx)
        )
        task_instance = ctx.get("task_instance")
        raw_attempt = getattr(task_instance, "try_number", 1)
        resolved_spec["attempt"] = max(1, int(raw_attempt or 1))
        if terminal_status is not None:
            resolved_spec["upstream_status"] = terminal_status
            resolved_spec["upstream_error"] = terminal_error
            resolved_spec["upstream_gate_verdicts"] = upstream_verdicts
        return _get_boundaries(resolved_spec).persist_run_metadata(resolved_spec, publish_result)

    @task(
        task_id="notify_soak_status",
        retries=0,
        trigger_rule="all_done",
        execution_timeout=timedelta(minutes=5),
    )
    def notify_soak_status(metadata: dict[str, Any] | None) -> dict[str, Any]:
        dry_run = bool(metadata.get("dry_run", False)) if isinstance(metadata, dict) else False
        status = metadata.get("status") if isinstance(metadata, dict) else None
        run_id = metadata.get("run_id") if isinstance(metadata, dict) else None
        if not dry_run and status != "DRY_RUN_SKELETON":
            require_authorized_live_boundaries()
        try:
            event = _get_boundaries(metadata or {"dry_run": True}).notify_status(metadata)
        except Exception:
            emit_soak_structured_log(
                build_soak_log_payload(
                    event_type="DQ_GATE_FAILED",
                    severity="P1",
                    dag_id=DAG_ID,
                    run_id=run_id,
                    status=status or "FAILED",
                    error=metadata.get("error") if isinstance(metadata, dict) else "missing metadata",
                ),
                logger=_LOGGER,
                dry_run=dry_run,
            )
            raise
        if isinstance(metadata, dict) and metadata.get("shadow_dq_verdict") == "FAIL":
            emit_soak_structured_log(
                build_soak_log_payload(
                    event_type="DQ_GATE_FAILED",
                    severity="P2",
                    dag_id=DAG_ID,
                    run_id=run_id,
                    status=status,
                ),
                logger=_LOGGER,
                dry_run=dry_run,
            )
        if isinstance(metadata, dict):
            estimated_cost = float(metadata.get("estimated_cost_usd") or 0.0)
            warn_threshold = float(os.environ.get("DATAFORGE_SOAK_COST_WARN_USD", "1.0"))
            if metadata.get("cost_warning") is True or estimated_cost >= warn_threshold:
                emit_soak_structured_log(
                    build_soak_log_payload(
                        event_type="SOAK_COST_EVENT",
                        severity="WARNING",
                        dag_id=DAG_ID,
                        run_id=run_id,
                        estimated_cost_usd=estimated_cost,
                        billed_bytes=int(metadata.get("billed_bytes") or 0),
                    ),
                    logger=_LOGGER,
                    dry_run=dry_run,
                )
        emit_soak_structured_log(
            build_soak_log_payload(
                event_type="SOAK_HEARTBEAT",
                severity=str(event.get("severity") or "INFO"),
                dag_id=DAG_ID,
                run_id=event.get("run_id"),
                status=event.get("status"),
            ),
            logger=_LOGGER,
            dry_run=dry_run,
            raise_on_cloud_error=not dry_run,
        )
        return event

    built = dbt_candidate_build(run_spec, domain_outputs)
    gated = dq_gates_shadow(built)
    published = wap_publish(gated)
    metadata = write_run_metadata(run_spec, published)
    notify_soak_status(metadata)


dataforge_daily_platform()
