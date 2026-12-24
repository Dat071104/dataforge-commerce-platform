"""Bounded domain/runtime adapters and safety checks for the M5.2 soak platform."""

from __future__ import annotations

import hashlib
import json
import os
import re
import time
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from typing import Any, Protocol
from zoneinfo import ZoneInfo

from dataforge.soak.platform import (
    DOMAINS,
    PROTECTED_DATASETS,
    SOAK_TIMEZONE,
    compute_slo_deadline,
    derive_run_id,
    normalize_enum_text,
    resolve_domain_stage_tasks,
    validate_soak_dataset,
)
from dataforge.soak.slo_report import evaluate_run_completeness
from dataforge.weather import CITY_LOCATIONS

_GCP_PROJECT_ID_RE = re.compile(r"^[a-z][a-z0-9-]{4,28}[a-z0-9]$")
_SOAK_RUN_TOKEN_RE = re.compile(r"^[a-z0-9]{8}$")
WEATHER_JOB_RE = re.compile(r"^m5-weather-[a-z0-9]{8}$")
ENFORCED_SAFETY_RULES = frozenset(
    {
        "SAFETY_EMPTY_SOURCE",
        "SAFETY_DUPLICATE_PK",
        "SAFETY_PROTECTED_DATASET",
        "SAFETY_TYPE_DRIFT",
        "SAFETY_CURSOR_CONFLICT",
    }
)
SOAK_LOG_EVENT_TYPES = frozenset(
    {
        "SOAK_HEARTBEAT",
        "DQ_GATE_FAILED",
        "SOAK_DEADLINE_MISSED",
        "SOAK_COST_EVENT",
    }
)


def build_soak_log_payload(
    *,
    event_type: str,
    severity: str,
    phase: str = "m5",
    **fields: Any,
) -> dict[str, Any]:
    """Build a normalized M5 soak JSON payload matching monitoring.tf label extractors."""
    if phase != "m5":
        raise ValueError(f"M5 soak structured logs must use phase='m5', got {phase!r}")
    if event_type not in SOAK_LOG_EVENT_TYPES:
        raise ValueError(f"Unsupported M5 soak event_type: {event_type!r}")
    cleaned_severity = str(severity or "").strip()
    if not cleaned_severity:
        raise ValueError("M5 soak structured log severity must be non-empty")
    payload: dict[str, Any] = {
        "event_type": event_type,
        "phase": "m5",
        "severity": cleaned_severity,
    }
    for key, value in fields.items():
        if value is not None:
            payload[key] = value
    return payload


def _soak_log_severity_level(severity: str) -> str:
    upper = severity.strip().upper()
    if upper in {"P1", "ERROR", "CRITICAL"}:
        return "ERROR"
    if upper in {"P2", "WARNING", "WARN"}:
        return "WARNING"
    return "INFO"


def _resolve_authorized_cloud_log_target() -> tuple[str, str] | None:
    if os.environ.get("DATAFORGE_SOAK_EXECUTION_MODE", "").strip() != "authorized_vm":
        return None
    project_id = os.environ.get("DATAFORGE_GCP_PROJECT_ID", "").strip()
    run_token = os.environ.get("DATAFORGE_SOAK_TOKEN", "").strip()
    if not _GCP_PROJECT_ID_RE.fullmatch(project_id) or not _SOAK_RUN_TOKEN_RE.fullmatch(run_token):
        return None
    return project_id, f"dataforge-m5-{run_token}"


def emit_soak_structured_log(
    payload: Mapping[str, Any],
    *,
    logger: Any | None = None,
    dry_run: bool = False,
    cloud_sink: Any | None = None,
    raise_on_cloud_error: bool = False,
) -> dict[str, Any]:
    """Emit structured M5 soak JSON matching monitoring.tf and ship via Cloud Logging when live."""
    normalized = build_soak_log_payload(
        event_type=str(payload.get("event_type") or ""),
        severity=str(payload.get("severity") or ""),
        phase=str(payload.get("phase") or "m5"),
        **{
            k: v
            for k, v in payload.items()
            if k not in {"event_type", "phase", "severity"}
        },
    )
    level = _soak_log_severity_level(str(normalized["severity"]))
    serialized = json.dumps(normalized, sort_keys=True)
    if logger is not None:
        if level == "ERROR":
            logger.error("%s", serialized)
        elif level == "WARNING":
            logger.warning("%s", serialized)
        else:
            logger.info("%s", serialized)

    sink = cloud_sink
    if sink is None and not dry_run:
        target = _resolve_authorized_cloud_log_target()
        if target is not None:
            from dataforge.dq.observability import CloudLoggingEventSink

            project_id, log_name = target
            sink = CloudLoggingEventSink(project=project_id, log_name=log_name)

    if sink is not None:
        insert_id = hashlib.sha256(
            f"{normalized.get('run_id', '')}:{normalized['event_type']}:{normalized['severity']}:{normalized.get('task_id', '')}:{normalized.get('try_number', '')}".encode(
                "utf-8"
            )
        ).hexdigest()[:32]
        try:
            sink.write_payload_batch([(normalized, level, insert_id)])
        except Exception:
            if raise_on_cloud_error:
                raise
            if logger is not None:
                logger.error(
                    "%s",
                    json.dumps(
                        {
                            "event_type": "SOAK_CLOUD_LOG_WRITE_FAILED",
                            "phase": "m5",
                            "original_event_type": normalized["event_type"],
                        },
                        sort_keys=True,
                    ),
                )
    return normalized


class SoakBoundaryError(RuntimeError):
    """Raised when an execution step violates M5 soak isolation or live-mode guards."""


@dataclass(frozen=True)
class GateCheckOutcome:
    """Single DQ or safety invariant outcome evaluated before WAP publication."""

    check_id: str
    passed: bool
    category: str  # "ENFORCED_SAFETY" or "SHADOW_ADVISORY"
    detail: str = ""


@dataclass(frozen=True)
class WapCheckpointState:
    """Simulated or durable WAP checkpoint record for replay/NO_OP tests."""

    run_id: str
    business_date: str
    content_hash: str
    publication_version: str
    published: bool


@dataclass
class DryRunRecorder:
    """Thread-local call recorder proving task ordering and zero cloud mutations."""

    executed_stages: list[str] = field(default_factory=list)
    cloud_writes: int = 0
    local_outputs: dict[str, Any] = field(default_factory=dict)


class SoakBoundaries(Protocol):
    """External boundary contract separating offline mocks from live VM adapters."""

    def generate_daily_commerce(self, spec: dict[str, Any]) -> dict[str, Any]: ...
    def load_pg16_commerce(self, spec: dict[str, Any], generated: dict[str, Any]) -> dict[str, Any]: ...
    def extract_bronze_commerce(self, spec: dict[str, Any], pg_loaded: dict[str, Any]) -> dict[str, Any]: ...
    def invoke_weather_cloud_run(self, spec: dict[str, Any]) -> dict[str, Any]: ...
    def run_dbt_soak_candidate(self, spec: dict[str, Any], upstreams: list[dict[str, Any]]) -> dict[str, Any]: ...
    def evaluate_dq_gates(self, spec: dict[str, Any], dbt_build: dict[str, Any]) -> dict[str, Any]: ...
    def publish_wap(self, spec: dict[str, Any], gate_result: dict[str, Any]) -> dict[str, Any]: ...
    def persist_run_metadata(
        self, spec: dict[str, Any], publish_result: dict[str, Any] | None
    ) -> dict[str, Any]: ...
    def notify_status(self, metadata: dict[str, Any]) -> dict[str, Any]: ...


def validate_soak_bucket(
    bucket_name: str,
    *,
    project_id: str,
    run_token: str,
) -> str:
    """Fail closed unless bucket_name equals <project_id>-dataforge-m5-<run_token>."""
    cleaned_project = project_id.strip()
    if not _GCP_PROJECT_ID_RE.fullmatch(cleaned_project):
        raise SoakBoundaryError(f"invalid GCP project_id for M5 soak bucket: {project_id!r}")
    cleaned_token = run_token.strip()
    if not _SOAK_RUN_TOKEN_RE.fullmatch(cleaned_token):
        raise SoakBoundaryError(f"invalid 8-char M5 soak run_token: {run_token!r}")

    cleaned = bucket_name.strip()
    if (
        not cleaned
        or "-bronze" in cleaned
        or "tfstate" in cleaned
        or "cloudbuild" in cleaned
        or cleaned.startswith("dataforge-m3-")
    ):
        raise SoakBoundaryError(f"refusing write to protected/external bucket: {cleaned!r}")
    expected = f"{cleaned_project}-dataforge-m5-{cleaned_token}"
    if cleaned != expected:
        raise SoakBoundaryError(
            f"bucket {cleaned!r} must exactly match isolated M5 bucket {expected!r}"
        )
    return cleaned


def validate_weather_cloud_run_job(job_name: str) -> str:
    """Allow execution strictly against the isolated m5-weather-<token> Cloud Run job."""
    cleaned = job_name.strip()
    if not WEATHER_JOB_RE.fullmatch(cleaned):
        raise SoakBoundaryError(
            f"refusing Cloud Run submission outside isolated m5-weather-<token> job: {cleaned!r}"
        )
    return cleaned


def evaluate_pre_materialization_scalar(
    row_count: int,
    *,
    source_name: str,
    allow_empty: bool = False,
) -> None:
    """Fail closed before dbt/target mutation when a required source is negative or empty."""
    if row_count < 0:
        raise ValueError(f"{source_name} scalar count cannot be negative: {row_count}")
    if row_count == 0 and not allow_empty:
        raise ValueError(f"pre-materialization check rejected empty source {source_name}")


def reconcile_typed_equality(expected: Any, actual: Any) -> bool:
    """Compare typed control values with exact NULL, Decimal scale, and date semantics."""
    if expected is None or actual is None:
        return expected is None and actual is None
    if isinstance(expected, bool) or isinstance(actual, bool):
        return type(expected) is type(actual) and expected == actual
    if isinstance(expected, Decimal) and isinstance(actual, Decimal):
        return expected == actual
    if isinstance(expected, datetime) and isinstance(actual, datetime):
        return expected == actual
    if isinstance(expected, date) and isinstance(actual, date):
        return expected == actual
    return bool(type(expected) is type(actual) and expected == actual)


def classify_gate_verdicts(
    checks: list[GateCheckOutcome],
    *,
    dq_mode: str = "enforce",
) -> dict[str, Any]:
    """Decide whether P1 safety and P2 advisory outcomes block publication.

    P1 (``ENFORCED_SAFETY``) failures block in every mode. P2 (``SHADOW_ADVISORY``)
    failures are recorded as WARN and block only in the strict ``block`` mode.
    ``warn`` makes the same decision as the default ``enforce``; it remains valid
    because existing diagnostic runs pass it explicitly.
    """
    if dq_mode not in {"enforce", "warn", "block"}:
        raise ValueError("dq_mode must be 'enforce', 'warn', or 'block'")
    safety_failures: list[str] = []
    shadow_failures: list[str] = []
    for item in checks:
        is_enforced = (
            item.category == "ENFORCED_SAFETY" or item.check_id in ENFORCED_SAFETY_RULES
        )
        if not item.passed:
            if is_enforced:
                safety_failures.append(item.check_id)
            else:
                shadow_failures.append(item.check_id)
    blocking = bool(safety_failures) or (
        dq_mode == "block" and bool(shadow_failures)
    )
    return {
        "enforced_safety_verdict": "FAIL" if safety_failures else "PASS",
        "shadow_dq_verdict": "WARN" if shadow_failures else "PASS",
        "safety_failures": safety_failures,
        "shadow_failures": shadow_failures,
        "publication_blocked": blocking,
    }


def apply_wap_publication_or_noop(
    *,
    existing_checkpoint: WapCheckpointState | None,
    run_id: str,
    business_date: str,
    content_hash: str,
    gate_summary: dict[str, Any],
    next_version: str,
) -> tuple[WapCheckpointState, str]:
    """Perform idempotent NO_OP replay or convergent candidate->live pointer update."""
    if gate_summary.get("publication_blocked"):
        raise SoakBoundaryError(
            "WAP publication aborted: safety/blocking DQ check failed; last-good pointer preserved"
        )
    if (
        existing_checkpoint is not None
        and existing_checkpoint.published
        and existing_checkpoint.content_hash == content_hash
    ):
        return existing_checkpoint, "NO_OP"
    updated = WapCheckpointState(
        run_id=run_id,
        business_date=business_date,
        content_hash=content_hash,
        publication_version=next_version,
        published=True,
    )
    return updated, "PUBLISHED"


class MockSoakBoundaries:
    """Offline mocked-boundary implementation for laptop DAG ordering & dry-run verification."""

    def __init__(
        self,
        recorder: DryRunRecorder | None = None,
        *,
        gate_checks_override: list[GateCheckOutcome] | None = None,
    ) -> None:
        self.recorder = recorder or DryRunRecorder()
        self.gate_checks_override = gate_checks_override

    @staticmethod
    def _envelope(payload: dict[str, Any]) -> dict[str, Any]:
        raw_env = payload.get("run_envelope")
        if isinstance(raw_env, dict):
            return dict(raw_env)
        return dict(payload)

    @staticmethod
    def _aggregate_upstreams(
        envelope: dict[str, Any], upstreams: list[dict[str, Any]]
    ) -> dict[str, Any]:
        commerce_rows = 0
        weather_rows = 0
        expected_controls = dict(envelope.get("expected_controls") or {})
        job_ids: list[str] = []
        for item in upstreams:
            if not isinstance(item, dict):
                continue
            stage = str(item.get("stage", ""))
            if stage == "commerce_incremental_extract_bronze":
                commerce_rows = int(item.get("rows_extracted", 0))
                raw_expected = item.get("expected_controls")
                if isinstance(raw_expected, dict):
                    expected_controls.update(raw_expected)
            elif stage == "weather_cloud_run":
                weather_rows = int(item.get("weather_rows", 0))
                raw_expected = item.get("expected_controls")
                if isinstance(raw_expected, dict):
                    expected_controls.update(raw_expected)
                if item.get("job_name"):
                    job_ids.append(str(item["job_name"]))
            if item.get("job_id"):
                job_ids.append(str(item["job_id"]))
        if "commerce_orders" not in expected_controls:
            from dataforge.generator_v2.daily import expected_daily_order_count
            from dataforge.generator_v2.profiles import PROFILES
            from dataforge.weather import CITY_LOCATIONS

            business_date = date.fromisoformat(str(envelope["business_date"]))
            expected_controls["commerce_orders"] = expected_daily_order_count(
                business_date, PROFILES["daily"]
            )
            expected_controls.setdefault("weather_rows", len(CITY_LOCATIONS))
        actual_controls = {
            "commerce_orders": commerce_rows,
            "weather_rows": weather_rows,
        }
        layer_counts = {
            "raw": commerce_rows + weather_rows,
            "core": commerce_rows + weather_rows,
            "marts": commerce_rows + weather_rows,
            "dq": 1,
        }
        return {
            "expected_controls": expected_controls,
            "actual_controls": actual_controls,
            "layer_counts": layer_counts,
            "job_ids": job_ids or ["dry-run-no-cloud-job"],
        }

    def _record(self, stage: str, payload: dict[str, Any]) -> dict[str, Any]:
        self.recorder.executed_stages.append(stage)
        self.recorder.local_outputs[stage] = payload
        return payload

    def generate_daily_commerce(self, spec: dict[str, Any]) -> dict[str, Any]:
        from dataforge.generator_v2.daily import expected_daily_order_count
        from dataforge.generator_v2.profiles import PROFILES

        expected_orders = expected_daily_order_count(
            date.fromisoformat(str(spec["business_date"])), PROFILES["daily"]
        )
        evaluate_pre_materialization_scalar(expected_orders, source_name="commerce_generator_daily")
        return self._record(
            "commerce_generator_daily",
            {
                **spec,
                "stage": "commerce_generator_daily",
                "orders_generated": expected_orders,
                "expected_controls": {
                    "commerce_orders": expected_orders,
                    "weather_rows": len(CITY_LOCATIONS),
                },
                "status": "DRY_RUN_SKELETON",
            },
        )

    def load_pg16_commerce(self, spec: dict[str, Any], generated: dict[str, Any]) -> dict[str, Any]:
        rows = int(generated.get("orders_generated", 0))
        evaluate_pre_materialization_scalar(rows, source_name="commerce_pg16_load")
        return self._record(
            "commerce_pg16_load",
            {
                **spec,
                "stage": "commerce_pg16_load",
                "pg_database": "commerce_source",
                "rows_loaded": rows,
                "status": "DRY_RUN_SKELETON",
            },
        )

    def extract_bronze_commerce(
        self, spec: dict[str, Any], pg_loaded: dict[str, Any]
    ) -> dict[str, Any]:
        rows = int(pg_loaded.get("rows_loaded", 0))
        evaluate_pre_materialization_scalar(rows, source_name="commerce_incremental_extract_bronze")
        return self._record(
            "commerce_incremental_extract_bronze",
            {
                **spec,
                "stage": "commerce_incremental_extract_bronze",
                "rows_extracted": rows,
                "bronze_prefix": f"bronze/commerce/{spec['run_id']}/",
                "status": "DRY_RUN_SKELETON",
            },
        )

    def invoke_weather_cloud_run(self, spec: dict[str, Any]) -> dict[str, Any]:
        validate_weather_cloud_run_job("m5-weather-m5token1")
        return self._record(
            "weather_cloud_run",
            {
                **spec,
                "stage": "weather_cloud_run",
                "job_name": "m5-weather-m5token1",
                "weather_rows": len(CITY_LOCATIONS),
                "expected_controls": {"weather_rows": len(CITY_LOCATIONS)},
                "status": "DRY_RUN_SKELETON",
            },
        )

    def run_dbt_soak_candidate(
        self, spec: dict[str, Any], upstreams: list[dict[str, Any]]
    ) -> dict[str, Any]:
        for ds in ("m_soak_raw", "m_soak_core", "m_soak_marts", "m_soak_dq"):
            validate_soak_dataset(ds)
        envelope = self._envelope(spec)
        telemetry = self._aggregate_upstreams(envelope, upstreams)
        dq_mode = str(envelope.get("dq_mode") or spec.get("dq_mode") or "enforce")
        return self._record(
            "dbt_candidate_build",
            {
                "run_id": spec["run_id"],
                "dag_run_id": spec["dag_run_id"],
                "logical_date": spec["logical_date"],
                "business_date": spec["business_date"],
                "run_envelope": envelope,
                "dq_mode": dq_mode,
                "upstream": len(upstreams),
                "target": "m_soak",
                **telemetry,
                "dry_run": bool(envelope.get("dry_run", spec.get("dry_run", True))),
                "status": "DRY_RUN_SKELETON",
            },
        )

    def evaluate_dq_gates(self, spec: dict[str, Any], dbt_build: dict[str, Any]) -> dict[str, Any]:
        envelope = self._envelope(spec if ("run_envelope" in spec or "dq_mode" in spec) else dbt_build)
        dq_mode = str(envelope.get("dq_mode") or spec.get("dq_mode") or dbt_build.get("dq_mode") or "enforce")
        actual_controls = dict(dbt_build.get("actual_controls") or {})
        expected_controls = dict(dbt_build.get("expected_controls") or {})
        completeness_ok = (
            evaluate_run_completeness(
                expected_controls,
                actual_controls,
                explicit_flag=True,
            )
            if expected_controls
            else True
        )
        checks = (
            list(self.gate_checks_override)
            if self.gate_checks_override is not None
            else [
                GateCheckOutcome("SAFETY_EMPTY_SOURCE", completeness_ok, "ENFORCED_SAFETY"),
                GateCheckOutcome("SAFETY_DUPLICATE_PK", True, "ENFORCED_SAFETY"),
                GateCheckOutcome("G0_FRESHNESS", True, "SHADOW_ADVISORY"),
                GateCheckOutcome("G1_RECONCILIATION", True, "SHADOW_ADVISORY"),
                GateCheckOutcome("G2_QUALITY", True, "SHADOW_ADVISORY"),
            ]
        )
        summary = classify_gate_verdicts(checks, dq_mode=dq_mode)
        gate_verdicts = {
            c.check_id: ("PASS" if c.passed else ("FAIL" if c.category == "ENFORCED_SAFETY" else "WARN"))
            for c in checks
        }
        return self._record(
            "dq_gates_enforce",
            {
                **dbt_build,
                **summary,
                "run_envelope": envelope,
                "dq_mode": dq_mode,
                "completeness_ok": completeness_ok,
                "gate_verdicts": gate_verdicts,
                "g0": "DRY_RUN",
                "g1": "DRY_RUN",
                "g2": "DRY_RUN",
                "mode": dq_mode,
                "dry_run": bool(envelope.get("dry_run", dbt_build.get("dry_run", True))),
                "status": "DRY_RUN_SKELETON",
            },
        )

    def publish_wap(self, spec: dict[str, Any], gate_result: dict[str, Any]) -> dict[str, Any]:
        envelope = self._envelope(gate_result if "run_envelope" in gate_result else spec)
        if gate_result.get("publication_blocked"):
            raise SoakBoundaryError(
                "Dry-run aborted on P1 safety failure or P2 failure under dq_mode=block"
            )
        return self._record(
            "wap_publish",
            {
                **gate_result,
                "run_envelope": envelope,
                "run_id": spec["run_id"],
                "published": False,
                "publication_mode": "DRY_RUN_NO_WRITE",
                "publication_version": "dry-run-no-write",
                "status": "DRY_RUN_SKELETON",
            },
        )

    def persist_run_metadata(
        self, spec: dict[str, Any], publish_result: dict[str, Any] | None
    ) -> dict[str, Any]:
        envelope = self._envelope(spec)
        now_utc = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
        started_at = str(envelope.get("started_at") or now_utc)
        ended_at = now_utc
        failure_result = publish_result is None or (
            publish_result.get("status") in {"FAILED", "TIMEOUT"}
            or bool(publish_result.get("error"))
        )

        if publish_result is None:
            raw_upstream_status = str(spec.get("upstream_status") or "FAILED")
            status = raw_upstream_status if raw_upstream_status in {"FAILED", "TIMEOUT"} else "FAILED"
            error_msg: str | None = str(
                spec.get("upstream_error") or "upstream stage failed or timed out before wap_publish"
            )
            enforced_safety = "FAIL"
            shadow_dq = "PASS"
            published_flag = False
            published_at: str | None = None
            publication_version = "unpublished"
            layer_counts = dict(spec.get("layer_counts") or {"raw": 0, "core": 0, "marts": 0, "dq": 0})
            expected_controls = dict(envelope.get("expected_controls") or {})
            actual_controls = dict(
                spec.get("actual_controls") or {"commerce_orders": 0, "weather_rows": 0}
            )
            gate_verdicts = dict(
                spec.get("upstream_gate_verdicts")
                or spec.get("gate_verdicts")
                or {"UPSTREAM_EXECUTION": status}
            )
            job_ids = list(spec.get("job_ids") or [])
            completeness_ok = False
        elif failure_result:
            status = (
                str(publish_result["status"])
                if publish_result.get("status") in {"FAILED", "TIMEOUT"}
                else "FAILED"
            )
            error_msg = str(publish_result.get("error") or f"upstream reported {status}")
            enforced_safety = str(publish_result.get("enforced_safety_verdict") or "FAIL")
            shadow_dq = str(publish_result.get("shadow_dq_verdict") or "PASS")
            published_flag = False
            published_at = None
            publication_version = str(publish_result.get("publication_version") or "unpublished")
            layer_counts = dict(publish_result.get("layer_counts") or {})
            expected_controls = dict(
                publish_result.get("expected_controls")
                or envelope.get("expected_controls")
                or {}
            )
            actual_controls = dict(publish_result.get("actual_controls") or {})
            gate_verdicts = dict(publish_result.get("gate_verdicts") or {})
            job_ids = list(publish_result.get("job_ids") or [])
            completeness_ok = False
        else:
            dry_run = bool(envelope.get("dry_run", spec.get("dry_run", True)))
            status = "DRY_RUN_SKELETON" if dry_run else "SUCCESS"
            error_msg = None
            enforced_safety = str(publish_result.get("enforced_safety_verdict", "PASS"))
            shadow_dq = str(publish_result.get("shadow_dq_verdict", "PASS"))
            published_flag = bool(publish_result.get("published", False))
            published_at = publish_result.get("published_at")
            publication_version = str(
                publish_result.get("publication_version") or "dry-run-no-write"
            )
            layer_counts = dict(publish_result.get("layer_counts") or {})
            expected_controls = dict(
                publish_result.get("expected_controls")
                or envelope.get("expected_controls")
                or {}
            )
            actual_controls = dict(publish_result.get("actual_controls") or {})
            gate_verdicts = dict(publish_result.get("gate_verdicts") or {})
            job_ids = list(publish_result.get("job_ids") or ["dry-run-no-cloud-job"])
            completeness_ok = evaluate_run_completeness(
                expected_controls or None,
                actual_controls or None,
                explicit_flag=bool(publish_result.get("completeness_ok", False)),
            )

        # Also enforce non-None terminal upstream status if upstream failed/timed out after a partial result
        upstream_override = str(spec.get("upstream_status") or "")
        if upstream_override in {"FAILED", "TIMEOUT"} and status not in {"FAILED", "TIMEOUT"}:
            status = upstream_override
            error_msg = str(spec.get("upstream_error") or f"upstream ended in {upstream_override}")
            enforced_safety = "FAIL"
            completeness_ok = False
            has_live_publish = bool(
                published_flag
                or published_at is not None
                or publication_version not in {"", "dry-run-no-write", "unpublished"}
            )
            if not has_live_publish:
                published_flag = False
                published_at = None
                publication_version = "unpublished"

        record = {
            "run_id": spec["run_id"],
            "dag_run_id": spec["dag_run_id"],
            "logical_date": spec["logical_date"],
            "business_date": spec["business_date"],
            "run_classification": envelope.get("run_classification", "SCHEDULED"),
            "slo_qualifying": bool(envelope.get("slo_qualifying", True)),
            "is_late_recovery": bool(envelope.get("is_late_recovery", False)),
            "started_at": started_at,
            "ended_at": ended_at,
            "published_at": published_at,
            "slo_deadline_ict": envelope.get("slo_deadline_ict"),
            "slo_deadline_utc": envelope.get("slo_deadline_utc"),
            "completeness_ok": completeness_ok,
            "layer_counts_json": json.dumps(layer_counts, sort_keys=True),
            "expected_controls_json": json.dumps(expected_controls, sort_keys=True),
            "actual_controls_json": json.dumps(actual_controls, sort_keys=True),
            "gate_verdicts_json": json.dumps(gate_verdicts, sort_keys=True),
            "job_ids_json": json.dumps(job_ids, sort_keys=True),
            "enforced_safety_verdict": enforced_safety,
            "shadow_dq_verdict": shadow_dq,
            "publication_version": publication_version,
            "status": status,
            "error": error_msg,
            "billed_bytes": int(
                (publish_result or {}).get("billed_bytes", 0)
            ),
            "slot_ms": int((publish_result or {}).get("slot_ms", 0)),
            "head_sha": str(envelope.get("head_sha") or "local-dry-run"),
            "image_digest": str(envelope.get("image_digest") or "local-dry-run"),
            "contract_version": "1.0.0",
            "estimated_cost_usd": float(
                (publish_result or {}).get("estimated_cost_usd", 0.0)
            ),
            "destination": "m_soak_dq.run_metadata",
            "published": published_flag,
            "dq_mode": str(envelope.get("dq_mode") or spec.get("dq_mode") or "enforce"),
            "dry_run": bool(envelope.get("dry_run", spec.get("dry_run", True))),
        }
        return self._record("write_run_metadata", record)

    def notify_status(self, metadata: dict[str, Any] | None) -> dict[str, Any]:
        if metadata is None:
            event = build_soak_log_payload(
                event_type="SOAK_HEARTBEAT",
                severity="ERROR",
                run_id=None,
                status="FAILED",
                notified=False,
                cloud_writes=0,
            )
            self._record("notify_soak_status", event)
            raise SoakBoundaryError("Mock notifier received empty metadata after upstream failure")

        status = str(metadata.get("status", ""))
        if status in {"FAILED", "TIMEOUT"}:
            event = build_soak_log_payload(
                event_type="SOAK_HEARTBEAT",
                severity="ERROR",
                run_id=metadata.get("run_id"),
                status=status,
                error=metadata.get("error"),
                notified=False,
                cloud_writes=0,
            )
            self._record("notify_soak_status", event)
            raise SoakBoundaryError(
                f"soak DAG run ended in {status}: {metadata.get('error') or 'upstream failure'}"
            )
        if status != "DRY_RUN_SKELETON":
            raise SoakBoundaryError("Mock notifier refuses non-dry-run metadata payload")
        return self._record(
            "notify_soak_status",
            build_soak_log_payload(
                event_type="SOAK_HEARTBEAT",
                severity="INFO",
                run_id=metadata["run_id"],
                status="DRY_RUN_SKELETON",
                notified=False,
                cloud_writes=0,
            ),
        )


def require_authorized_live_boundaries() -> SoakBoundaries:
    """Fail closed when dry_run=False outside an authorized isolated soak VM."""
    mode = os.environ.get("DATAFORGE_SOAK_EXECUTION_MODE", "").strip()
    if mode != "authorized_vm":
        raise NotImplementedError(
            "M5.2 live soak task adapters require DATAFORGE_SOAK_EXECUTION_MODE=authorized_vm "
            "with F1-approved soak resources"
        )
    project_id = os.environ.get("DATAFORGE_GCP_PROJECT_ID", "").strip()
    token = os.environ.get("DATAFORGE_SOAK_TOKEN", "").strip()
    if not project_id or not re.fullmatch(r"[a-z0-9]{8}", token):
        raise SoakBoundaryError("Live mode requires valid DATAFORGE_GCP_PROJECT_ID and 8-char DATAFORGE_SOAK_TOKEN")
    for forbidden in PROTECTED_DATASETS:
        if os.environ.get("DATAFORGE_SOAK_TARGET_DATASET", "") == forbidden:
            raise SoakBoundaryError(f"Live mode refused protected dataset: {forbidden}")
    # Import lazily: live.py reuses helpers from this module, while the DAG only
    # needs the authorized boundary after the live-mode guards above pass.
    from dataforge.soak.live import LiveSoakBoundaries

    return LiveSoakBoundaries(
        project_id=project_id,
        run_token=token,
        region=os.environ.get("DATAFORGE_SOAK_REGION", "us-central1"),
        bucket_name=os.environ.get("DATAFORGE_SOAK_BUCKET") or None,
        r_timestamp=os.environ.get("DATAFORGE_SOAK_R_TIMESTAMP") or None,
        soak_start_date=os.environ.get("DATAFORGE_SOAK_START_DATE") or None,
    )


def build_fallback_run_spec(context: dict[str, Any] | None) -> dict[str, Any]:
    """Build deterministic fallback metadata coordinates when resolve_soak_run failed."""
    ctx = context or {}
    dag_run = ctx.get("dag_run")
    params = ctx.get("params") or {}
    conf = getattr(dag_run, "conf", None)
    conf_map = conf if isinstance(conf, dict) else {}
    dag_run_id = str(getattr(dag_run, "run_id", None) or "unknown_dag_run")
    run_type = normalize_enum_text(getattr(dag_run, "run_type", None), default="scheduled")
    is_recovery = bool(conf_map.get("is_recovery", params.get("is_recovery", False)))
    raw_recovery_biz = conf_map.get("recovery_business_date", params.get("recovery_business_date"))
    raw_logical = ctx.get("logical_date") or getattr(dag_run, "logical_date", None)
    ict_tz = ZoneInfo(SOAK_TIMEZONE)
    if isinstance(raw_logical, datetime):
        localized = (
            raw_logical.astimezone(ict_tz)
            if raw_logical.tzinfo is not None
            else raw_logical.replace(tzinfo=ict_tz)
        )
        logical_dt = localized.date()
    elif isinstance(raw_logical, date):
        logical_dt = raw_logical
    else:
        logical_dt = datetime.now(ict_tz).date()

    business_dt = logical_dt - timedelta(days=1)
    if is_recovery and isinstance(raw_recovery_biz, str) and re.fullmatch(r"\d{4}-\d{2}-\d{2}", raw_recovery_biz.strip()):
        try:
            parsed_biz = date.fromisoformat(raw_recovery_biz.strip())
            if parsed_biz <= logical_dt:
                business_dt = parsed_biz
        except ValueError:
            pass
    run_id = derive_run_id(dag_run_id, logical_dt)
    if run_type == "scheduled":
        classification = "SCHEDULED"
        dl_ict, dl_utc = compute_slo_deadline(logical_dt)
        dl_ict_str: str | None = dl_ict.isoformat()
        dl_utc_str: str | None = dl_utc.isoformat().replace("+00:00", "Z")
    elif is_recovery:
        classification = "RECOVERY"
        if isinstance(raw_logical, datetime) and raw_logical.tzinfo is not None and raw_logical.astimezone(ict_tz).hour == 9 and raw_logical.astimezone(ict_tz).minute == 0:
            dl_ict, dl_utc = compute_slo_deadline(logical_dt)
            dl_ict_str = dl_ict.isoformat()
            dl_utc_str = dl_utc.isoformat().replace("+00:00", "Z")
        else:
            dl_ict_str = None
            dl_utc_str = None
    else:
        classification = "OFF_SLO_DIAGNOSTIC"
        dl_ict_str = None
        dl_utc_str = None

    envelope = {
        "run_id": run_id,
        "dag_run_id": dag_run_id,
        "logical_date": logical_dt.isoformat(),
        "business_date": business_dt.isoformat(),
        "started_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "run_classification": classification,
        "slo_qualifying": False,
        "is_late_recovery": is_recovery,
        "slo_deadline_ict": dl_ict_str,
        "slo_deadline_utc": dl_utc_str,
        "dq_mode": str(conf_map.get("dq_mode", params.get("dq_mode", "enforce"))),
        "dry_run": bool(conf_map.get("dry_run", params.get("dry_run", True))),
        "expected_controls": {},
        "head_sha": os.environ.get("DATAFORGE_HEAD_SHA", "local-dry-run"),
        "image_digest": os.environ.get("DATAFORGE_IMAGE_DIGEST", "local-dry-run"),
        "resolver_failed": True,
    }
    return {
        **envelope,
        "run_envelope": dict(envelope),
    }


def derive_upstream_terminal_outcome(
    context: dict[str, Any] | None,
    *,
    spec_payload_missing: bool = False,
    max_xcom_attempts: int = 2,
    poll_delay_s: float = 0.0,
    sleep_fn: Any = None,
) -> tuple[str | None, str | None, dict[str, str]]:
    """Read current-run states/events through Airflow 3.4 Task SDK APIs.

    Under Airflow LocalExecutor, an upstream task's ``on_failure_callback`` may
    still be flushing ``soak_terminal_event`` XCom when ``write_run_metadata``
    (``trigger_rule="all_done"``) reads upstream states. A short bounded re-read
    helps capture transient late callback XComs; if it still misses, only
    status classification degrades fail-closed from ``TIMEOUT`` to ``FAILED``
    while ``enforced_safety_verdict='FAIL'``, ``notify_soak_status`` failure,
    and ``DagRun`` failure remain intact.
    """
    ctx = context or {}
    dag_run = ctx.get("dag_run")
    current_ti = ctx.get("task_instance")
    # These are the DAG's owned upstream ids, not an ORM DagRun query.
    task_ids = {"resolve_soak_run", "dbt_candidate_build", "dq_gates_enforce", "wap_publish"}
    task_ids.update(
        task_id
        for stages in resolve_domain_stage_tasks(DOMAINS).values()
        for task_id in stages
    )
    run_id = str(ctx.get("run_id") or getattr(dag_run, "run_id", "") or "")
    dag_id = str(getattr(current_ti, "dag_id", None) or getattr(dag_run, "dag_id", "") or "")
    states: dict[str, Any] = {}
    state_error: str | None = None
    get_states = getattr(current_ti, "get_task_states", None)
    if callable(get_states) and run_id and dag_id:
        try:
            response = get_states(dag_id=dag_id, run_ids=[run_id], task_ids=sorted(task_ids))
            run_states = response.get(run_id, {})
            if not isinstance(run_states, dict):
                raise TypeError("invalid task-state response")
            states = run_states
        except Exception as exc:
            # Keep a complete failed metadata row; do not leak server messages.
            state_error = type(exc).__name__

    failed_tasks: list[str] = []
    upstream_failed_tasks: list[str] = []
    timeout_tasks: list[str] = []
    exc_notes: list[str] = []
    verdicts: dict[str, str] = {}

    for task_id in sorted(task_ids):
        state = normalize_enum_text(states.get(task_id))
        # A successful rerun supersedes an old callback event from a cleared attempt.
        if state == "success":
            continue
        callback_event: Any = None
        pull_fn = getattr(current_ti, "xcom_pull", None) if current_ti is not None else None
        if callable(pull_fn):
            attempts = max(1, min(max_xcom_attempts, 3)) if state == "failed" else 1
            wait_fn = sleep_fn or time.sleep
            for attempt in range(attempts):
                try:
                    callback_event = pull_fn(task_ids=task_id, key="soak_terminal_event")
                except Exception as exc:
                    state_error = type(exc).__name__
                    break
                if callback_event is not None:
                    break
                if attempt + 1 < attempts and poll_delay_s > 0:
                    wait_fn(poll_delay_s)
        event = callback_event if isinstance(callback_event, dict) else {}
        if event.get("task_id") not in {None, task_id}:
            event = {}
        err_cls = str(event.get("error_class") or "")
        if event.get("timed_out") is True or "timeout" in err_cls.lower():
            timeout_tasks.append(task_id)
            verdicts[task_id] = "TIMEOUT"
            exc_notes.append(f"{task_id}:{err_cls or 'timeout callback'}")
        elif state == "failed" or event:
            failed_tasks.append(task_id)
            verdicts[task_id] = "FAILED"
            if err_cls:
                exc_notes.append(f"{task_id}:{err_cls}")
        elif state == "upstream_failed":
            upstream_failed_tasks.append(task_id)
            verdicts[task_id] = "UPSTREAM_FAILED"

    if state_error:
        failed_tasks.append("UPSTREAM_STATE_READ")
        verdicts["UPSTREAM_STATE_READ"] = "FAILED"
        exc_notes.append(f"UPSTREAM_STATE_READ:{state_error}")

    dag_state = normalize_enum_text(getattr(dag_run, "state", None))
    if timeout_tasks or dag_state in {"timeout", "timed_out"}:
        summary = ", ".join(timeout_tasks or ["dag_run"])
        detail = f" ({', '.join(exc_notes)})" if exc_notes else ""
        return "TIMEOUT", f"upstream timeout in {summary}{detail}", verdicts

    if failed_tasks or upstream_failed_tasks or spec_payload_missing:
        if spec_payload_missing and "resolve_soak_run" not in failed_tasks:
            failed_tasks = ["resolve_soak_run", *failed_tasks]
            verdicts.setdefault("resolve_soak_run", "FAILED")
        parts: list[str] = []
        if failed_tasks:
            parts.append(f"failed={','.join(failed_tasks)}")
        if upstream_failed_tasks:
            parts.append(f"upstream_failed={','.join(upstream_failed_tasks)}")
        if exc_notes:
            parts.append(f"errors={','.join(exc_notes)}")
        return "FAILED", "upstream task failure: " + "; ".join(parts), verdicts

    return None, None, {}
