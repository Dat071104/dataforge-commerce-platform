"""Bounded domain/runtime adapters and safety checks for the M5.2 soak platform."""

from __future__ import annotations

import os
import re
from dataclasses import dataclass, field
from datetime import date, datetime
from decimal import Decimal
from typing import Any, Protocol

from dataforge.soak.platform import PROTECTED_DATASETS, validate_soak_dataset

SOAK_BUCKET_RE = re.compile(r"^dataforge-m5-[a-z0-9]{8}$|^P-dataforge-m5-[a-z0-9]{8}$")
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
    def persist_run_metadata(self, spec: dict[str, Any], publish_result: dict[str, Any]) -> dict[str, Any]: ...
    def notify_status(self, metadata: dict[str, Any]) -> dict[str, Any]: ...


def validate_soak_bucket(bucket_name: str) -> str:
    """Fail closed if a bronze/manifest upload targets any protected or non-M5 bucket."""
    cleaned = bucket_name.strip()
    if (
        not cleaned
        or "-bronze" in cleaned
        or "tfstate" in cleaned
        or "cloudbuild" in cleaned
        or cleaned.startswith("dataforge-m3-")
    ):
        raise SoakBoundaryError(f"refusing write to protected/external bucket: {cleaned!r}")
    if not SOAK_BUCKET_RE.fullmatch(cleaned):
        raise SoakBoundaryError(f"bucket {cleaned!r} must match isolated M5 bucket naming")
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
    dq_mode: str = "warn",
) -> dict[str, Any]:
    """Separate blocking safety invariants from shadow/advisory DQ quality verdicts."""
    if dq_mode not in {"warn", "block"}:
        raise ValueError("dq_mode must be 'warn' or 'block'")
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
    blocking = bool(safety_failures) or (dq_mode == "block" and bool(shadow_failures))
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
    """Perform idempotent NO_OP replay or atomic candidate->live pointer update."""
    if gate_summary.get("publication_blocked"):
        raise SoakBoundaryError(
            "WAP publication aborted: safety/blocking DQ check failed; last-good pointer preserved"
        )
    if (
        existing_checkpoint is not None
        and existing_checkpoint.published
        and existing_checkpoint.business_date == business_date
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

    def __init__(self, recorder: DryRunRecorder | None = None) -> None:
        self.recorder = recorder or DryRunRecorder()

    def _record(self, stage: str, payload: dict[str, Any]) -> dict[str, Any]:
        self.recorder.executed_stages.append(stage)
        self.recorder.local_outputs[stage] = payload
        return payload

    def generate_daily_commerce(self, spec: dict[str, Any]) -> dict[str, Any]:
        expected_orders = 120
        evaluate_pre_materialization_scalar(expected_orders, source_name="commerce_generator_daily")
        return self._record(
            "commerce_generator_daily",
            {
                **spec,
                "stage": "commerce_generator_daily",
                "orders_generated": expected_orders,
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
                "weather_rows": 3,
                "status": "DRY_RUN_SKELETON",
            },
        )

    def run_dbt_soak_candidate(
        self, spec: dict[str, Any], upstreams: list[dict[str, Any]]
    ) -> dict[str, Any]:
        for ds in ("m_soak_raw", "m_soak_core", "m_soak_marts", "m_soak_dq"):
            validate_soak_dataset(ds)
        return self._record(
            "dbt_candidate_build",
            {
                "run_id": spec["run_id"],
                "dag_run_id": spec["dag_run_id"],
                "logical_date": spec["logical_date"],
                "business_date": spec["business_date"],
                "upstream": len(upstreams),
                "target": "m_soak",
                "dry_run": True,
                "status": "DRY_RUN_SKELETON",
            },
        )

    def evaluate_dq_gates(self, spec: dict[str, Any], dbt_build: dict[str, Any]) -> dict[str, Any]:
        checks = [
            GateCheckOutcome("SAFETY_EMPTY_SOURCE", True, "ENFORCED_SAFETY"),
            GateCheckOutcome("SAFETY_DUPLICATE_PK", True, "ENFORCED_SAFETY"),
            GateCheckOutcome("G0_FRESHNESS", True, "SHADOW_ADVISORY"),
            GateCheckOutcome("G1_RECONCILIATION", True, "SHADOW_ADVISORY"),
            GateCheckOutcome("G2_QUALITY", True, "SHADOW_ADVISORY"),
        ]
        summary = classify_gate_verdicts(checks, dq_mode=str(spec.get("dq_mode", "warn")))
        return self._record(
            "dq_gates_shadow",
            {
                **dbt_build,
                **summary,
                "g0": "DRY_RUN",
                "g1": "DRY_RUN",
                "g2": "DRY_RUN",
                "mode": str(spec.get("dq_mode", "warn")),
                "dry_run": True,
                "status": "DRY_RUN_SKELETON",
            },
        )

    def publish_wap(self, spec: dict[str, Any], gate_result: dict[str, Any]) -> dict[str, Any]:
        if gate_result.get("publication_blocked"):
            raise SoakBoundaryError("Dry-run aborted on blocking safety verdict")
        return self._record(
            "wap_publish",
            {
                **gate_result,
                "run_id": spec["run_id"],
                "published": False,
                "publication_mode": "DRY_RUN_NO_WRITE",
                "status": "DRY_RUN_SKELETON",
            },
        )

    def persist_run_metadata(
        self, spec: dict[str, Any], publish_result: dict[str, Any]
    ) -> dict[str, Any]:
        record = {
            "run_id": spec["run_id"],
            "dag_run_id": spec["dag_run_id"],
            "logical_date": spec["logical_date"],
            "business_date": spec["business_date"],
            "destination": "m_soak_dq.run_metadata",
            "published": bool(publish_result.get("published", False)),
            "enforced_safety_verdict": publish_result.get("enforced_safety_verdict", "PASS"),
            "shadow_dq_verdict": publish_result.get("shadow_dq_verdict", "PASS"),
            "slo_deadline_ict": spec.get("slo_deadline_ict"),
            "slo_deadline_utc": spec.get("slo_deadline_utc"),
            "run_classification": spec.get("run_classification", "SCHEDULED"),
            "slo_qualifying": bool(spec.get("slo_qualifying", True)),
            "is_late_recovery": bool(spec.get("is_late_recovery", False)),
            "status": "DRY_RUN_SKELETON",
            "dry_run": True,
        }
        return self._record("write_run_metadata", record)

    def notify_status(self, metadata: dict[str, Any]) -> dict[str, Any]:
        if metadata.get("status") != "DRY_RUN_SKELETON":
            raise SoakBoundaryError("Mock notifier refuses non-dry-run metadata payload")
        return self._record(
            "notify_soak_status",
            {
                "event_type": "SOAK_HEARTBEAT",
                "phase": "m5",
                "run_id": metadata["run_id"],
                "status": "DRY_RUN_SKELETON",
                "notified": False,
                "cloud_writes": 0,
            },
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
    raise NotImplementedError(
        "M5.2 live VM task clients activate only after M5.1 cloud apply and Part B smoke"
    )
