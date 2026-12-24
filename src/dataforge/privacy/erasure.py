"""Plan and locally model a synthetic-only personal-data erasure drill."""

from __future__ import annotations

import re
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Mapping, Sequence

from dataforge.privacy.bigquery_jobs import (
    TERMINAL_ERROR,
    TERMINAL_SUCCESS,
    TERMINAL_UNKNOWN,
    settle_m8_query,
)

ERASURE_RELATIONS = {
    "raw": "restricted_pii.customer_profile",
    "staging": "restricted_pii.customer_profile_restricted",
    "mart": "pii_safe.dim_customer_profile_safe",
    "scd2_snapshot": "restricted_pii.customer_profile_history",
}
BIGQUERY_TIME_TRAVEL_DEFAULT_DAYS = 7
BIGQUERY_TIME_TRAVEL_MIN_DAYS = 2
BIGQUERY_TIME_TRAVEL_MAX_DAYS = 7
BIGQUERY_FAIL_SAFE_DAYS = 7

M8_PRIVACY_DATASET = "m8_privacy"
M8_PRIVACY_TARGETS = (
    ("scd2_snapshot", "snap_customer_profiles"),
    ("gold", "gold_customer_profiles"),
    ("staging", "stg_customer_profiles"),
    ("bronze", "bronze_customer_profiles"),
    ("raw", "raw_customer_profiles"),
)
M8_PRIVACY_LABELS = {
    "team": "dataforge",
    "phase": "m8",
    "purpose": "m8-privacy",
    "ttl": "2026-12-24",
    "managed_by": "dataforge",
}
M8_MAXIMUM_BYTES_BILLED = 5 * 1024**3
M8_QUERY_TIMEOUT_SECONDS = 480
M8_MAX_TABLE_RETENTION_DAYS = 14
M8_M3_M4_SOURCE_RETENTION_CAP_UTC = datetime(2027, 1, 2, tzinfo=timezone.utc)


@dataclass(frozen=True)
class M8ErasureTarget:
    """One exact M8 native table target from the private freeze manifest."""

    layer: str
    project_id: str
    dataset_id: str
    table_id: str
    table_type: str
    labels: Mapping[str, str]
    expires_at: str

    @property
    def resource_id(self) -> str:
        return f"{self.project_id}.{self.dataset_id}.{self.table_id}"


class ErasureDrillError(RuntimeError):
    """Raised when the synthetic erasure fixture does not meet the drill contract."""


class M8ErasureApplyError(ErasureDrillError):
    """A sanitized apply stop with progress and billing reservation state."""

    def __init__(
        self,
        failed_layer: str,
        completed: Sequence[Mapping[str, Any]],
        pending_job_id: str | None = None,
        *,
        job_status: str = TERMINAL_UNKNOWN,
        reservation_bytes: int = 0,
        cancellation_requested: bool = False,
        cancel_error_class: str | None = None,
    ) -> None:
        super().__init__(f"M8 erasure stopped at layer {failed_layer}; job status={job_status}")
        self.failed_layer = failed_layer
        self.completed = tuple(dict(item) for item in completed)
        self.pending_job_id = pending_job_id
        self.job_status = job_status
        self.reservation_bytes = reservation_bytes
        self.cancellation_requested = cancellation_requested
        self.cancel_error_class = cancel_error_class

    @property
    def cancellation_confirmed(self) -> bool | None:
        """Compatibility shim: True means the job reached a settled terminal state (it does not imply
        that a cancellation was issued); None means the state is unproven; use `job_status` instead."""
        if self.job_status in {TERMINAL_SUCCESS, TERMINAL_ERROR}:
            return True
        if self.job_status == TERMINAL_UNKNOWN:
            return None
        return False


def _validate_m8_identifier(value: object, kind: str) -> str:
    patterns = {
        "project": r"[a-z][a-z0-9-]{4,28}[a-z0-9]",
        "dataset": r"[A-Za-z_][A-Za-z0-9_]{0,1023}",
        "table": r"[A-Za-z_][A-Za-z0-9_]{0,1023}",
    }
    if not isinstance(value, str) or not re.fullmatch(patterns[kind], value):
        raise ErasureDrillError(f"malformed M8 {kind} identifier")
    return value


def _parse_expiration(value: str) -> datetime:
    if not isinstance(value, str):
        raise ErasureDrillError("M8 table expiry is missing from the frozen manifest")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise ErasureDrillError("M8 table expiry is malformed") from exc
    if parsed.tzinfo is None:
        raise ErasureDrillError("M8 table expiry must include a UTC offset")
    return parsed.astimezone(timezone.utc)


def m8_targets_from_manifest(manifest: Mapping[str, Any]) -> tuple[M8ErasureTarget, ...]:
    """Build and validate the exact five-table target set from the private freeze file."""
    if manifest.get("subphase") not in {"M8.1+M8.2", "M8.1"}:
        raise ErasureDrillError("private M8 freeze manifest has an unexpected subphase")
    project_id = _validate_m8_identifier(manifest.get("project_id"), "project")
    dataset_id = _validate_m8_identifier(M8_PRIVACY_DATASET, "dataset")
    datasets = manifest.get("datasets")
    if not isinstance(datasets, list):
        raise ErasureDrillError("private M8 freeze manifest has no dataset list")
    privacy_dataset = next(
        (
            item
            for item in datasets
            if isinstance(item, Mapping) and item.get("dataset_id") == dataset_id
        ),
        None,
    )
    if not isinstance(privacy_dataset, Mapping):
        raise ErasureDrillError("private M8 freeze manifest omits m8_privacy")
    options = privacy_dataset.get("create_options")
    labels = options.get("labels") if isinstance(options, Mapping) else None
    if not isinstance(labels, Mapping) or dict(labels) != M8_PRIVACY_LABELS:
        raise ErasureDrillError("m8_privacy labels do not match the approved freeze")

    frozen_tables = manifest.get("table_manifest")
    if not isinstance(frozen_tables, list):
        raise ErasureDrillError("private M8 freeze manifest has no table manifest")
    by_table = {
        item.get("table"): item
        for item in frozen_tables
        if isinstance(item, Mapping) and isinstance(item.get("table"), str)
    }
    targets: list[M8ErasureTarget] = []
    for layer, table_id in reversed(M8_PRIVACY_TARGETS):
        entry = by_table.get(table_id)
        if not isinstance(entry, Mapping):
            raise ErasureDrillError(f"private M8 freeze manifest omits {table_id}")
        target = M8ErasureTarget(
            layer=layer,
            project_id=_validate_m8_identifier(project_id, "project"),
            dataset_id=_validate_m8_identifier(entry.get("dataset_id", dataset_id), "dataset"),
            table_id=_validate_m8_identifier(entry.get("table"), "table"),
            table_type=str(entry.get("table_type", "")),
            labels=entry.get("labels", labels),
            expires_at=str(entry.get("table_expiration_utc", "")),
        )
        targets.append(target)
    return validate_m8_erasure_targets(project_id, dataset_id, targets)


def validate_m8_erasure_targets(
    project_id: str,
    dataset_id: str,
    targets: Sequence[M8ErasureTarget],
) -> tuple[M8ErasureTarget, ...]:
    """Reject target substitution, cross-project names, non-native tables, and bad labels."""
    project_id = _validate_m8_identifier(project_id, "project")
    dataset_id = _validate_m8_identifier(dataset_id, "dataset")
    if dataset_id != M8_PRIVACY_DATASET:
        raise ErasureDrillError("M8 erasure is restricted to the frozen m8_privacy dataset")
    expected = {table_id: layer for layer, table_id in M8_PRIVACY_TARGETS}
    seen: set[str] = set()
    for target in targets:
        target_project = _validate_m8_identifier(target.project_id, "project")
        target_dataset = _validate_m8_identifier(target.dataset_id, "dataset")
        table_id = _validate_m8_identifier(target.table_id, "table")
        if target_project != project_id:
            raise ErasureDrillError("M8 erasure target project differs from the frozen project")
        if target_dataset != dataset_id:
            raise ErasureDrillError("M8 erasure target dataset differs from m8_privacy")
        if table_id not in expected or expected[table_id] != target.layer or table_id in seen:
            raise ErasureDrillError("M8 erasure target is not in the exact owned-table allowlist")
        if target.table_type != "BASE TABLE":
            raise ErasureDrillError("M8 erasure refuses views, snapshots, clones, and external tables")
        if not isinstance(target.labels, Mapping) or dict(target.labels) != M8_PRIVACY_LABELS:
            raise ErasureDrillError("M8 erasure target labels do not match the owned M8 labels")
        expires_at = _parse_expiration(target.expires_at)
        if expires_at > M8_M3_M4_SOURCE_RETENTION_CAP_UTC:
            raise ErasureDrillError("M8 erasure target expiry exceeds its M3/M4 source retention cap")
        seen.add(table_id)
    if seen != set(expected):
        raise ErasureDrillError("M8 erasure manifest must contain every exact owned table once")
    return tuple(sorted(targets, key=lambda item: [name for _, name in M8_PRIVACY_TARGETS].index(item.table_id)))


def _quoted_m8_table(target: M8ErasureTarget) -> str:
    project_id = _validate_m8_identifier(target.project_id, "project")
    dataset_id = _validate_m8_identifier(target.dataset_id, "dataset")
    table_id = _validate_m8_identifier(target.table_id, "table")
    return f"`{project_id}.{dataset_id}.{table_id}`"


def plan_m8_erasure(
    targets: Sequence[M8ErasureTarget], subject_token: str, *, project_id: str
) -> dict[str, Any]:
    """Build parameterized DELETE statements without exposing the token or mutating cloud state."""
    if not isinstance(subject_token, str) or not re.fullmatch(r"[0-9a-f]{64}", subject_token):
        raise ErasureDrillError("subject token must be a 64-character lowercase HMAC-shaped value")
    ordered = validate_m8_erasure_targets(project_id, M8_PRIVACY_DATASET, targets)
    return {
        "status": "DRY_RUN_ONLY",
        "cloud_mutations": False,
        "subject_token_emitted": False,
        "parameter_name": "subject_token",
        "targets": [
            {
                "layer": target.layer,
                "resource": target.resource_id,
                "sql": f"DELETE FROM {_quoted_m8_table(target)} WHERE customer_token = @subject_token",
            }
            for target in ordered
        ],
        "order": [target.layer for target in ordered],
        "rerun_idempotent": True,
    }


def _observed_table_metadata(table: Any) -> dict[str, Any]:
    reference = getattr(table, "reference", None)
    clone_definition = getattr(table, "clone_definition", None)
    snapshot_definition = getattr(table, "snapshot_definition", None)
    table_type = getattr(table, "table_type", None)
    if table_type == "TABLE" and clone_definition is None and snapshot_definition is None:
        table_type = "BASE TABLE"
    return {
        "project_id": getattr(reference, "project", None),
        "dataset_id": getattr(reference, "dataset_id", None),
        "table_id": getattr(reference, "table_id", None),
        "table_type": table_type,
        "labels": getattr(table, "labels", None),
        "expires_at": getattr(table, "expires", None),
    }


def _validate_observed_table(target: M8ErasureTarget, table: Any) -> None:
    observed = _observed_table_metadata(table)
    expected = {
        "project_id": target.project_id,
        "dataset_id": target.dataset_id,
        "table_id": target.table_id,
        "table_type": "BASE TABLE",
        "labels": dict(M8_PRIVACY_LABELS),
    }
    for field, value in expected.items():
        if observed[field] != value:
            raise ErasureDrillError(f"M8 erasure metadata mismatch for {target.layer}: {field}")
    expires_at = observed["expires_at"]
    if not isinstance(expires_at, datetime) or expires_at.tzinfo is None:
        raise ErasureDrillError(f"M8 erasure target {target.layer} has no absolute UTC expiry")
    expires_at = expires_at.astimezone(timezone.utc)
    if expires_at != _parse_expiration(target.expires_at):
        raise ErasureDrillError(f"M8 erasure target {target.layer} expiry differs from the freeze")
    created_at = getattr(table, "created", None)
    if not isinstance(created_at, datetime) or created_at.tzinfo is None:
        raise ErasureDrillError(f"M8 erasure target {target.layer} has no observed creation time")
    if expires_at > created_at.astimezone(timezone.utc) + timedelta(days=M8_MAX_TABLE_RETENTION_DAYS):
        raise ErasureDrillError(f"M8 erasure target {target.layer} exceeds creation plus 14 days")
    if expires_at > M8_M3_M4_SOURCE_RETENTION_CAP_UTC:
        raise ErasureDrillError(f"M8 erasure target {target.layer} exceeds its M3/M4 source retention cap")


def apply_m8_cloud_erasure(
    client: Any,
    targets: Sequence[M8ErasureTarget],
    subject_token: str,
    *,
    project_id: str,
    apply: bool = False,
    before_job: Any | None = None,
    job_labels: Mapping[str, str] | None = None,
    on_job: Any | None = None,
    skip_completed: Sequence[Mapping[str, Any]] = (),
) -> dict[str, Any]:
    """Dry-run by default; explicit apply validates every target before the first DELETE."""
    plan = plan_m8_erasure(targets, subject_token, project_id=project_id)
    if not apply:
        return plan
    ordered = validate_m8_erasure_targets(project_id, M8_PRIVACY_DATASET, targets)
    for target in ordered:
        table = client.get_table(target.resource_id)
        _validate_observed_table(target, table)

    try:
        from google.cloud import bigquery
    except ImportError as exc:  # pragma: no cover - cloud extra is installed for the runner
        raise ErasureDrillError("BigQuery apply requires google-cloud-bigquery") from exc

    completed: list[dict[str, Any]] = [dict(item) for item in skip_completed]
    completed_by_layer: dict[str, dict[str, Any]] = {}
    target_by_layer = {target.layer: target for target in ordered}
    for item in completed:
        layer = item.get("layer")
        job_id = item.get("job_id")
        allowed_layers = {layer_name for layer_name, _ in M8_PRIVACY_TARGETS}
        if layer not in allowed_layers or not isinstance(job_id, str) or not job_id:
            raise ErasureDrillError("M8 resume checkpoint has an invalid completed layer or job ID")
        if layer in completed_by_layer:
            raise ErasureDrillError("M8 resume checkpoint repeats a completed layer")
        try:
            proof = client.get_job(job_id, location=str(getattr(client, "location", None) or "us-central1"))
        except Exception as exc:
            raise ErasureDrillError("M8 resume DELETE proof job could not be reloaded by exact ID") from exc
        target = target_by_layer[str(layer)]
        proof_query = str(getattr(proof, "query", ""))
        proof_billed = getattr(proof, "total_bytes_billed", None)
        try:
            proof_billed = int(proof_billed) if proof_billed is not None else None
        except (TypeError, ValueError, OverflowError):
            proof_billed = None
        if (
            str(getattr(proof, "state", "")).upper() != "DONE"
            or getattr(proof, "error_result", None)
            or proof_billed is None
            or not proof_query.strip().upper().startswith("DELETE FROM")
            or _quoted_m8_table(target) not in proof_query
            or "@subject_token" not in proof_query
        ):
            raise ErasureDrillError("M8 resume job metadata does not prove the exact successful DELETE")
        completed_by_layer[str(layer)] = item
    labels = dict(job_labels or {"team": "dataforge", "phase": "m8", "purpose": "m8-erasure-delete"})
    if labels.get("team") != "dataforge" or labels.get("phase") != "m8" or not labels.get("purpose", "").startswith("m8-"):
        raise ErasureDrillError("M8 erasure query labels do not match the approved phase")
    for item in completed:
        proof = client.get_job(
            str(item["job_id"]), location=str(getattr(client, "location", None) or "us-central1")
        )
        if dict(getattr(proof, "labels", None) or {}) != labels:
            raise ErasureDrillError("M8 resume DELETE proof labels differ from the approved M8 purpose")
    for target in ordered:
        if target.layer in completed_by_layer:
            continue
        if before_job is not None:
            try:
                byte_limit = before_job()
            except Exception as exc:
                raise M8ErasureApplyError(
                    target.layer, completed, job_status="NOT_SUBMITTED"
                ) from exc
        else:
            byte_limit = M8_MAXIMUM_BYTES_BILLED
        if byte_limit is None:
            raise ErasureDrillError("M8 byte guard returned no reservation; refusing DELETE submission")
        query = f"DELETE FROM {_quoted_m8_table(target)} WHERE customer_token = @subject_token"
        job_id = f"m8_erasure_{uuid.uuid4().hex}"
        maximum_bytes_billed = min(M8_MAXIMUM_BYTES_BILLED, int(byte_limit))
        if maximum_bytes_billed <= 0:
            raise ErasureDrillError("M8 byte guard returned a non-positive query allowance")
        config = bigquery.QueryJobConfig(
            query_parameters=[bigquery.ScalarQueryParameter("subject_token", "STRING", subject_token)],
            maximum_bytes_billed=maximum_bytes_billed,
            job_timeout_ms=M8_QUERY_TIMEOUT_SECONDS * 1000,
            use_legacy_sql=False,
            labels=labels,
        )
        def persist_status(**record: Any) -> None:
            if on_job is not None:
                event = dict(record)
                current_job = event.pop("job", None)
                on_job(job=current_job, target=target, **event)

        settlement = settle_m8_query(
            client,
            sql=query,
            job_config=config,
            job_id=job_id,
            location=str(getattr(client, "location", None) or "us-central1"),
            result_timeout_seconds=M8_QUERY_TIMEOUT_SECONDS,
            reserved_bytes=maximum_bytes_billed,
            on_status=persist_status,
        )
        if settlement.status != TERMINAL_SUCCESS:
            raise M8ErasureApplyError(
                target.layer,
                completed,
                settlement.job_id,
                job_status=settlement.status,
                reservation_bytes=settlement.reserved_bytes,
                cancellation_requested=settlement.cancellation_requested,
                cancel_error_class=settlement.cancel_error_class,
            )
        job = settlement.job
        completed.append(
            {
                "layer": target.layer,
                "job_id": settlement.job_id,
                "deleted_rows": getattr(job, "num_dml_affected_rows", None),
                "billed_bytes": settlement.billed_bytes,
            }
        )
    return {
        "status": "APPLIED",
        "cloud_mutations": True,
        "subject_token_emitted": False,
        "completed": completed,
        "rerun_idempotent": True,
    }


def _validate_fixture(
    rows_by_layer: dict[str, list[dict[str, Any]]], customer_token: str
) -> None:
    if not re.fullmatch(r"[0-9a-f]{64}", customer_token):
        raise ErasureDrillError("subject token must be a 64-character lowercase HMAC-shaped value")
    if set(rows_by_layer) != set(ERASURE_RELATIONS):
        raise ErasureDrillError("fixture must contain exactly raw, staging, mart, and snapshot layers")
    for layer, rows in rows_by_layer.items():
        if not isinstance(rows, list) or any(
            not isinstance(row, dict) or "customer_token" not in row for row in rows
        ):
            raise ErasureDrillError(f"synthetic erasure fixture is malformed for {layer}")


def plan_erasure(
    rows_by_layer: dict[str, list[dict[str, Any]]], customer_token: str
) -> dict[str, Any]:
    """Return sanitized per-layer counts and actions; never mutates input rows."""
    _validate_fixture(rows_by_layer, customer_token)
    actions = {
        "raw": "delete the matching raw profile row",
        "staging": "re-evaluate the source-backed view and verify it returns no row",
        "mart": "delete the matching minimized customer row",
        "scd2_snapshot": "delete every historical version for the subject token",
    }
    layers = []
    for layer, relation in ERASURE_RELATIONS.items():
        matching_rows = sum(row["customer_token"] == customer_token for row in rows_by_layer[layer])
        layers.append(
            {
                "layer": layer,
                "relation": relation,
                "matching_rows": matching_rows,
                "action": actions[layer],
            }
        )
    return {
        "check_id": "G9-P2-ERASURE-PLAN-001",
        "status": "DRY_RUN_ONLY",
        "layers": layers,
        "subject_token_emitted": False,
        "cloud_mutations": False,
        "physical_erasure_claimed": False,
        "time_travel": {
            "default_days": BIGQUERY_TIME_TRAVEL_DEFAULT_DAYS,
            "configurable_min_days": BIGQUERY_TIME_TRAVEL_MIN_DAYS,
            "configurable_max_days": BIGQUERY_TIME_TRAVEL_MAX_DAYS,
            "fail_safe_days_after_time_travel": BIGQUERY_FAIL_SAFE_DAYS,
        },
        "crypto_shredding": (
            "Not implemented: the shared HMAC key pseudonymizes identifiers but does not encrypt raw fields. "
            "Deleting that shared key would break joins for every subject and would not purge BigQuery history."
        ),
    }


def simulate_local_erasure(
    rows_by_layer: dict[str, list[dict[str, Any]]], customer_token: str
) -> tuple[dict[str, list[dict[str, Any]]], dict[str, int]]:
    """Remove only matching rows from in-memory synthetic fixtures."""
    _validate_fixture(rows_by_layer, customer_token)
    remaining: dict[str, list[dict[str, Any]]] = {}
    removed: dict[str, int] = {}
    for layer, rows in rows_by_layer.items():
        remaining[layer] = [row for row in rows if row["customer_token"] != customer_token]
        removed[layer] = len(rows) - len(remaining[layer])
    return remaining, removed
