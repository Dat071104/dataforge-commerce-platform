"""Run the approved, synthetic-only M8.1 privacy and retention drill."""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import secrets
import subprocess
import sys
import uuid
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path
from typing import Any, Mapping, Sequence

from dataforge.privacy.bigquery_jobs import (
    BILLING_SUBMISSION_REJECTED,
    TERMINAL_ERROR,
    TERMINAL_SUCCESS,
    TERMINAL_UNKNOWN,
    reconcile_m8_job,
    settle_m8_query,
)
from dataforge.privacy.erasure import (
    M8_MAXIMUM_BYTES_BILLED,
    M8_PRIVACY_LABELS,
    M8_PRIVACY_TARGETS,
    M8_QUERY_TIMEOUT_SECONDS,
    ErasureDrillError,
    M8ErasureApplyError,
    M8ErasureTarget,
    _validate_observed_table,
    apply_m8_cloud_erasure,
    m8_targets_from_manifest,
)
from dataforge.privacy.synthetic import generate_customer_profiles

M8_RESTORE_LABELS = {
    "team": "dataforge",
    "phase": "m8",
    "purpose": "m8-restore",
    "ttl": "2026-12-24",
    "managed_by": "dataforge",
}
M8_CUMULATIVE_BYTES_CAP = 50 * 1024**3
M8_MINIMUM_BILLED_BYTES = 10 * 1024**2
M8_MAX_TABLE_RETENTION_DAYS = 14
M8_M3_M4_RETENTION_CAP_UTC = datetime(2027, 1, 2, tzinfo=timezone.utc)
M8_M5_RETENTION_CAP_UTC = datetime(2026, 12, 31, tzinfo=timezone.utc)
M8_SOAK_WINDOW_START_UTC = time(1, 55)
M8_SOAK_WINDOW_END_UTC = time(3, 15)
M8_DRAIN_MARGIN_SECONDS = 60
M5_READ_ONLY_DATASETS = ("m_soak_dq", "m_soak_marts")
M8_PRIVACY_TABLES_CREATE_ORDER = tuple(reversed(M8_PRIVACY_TARGETS))


class M8CloudGuardError(RuntimeError):
    """A fail-closed M8 cloud precondition or execution guard."""


def assert_m8_job_window(
    now: datetime,
    *,
    maximum_runtime_seconds: int = M8_QUERY_TIMEOUT_SECONDS,
    drain_margin_seconds: int = M8_DRAIN_MARGIN_SECONDS,
) -> None:
    """Refuse jobs in the UTC soak blackout or too near its next start."""
    if now.tzinfo is None:
        raise M8CloudGuardError("M8 job guard requires an aware UTC timestamp")
    current = now.astimezone(timezone.utc)
    start = datetime.combine(current.date(), M8_SOAK_WINDOW_START_UTC, tzinfo=timezone.utc)
    end = datetime.combine(current.date(), M8_SOAK_WINDOW_END_UTC, tzinfo=timezone.utc)
    if start <= current < end:
        raise M8CloudGuardError("M8 BigQuery jobs are prohibited during the 01:55-03:15 UTC soak window")
    if current < start and current + timedelta(
        seconds=maximum_runtime_seconds + drain_margin_seconds
    ) >= start:
        raise M8CloudGuardError("M8 job deadline would overlap the 01:55 UTC soak window")


def _job_labels(purpose: str) -> dict[str, str]:
    if not purpose.startswith("m8-"):
        raise M8CloudGuardError("M8 query purpose labels must use the m8- prefix")
    return {"team": "dataforge", "phase": "m8", "purpose": purpose}


def _manifest_hash(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _source_retention_cap_utc(
    table_id: str,
    table_entries: Mapping[str, Mapping[str, Any]],
    seen: set[str] | None = None,
) -> datetime:
    """Derive the policy cap from trusted source provenance, not the expiry field."""
    visited = set(seen or ())
    if table_id in visited:
        raise M8CloudGuardError("M8 source-provenance cycle prevents retention validation")
    visited.add(table_id)
    entry = table_entries.get(table_id)
    source = entry.get("source") if isinstance(entry, Mapping) else None
    if not isinstance(source, str) or not source.strip():
        raise M8CloudGuardError(f"M8 source provenance is missing for {table_id}")
    source_lower = source.lower()
    if "m_soak_" in source_lower or "m5 " in source_lower:
        return M8_M5_RETENTION_CAP_UTC
    if re.search(r"\bm[34]_[a-z0-9_]+\.", source_lower):
        return M8_M3_M4_RETENTION_CAP_UTC
    refs = re.findall(r"m8_privacy\.([a-z_][a-z0-9_]*)", source_lower)
    if refs:
        next_entry = refs[0]
        if next_entry not in table_entries:
            raise M8CloudGuardError(f"M8 source provenance references unmanifested table {next_entry}")
        return _source_retention_cap_utc(next_entry, table_entries, visited)
    raise M8CloudGuardError(f"M8 source provenance has no approved M3/M4/M5 retention cap: {table_id}")


def _validate_table_expiry_policy(
    table_entries: Mapping[str, Mapping[str, Any]], *, now: datetime | None = None
) -> dict[str, str]:
    """Enforce source and 14-day retention ceilings before any M8 CREATE statement."""
    current = now or datetime.now(timezone.utc)
    if current.tzinfo is None:
        raise M8CloudGuardError("M8 expiry policy requires an aware UTC clock")
    current = current.astimezone(timezone.utc)
    validated_caps: dict[str, str] = {}
    for table_id, entry in table_entries.items():
        raw_expiry = entry.get("table_expiration_utc")
        if not isinstance(raw_expiry, str):
            raise M8CloudGuardError(f"M8 absolute table expiry is missing for {table_id}")
        try:
            expiry = datetime.fromisoformat(raw_expiry.replace("Z", "+00:00"))
        except ValueError as exc:
            raise M8CloudGuardError(f"M8 absolute table expiry is malformed for {table_id}") from exc
        if expiry.tzinfo is None:
            raise M8CloudGuardError(f"M8 table expiry must include a UTC offset for {table_id}")
        expiry = expiry.astimezone(timezone.utc)
        source_cap = _source_retention_cap_utc(table_id, table_entries)
        if expiry <= current or expiry > current + timedelta(days=M8_MAX_TABLE_RETENTION_DAYS):
            raise M8CloudGuardError(f"M8 expiry for {table_id} exceeds the independent 14-day policy")
        if expiry > source_cap:
            raise M8CloudGuardError(f"M8 expiry for {table_id} exceeds its source retention cap")
        validated_caps[table_id] = source_cap.isoformat().replace("+00:00", "Z")
    return validated_caps


def _read_manifest(path: Path) -> dict[str, Any]:
    try:
        manifest = json.loads(path.read_text(encoding="utf-8-sig"))
    except (OSError, json.JSONDecodeError) as exc:
        raise M8CloudGuardError("private M8 freeze manifest is missing or invalid") from exc
    if not isinstance(manifest, dict):
        raise M8CloudGuardError("private M8 freeze manifest must be an object")
    targets = m8_targets_from_manifest(manifest)
    if len(targets) != 5:
        raise M8CloudGuardError("private M8 freeze manifest does not enumerate five erasure tables")
    if manifest.get("location") != "us-central1":
        raise M8CloudGuardError("M8 location differs from the frozen location")
    return manifest


def _private_receipt_path(manifest_path: Path, filename: str) -> Path:
    return manifest_path.parent / filename


def _write_json(path: Path, payload: Mapping[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + ".tmp")
    temporary.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    temporary.replace(path)


def _append_job_status_event(
    ledger_path: Path,
    *,
    job_id: str,
    purpose: str,
    status: str,
    billed_bytes: int | None,
    reserved_bytes: int,
    cancellation_requested: bool,
    cancellation_attempted: bool,
    cancel_error_class: str | None,
    submit_error_class: str | None,
    query_error_class: str | None,
    billing_basis: str | None = None,
) -> None:
    """Append a non-sensitive state transition so later settlement does not erase history."""
    path = ledger_path.parent / "job_status_events.json"
    if path.exists():
        try:
            document = json.loads(path.read_text(encoding="utf-8-sig"))
        except (OSError, json.JSONDecodeError) as exc:
            raise M8CloudGuardError("M8 private job-status event journal is malformed") from exc
        if not isinstance(document, dict) or not isinstance(document.get("events"), list):
            raise M8CloudGuardError("M8 private job-status event journal has an invalid shape")
    else:
        document = {"events": []}
    document["events"].append(
        {
            "at_utc": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
            "job_id": job_id,
            "purpose": purpose,
            "status": status,
            "billed_bytes": billed_bytes,
            "reserved_bytes": reserved_bytes,
            "cancellation_requested": cancellation_requested,
            "cancellation_attempted": cancellation_attempted,
            "cancel_error_class": cancel_error_class,
            "submit_error_class": submit_error_class,
            "query_error_class": query_error_class,
            **({"billing_basis": billing_basis} if billing_basis else {}),
        }
    )
    _write_json(path, document)


def _erasure_checkpoint_path(manifest_path: Path) -> Path:
    return _private_receipt_path(manifest_path, "erasure_attempts.json")


def _read_erasure_checkpoint(manifest_path: Path, manifest: Mapping[str, Any]) -> dict[str, Any]:
    path = _erasure_checkpoint_path(manifest_path)
    try:
        checkpoint = json.loads(path.read_text(encoding="utf-8-sig"))
    except (OSError, json.JSONDecodeError) as exc:
        raise M8CloudGuardError("M8 erasure checkpoint is missing or malformed") from exc
    if not isinstance(checkpoint, dict) or checkpoint.get("manifest_sha256") != _manifest_hash(manifest_path):
        raise M8CloudGuardError("M8 erasure checkpoint does not match the frozen manifest")
    allowed_phases = {
        "ERASURE_FIRST_PASS",
        "ERASURE_IDEMPOTENCY_PASS",
        "VERIFYING",
        "COMPLETE",
    }
    if checkpoint.get("phase") not in allowed_phases:
        raise M8CloudGuardError("M8 erasure checkpoint has an unsupported phase")
    if checkpoint.get("subject_token_persisted") is not False or checkpoint.get("hmac_key_persisted") is not False:
        raise M8CloudGuardError("M8 checkpoint must not persist a subject token or HMAC key")
    return checkpoint


def _resume_checkpoint_steps(phase: str) -> tuple[bool, bool]:
    """Return whether a cold resume must finish first-pass and idempotency DELETEs."""
    steps = {
        "ERASURE_FIRST_PASS": (True, True),
        "ERASURE_IDEMPOTENCY_PASS": (False, True),
        "VERIFYING": (False, False),
    }
    if phase not in steps:
        raise M8CloudGuardError("M8 erasure checkpoint cannot resume from this phase")
    return steps[phase]


def _make_delete_job_recorder(manifest_path: Path, checkpoint: dict[str, Any]):
    """Persist non-sensitive delete phases and final billing atomically."""
    ledger_path = _private_receipt_path(manifest_path, "bytes_ledger.md")

    def record(
        *,
        job: Any,
        target: M8ErasureTarget,
        status: str,
        job_id: str,
        billed_bytes: int | None = None,
        reserved_bytes: int = 0,
        cancellation_requested: bool = False,
        cancel_error_class: str | None = None,
        cancellation_attempted: bool = False,
        submit_error_class: str | None = None,
        query_error_class: str | None = None,
        billing_basis: str | None = None,
    ) -> None:
        job_id = str(getattr(job, "job_id", None) or job_id)
        _append_job_status_event(
            ledger_path,
            job_id=job_id,
            purpose="m8-erasure-delete",
            status=status,
            billed_bytes=billed_bytes,
            reserved_bytes=reserved_bytes,
            cancellation_requested=cancellation_requested,
            cancellation_attempted=cancellation_attempted,
            cancel_error_class=cancel_error_class,
            submit_error_class=submit_error_class,
            query_error_class=query_error_class,
            billing_basis=billing_basis,
        )
        if status in {TERMINAL_SUCCESS, TERMINAL_ERROR} and billing_basis != BILLING_SUBMISSION_REJECTED:
            if job is None or dict(getattr(job, "labels", None) or {}) != _job_labels("m8-erasure-delete"):
                raise M8CloudGuardError("terminal M8 DELETE metadata labels differ from the recorded purpose")
        _upsert_ledger_job(
            ledger_path,
            job_id=job_id,
            purpose="m8-erasure-delete",
            estimated_bytes=M8_MINIMUM_BILLED_BYTES,
            billed_bytes=billed_bytes,
            status=status,
            reserved_bytes=reserved_bytes,
        )
        attempts = checkpoint.setdefault("delete_jobs", [])
        item = next((row for row in attempts if row.get("job_id") == job_id), None)
        if item is None:
            item = {"job_id": job_id, "layer": target.layer}
            attempts.append(item)
        if item.get("layer") != target.layer:
            raise M8CloudGuardError("M8 delete job checkpoint layer changed for an exact job ID")
        item.update(
            {
                "status": status,
                "pass": checkpoint.get("phase"),
                "billed_bytes": billed_bytes,
                "reserved_bytes": reserved_bytes,
                "deleted_rows": getattr(job, "num_dml_affected_rows", None),
                "cancellation_requested": cancellation_requested or bool(item.get("cancellation_requested")),
                "cancellation_attempted": cancellation_attempted or bool(item.get("cancellation_attempted")),
                "cancel_error_class": cancel_error_class or item.get("cancel_error_class"),
                "submit_error_class": submit_error_class or item.get("submit_error_class"),
                "query_error_class": query_error_class or item.get("query_error_class"),
                **({"billing_basis": billing_basis} if billing_basis else {}),
                "submitted_at_utc": _datetime_utc(getattr(job, "created", None)),
                "started_at_utc": _datetime_utc(getattr(job, "started", None)),
                "ended_at_utc": _datetime_utc(getattr(job, "ended", None)),
            }
        )
        if checkpoint.get("phase") == "ERASURE_FIRST_PASS" and status == TERMINAL_SUCCESS:
            checkpoint.setdefault("completed_layers", {})[target.layer] = job_id
        checkpoint["updated_at_utc"] = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
        _write_json(_erasure_checkpoint_path(manifest_path), checkpoint)

    return record


def _datetime_utc(value: Any) -> str | None:
    if not isinstance(value, datetime) or value.tzinfo is None:
        return None
    return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


_LEDGER_PENDING_STATUSES = {
    "SUBMISSION_PENDING",
    "JOB_RUNNING",
    "CANCEL_REQUESTED",
    "CANCEL_FAILED",
    "BILLING_PENDING",
    "TERMINAL_UNKNOWN",
}
_LEDGER_TERMINAL_STATUSES = {
    "DONE",
    "FAILED",
    "TERMINAL_SUCCESS",
    "TERMINAL_ERROR",
    "DRY_RUN_FAILED",
    "DRY_RUN_FORBIDDEN",
}
_LEDGER_HEADER = (
    "# M8.1 + M8.2 BigQuery billed-bytes ledger\n\n"
    "| job_id | purpose | estimated_bytes | billed_bytes | status | reserved_bytes |\n"
    "| --- | --- | ---: | ---: | --- | ---: |\n"
)


def _ledger_entries(ledger_path: Path) -> list[dict[str, Any]]:
    if not ledger_path.exists():
        raise M8CloudGuardError("M8 billed-bytes ledger is missing; resume/new writes are refused")
    entries: list[dict[str, Any]] = []
    job_ids: set[str] = set()
    for line in ledger_path.read_text(encoding="utf-8-sig").splitlines():
        if not line.startswith("|") or line.startswith("| ---") or line.startswith("| job_id"):
            continue
        cells = [cell.strip() for cell in line.strip().strip("|").split("|")]
        if len(cells) not in {5, 6}:
            raise M8CloudGuardError("M8 billed-bytes ledger has a malformed row")
        job_id, purpose, estimated_text, billed_text, status = cells[:5]
        status = status.upper()
        if not job_id or job_id in job_ids:
            raise M8CloudGuardError("M8 billed-bytes ledger has an empty or duplicate job ID")
        try:
            estimated_bytes = int(estimated_text)
            reserved_bytes = int(cells[5]) if len(cells) == 6 and cells[5] else 0
        except ValueError as exc:
            raise M8CloudGuardError("M8 billed-bytes ledger has invalid estimated/reserved bytes") from exc
        if estimated_bytes < 0 or reserved_bytes < 0:
            raise M8CloudGuardError("M8 billed-bytes ledger byte values cannot be negative")
        if status in _LEDGER_PENDING_STATUSES:
            if len(cells) == 6 and (billed_text != "PENDING" or reserved_bytes <= 0):
                raise M8CloudGuardError("M8 pending ledger row must retain a positive reservation")
            if len(cells) == 5:
                reserved_bytes = max(reserved_bytes, estimated_bytes)
            entries.append(
                {
                    "job_id": job_id,
                    "purpose": purpose,
                    "estimated_bytes": estimated_bytes,
                    "billed_bytes": None,
                    "status": status,
                    "reserved_bytes": reserved_bytes,
                }
            )
        elif status in _LEDGER_TERMINAL_STATUSES:
            if len(cells) == 6 and reserved_bytes != 0:
                raise M8CloudGuardError("M8 terminal ledger row cannot retain a reservation")
            try:
                billed_bytes = int(billed_text)
            except ValueError as exc:
                raise M8CloudGuardError(
                    "M8 terminal job is missing final billed bytes; zero cannot be inferred"
                ) from exc
            if billed_bytes < 0:
                raise M8CloudGuardError("M8 billed bytes cannot be negative")
            entries.append(
                {
                    "job_id": job_id,
                    "purpose": purpose,
                    "estimated_bytes": estimated_bytes,
                    "billed_bytes": billed_bytes,
                    "status": status,
                    "reserved_bytes": 0,
                }
            )
        else:
            raise M8CloudGuardError(f"M8 billed-bytes ledger has an unknown status: {status}")
        job_ids.add(job_id)
    return entries


def _ledger_total(entries: Sequence[Mapping[str, Any]]) -> int:
    total = 0
    for entry in entries:
        billed = entry.get("billed_bytes")
        if billed is not None:
            total += int(billed)
        else:
            total += int(entry.get("reserved_bytes", 0))
    return total


def _read_ledger(ledger_path: Path) -> tuple[int, set[str]]:
    entries = _ledger_entries(ledger_path)
    return _ledger_total(entries), {str(entry["job_id"]) for entry in entries}


def _write_ledger(ledger_path: Path, entries: Sequence[Mapping[str, Any]]) -> None:
    lines = [_LEDGER_HEADER.rstrip("\n")]
    for entry in entries:
        billed = entry.get("billed_bytes")
        billed_text = "PENDING" if billed is None else str(int(billed))
        reserved = int(entry.get("reserved_bytes", 0)) if billed is None else 0
        lines.append(
            "| {} | {} | {} | {} | {} | {} |".format(
                entry["job_id"],
                entry["purpose"],
                int(entry["estimated_bytes"]),
                billed_text,
                str(entry["status"]),
                reserved,
            )
        )
    ledger_path.parent.mkdir(parents=True, exist_ok=True)
    temporary = ledger_path.with_name(ledger_path.name + ".tmp")
    temporary.write_text("\n".join(lines) + "\n", encoding="utf-8")
    temporary.replace(ledger_path)


def _initialize_new_batch_ledger(ledger_path: Path, preflight: Mapping[str, Any]) -> None:
    """Create an empty ledger only after a fresh X1 proves this is a new batch."""
    if ledger_path.exists():
        _read_ledger(ledger_path)
        _require_no_pending_jobs(ledger_path)
        return
    if (
        preflight.get("m8_datasets_absent") is not True
        or preflight.get("bq_phase_m8_resource_count") != 0
        or any(int(value) != 0 for value in preflight.get("compute_phase_m8_resource_counts", {}).values())
    ):
        raise M8CloudGuardError("missing M8 ledger with existing resources; new-batch initialization refused")
    ledger_path.parent.mkdir(parents=True, exist_ok=True)
    ledger_path.write_text(_LEDGER_HEADER, encoding="utf-8")


def _assert_new_execution_scope(ledger_path: Path, manifest_path: Path) -> None:
    if _private_receipt_path(manifest_path, "erasure_attempts.json").exists():
        raise M8CloudGuardError(
            "M8.1 erasure has already started; --execute cannot restart or recreate its tables"
        )
    entries = _ledger_entries(ledger_path) if ledger_path.exists() else []
    prior_m8_jobs = [
        entry
        for entry in entries
        if str(entry["purpose"]).startswith("m8-")
        and entry["purpose"] not in {"m8-daily-soak-check", "m8-review-94"}
    ]
    if prior_m8_jobs:
        raise M8CloudGuardError("M8.1 has prior M8 jobs; use the supported resume mode or operator recovery")


def _pending_ledger_entries(ledger_path: Path) -> list[dict[str, Any]]:
    return [entry for entry in _ledger_entries(ledger_path) if entry["billed_bytes"] is None]


def _require_no_pending_jobs(ledger_path: Path) -> None:
    pending = _pending_ledger_entries(ledger_path)
    if pending:
        raise M8CloudGuardError(
            "M8 has unresolved recorded jobs with byte reservations; reconcile exact job IDs before new work"
        )


def _upsert_ledger_job(
    ledger_path: Path,
    *,
    job_id: str,
    purpose: str,
    estimated_bytes: int,
    billed_bytes: int | None,
    status: str,
    reserved_bytes: int = 0,
) -> int:
    if not job_id or estimated_bytes < 0 or reserved_bytes < 0:
        raise M8CloudGuardError("M8 ledger update requires an exact job ID and nonnegative bytes")
    status = status.upper()
    if status in _LEDGER_PENDING_STATUSES:
        billed_bytes = None
        if reserved_bytes <= 0:
            raise M8CloudGuardError("M8 pending job must retain a positive byte reservation")
    elif status in _LEDGER_TERMINAL_STATUSES:
        if billed_bytes is None:
            raise M8CloudGuardError("M8 terminal job metadata omitted final billed bytes")
        reserved_bytes = 0
    else:
        raise M8CloudGuardError(f"M8 ledger update has an unknown job status: {status}")
    entries = _ledger_entries(ledger_path)
    update = {
        "job_id": job_id,
        "purpose": purpose,
        "estimated_bytes": estimated_bytes,
        "billed_bytes": billed_bytes,
        "status": status,
        "reserved_bytes": reserved_bytes,
    }
    for index, entry in enumerate(entries):
        if entry["job_id"] == job_id:
            entries[index] = update
            break
    else:
        entries.append(update)
    _write_ledger(ledger_path, entries)
    return _ledger_total(entries)


def _assert_cli_resume_scope(ledger_path: Path, manifest_path: Path) -> None:
    """Allow only the initial raw-CTAS recovery or a checkpointed erasure phase."""
    checkpoint_path = _erasure_checkpoint_path(manifest_path)
    if checkpoint_path.exists():
        _read_erasure_checkpoint(manifest_path, _read_manifest(manifest_path))
        return
    entries = _ledger_entries(ledger_path)
    if any(entry["purpose"] == "m8-erasure-delete" for entry in entries):
        raise M8CloudGuardError(
            "M8 CLI cold resume after the first DELETE is unsupported; follow the documented operator recovery procedure"
        )


def _reconcile_pending_jobs(
    client: Any,
    ledger_path: Path,
    location: str,
    *,
    manifest_path: Path | None = None,
    delete_recorder: Any | None = None,
    delete_targets: Sequence[M8ErasureTarget] = (),
) -> None:
    pending = _pending_ledger_entries(ledger_path)
    for entry in pending:
        purpose = str(entry["purpose"])
        expected_labels = _job_labels(purpose)

        def persist(**record: Any) -> None:
            job = record.get("job")
            if record["status"] in {TERMINAL_SUCCESS, TERMINAL_ERROR}:
                if job is None or dict(getattr(job, "labels", None) or {}) != expected_labels:
                    raise M8CloudGuardError("M8 pending job labels differ from the exact recorded purpose")
            _upsert_ledger_job(
                ledger_path,
                job_id=str(record["job_id"]),
                purpose=purpose,
                estimated_bytes=int(entry["estimated_bytes"]),
                billed_bytes=record.get("billed_bytes"),
                status=str(record["status"]),
                reserved_bytes=int(record.get("reserved_bytes", entry["reserved_bytes"]) or 0),
            )
            if purpose != "m8-erasure-delete":
                _append_job_status_event(
                    ledger_path,
                    job_id=str(record["job_id"]),
                    purpose=purpose,
                    status=str(record["status"]),
                    billed_bytes=record.get("billed_bytes"),
                    reserved_bytes=int(record.get("reserved_bytes", 0) or 0),
                    cancellation_requested=bool(record.get("cancellation_requested", False)),
                    cancellation_attempted=bool(record.get("cancellation_attempted", False)),
                    cancel_error_class=record.get("cancel_error_class"),
                    submit_error_class=record.get("submit_error_class"),
                    query_error_class=record.get("query_error_class"),
                    billing_basis=record.get("billing_basis"),
                )
            if delete_recorder is not None and purpose == "m8-erasure-delete":
                if manifest_path is None:
                    raise M8CloudGuardError("M8 erasure job reconciliation requires its frozen manifest")
                checkpoint = _read_erasure_checkpoint(manifest_path, _read_manifest(manifest_path))
                layer = next(
                    (
                        item.get("layer")
                        for item in checkpoint.get("delete_jobs", [])
                        if item.get("job_id") == str(record["job_id"])
                    ),
                    None,
                )
                if not layer:
                    raise M8CloudGuardError("pending M8 erasure job is missing its checkpoint layer")
                target = next((target for target in delete_targets if target.layer == layer), None)
                if target is None:
                    raise M8CloudGuardError("pending M8 erasure job layer is outside the exact target allowlist")
                delete_recorder(
                    job=record.get("job"),
                    target=target,
                    status=record["status"],
                    job_id=str(record["job_id"]),
                    billed_bytes=record.get("billed_bytes"),
                    reserved_bytes=int(record.get("reserved_bytes", 0) or 0),
                    cancellation_requested=bool(record.get("cancellation_requested", False)),
                    cancel_error_class=record.get("cancel_error_class"),
                    cancellation_attempted=bool(record.get("cancellation_attempted", False)),
                    submit_error_class=record.get("submit_error_class"),
                    query_error_class=record.get("query_error_class"),
                    billing_basis=record.get("billing_basis"),
                )

        settlement = reconcile_m8_job(
            client,
            job_id=str(entry["job_id"]),
            location=location,
            reserved_bytes=int(entry["reserved_bytes"]),
            cancellation_requested=entry["status"] == "CANCEL_REQUESTED",
            on_status=persist,
        )
        if settlement.status == TERMINAL_UNKNOWN:
            raise M8CloudGuardError(
                f"M8 job {entry['job_id']} remains terminal-unknown with its byte reservation; stop and reconcile later"
            )
        if settlement.status == TERMINAL_ERROR:
            raise M8CloudGuardError(
                f"M8 job {entry['job_id']} is terminal-error; billing is settled but operator review is required"
            )


def _run_query(
    client: Any,
    *,
    sql: str,
    purpose: str,
    location: str,
    ledger_path: Path,
    parameters: Sequence[Any] = (),
    dry_run: bool = False,
    estimate_bytes: int | None = None,
) -> tuple[Any, list[Any]]:
    from google.cloud import bigquery

    labels = _job_labels(purpose)
    query_parameters = list(parameters)
    if dry_run:
        _require_no_pending_jobs(ledger_path)
        assert_m8_job_window(datetime.now(timezone.utc))
        prior, _ = _read_ledger(ledger_path)
        remaining = M8_CUMULATIVE_BYTES_CAP - prior
        if remaining < M8_MINIMUM_BILLED_BYTES:
            raise M8CloudGuardError("M8 has no remaining cumulative billed-byte reserve")
        config = bigquery.QueryJobConfig(
            dry_run=True,
            use_query_cache=False,
            maximum_bytes_billed=min(M8_MAXIMUM_BYTES_BILLED, remaining),
            query_parameters=query_parameters,
            labels=labels,
            use_legacy_sql=False,
        )
        job = client.query(sql, job_config=config, location=location, job_retry=None)
        estimated = int(getattr(job, "total_bytes_processed", 0) or 0)
        if estimated > min(M8_MAXIMUM_BYTES_BILLED, remaining):
            raise M8CloudGuardError("M8 dry-run estimate exceeds the per-query 5-GiB ceiling")
        if prior + max(estimated, M8_MINIMUM_BILLED_BYTES) > M8_CUMULATIVE_BYTES_CAP:
            raise M8CloudGuardError("M8 dry-run reserve exceeds the remaining 50-GiB allowance")
        return job, []

    assert_m8_job_window(datetime.now(timezone.utc))
    _require_no_pending_jobs(ledger_path)
    estimate = max(int(estimate_bytes or 0), M8_MINIMUM_BILLED_BYTES)
    prior, _ = _read_ledger(ledger_path)
    remaining = M8_CUMULATIVE_BYTES_CAP - prior
    if remaining < M8_MINIMUM_BILLED_BYTES or prior + estimate > M8_CUMULATIVE_BYTES_CAP:
        raise M8CloudGuardError("M8 estimated cumulative bytes exceed the frozen 50-GiB limit")
    job_byte_limit = min(M8_MAXIMUM_BYTES_BILLED, remaining)
    if estimate > job_byte_limit:
        raise M8CloudGuardError("M8 query estimate exceeds the remaining per-job billed-byte limit")
    config = bigquery.QueryJobConfig(
        dry_run=False,
        use_query_cache=False,
        maximum_bytes_billed=job_byte_limit,
        job_timeout_ms=M8_QUERY_TIMEOUT_SECONDS * 1000,
        query_parameters=query_parameters,
        labels=labels,
        use_legacy_sql=False,
    )
    job_id = f"m8_{purpose.replace('-', '_')}_{uuid.uuid4().hex}"
    def persist_status(**record: Any) -> None:
        job = record.get("job")
        if record["status"] in {TERMINAL_SUCCESS, TERMINAL_ERROR} and (
            record.get("billing_basis") != BILLING_SUBMISSION_REJECTED
        ):
            if job is None or dict(getattr(job, "labels", None) or {}) != labels:
                raise M8CloudGuardError("M8 terminal job labels differ from the submitted exact purpose")
        _append_job_status_event(
            ledger_path,
            job_id=str(record["job_id"]),
            purpose=purpose,
            status=str(record["status"]),
            billed_bytes=record.get("billed_bytes"),
            reserved_bytes=int(record.get("reserved_bytes", 0) or 0),
            cancellation_requested=bool(record.get("cancellation_requested", False)),
            cancellation_attempted=bool(record.get("cancellation_attempted", False)),
            cancel_error_class=record.get("cancel_error_class"),
            submit_error_class=record.get("submit_error_class"),
            query_error_class=record.get("query_error_class"),
            billing_basis=record.get("billing_basis"),
        )
        _upsert_ledger_job(
            ledger_path,
            job_id=str(record["job_id"]),
            purpose=purpose,
            estimated_bytes=estimate,
            billed_bytes=record.get("billed_bytes"),
            status=str(record["status"]),
            reserved_bytes=int(record.get("reserved_bytes", 0) or 0),
        )

    settlement = settle_m8_query(
        client,
        sql=sql,
        job_config=config,
        job_id=job_id,
        location=location,
        result_timeout_seconds=M8_QUERY_TIMEOUT_SECONDS,
        reserved_bytes=job_byte_limit,
        on_status=persist_status,
    )
    if settlement.status == TERMINAL_UNKNOWN:
        raise M8CloudGuardError(
            f"M8 job {settlement.job_id} is terminal-unknown; byte reservation remains and work is stopped"
        )
    if settlement.status == TERMINAL_ERROR:
        raise M8CloudGuardError(
            f"M8 job {settlement.job_id} reached terminal-error; final billing is settled and work is stopped"
        )
    if settlement.status != TERMINAL_SUCCESS or settlement.billed_bytes is None:
        raise M8CloudGuardError(f"M8 job {settlement.job_id} did not reach settled terminal success")
    job = settlement.job
    rows = list(settlement.rows)
    if settlement.query_error_class and sql.lstrip().upper().startswith(("SELECT", "WITH")) and not rows:
        raise M8CloudGuardError(
            f"M8 read job {settlement.job_id} is terminal-success with final billing, but result rows were not recovered"
        )
    cumulative, _ = _read_ledger(ledger_path)
    if cumulative > M8_CUMULATIVE_BYTES_CAP:
        raise M8CloudGuardError("M8 cumulative billed bytes exceeded the frozen 50-GiB limit")
    return job, rows


def _ps_quote(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _run_readonly_cli(arguments: Sequence[str]) -> subprocess.CompletedProcess[str]:
    """Run a read-only gcloud/bq inventory command without opening a visible console."""
    command = "& " + " ".join(_ps_quote(argument) for argument in arguments) + "; exit $LASTEXITCODE"
    flags = getattr(subprocess, "CREATE_NO_WINDOW", 0)
    return subprocess.run(
        ["powershell.exe", "-NoProfile", "-NonInteractive", "-Command", command],
        capture_output=True,
        text=True,
        timeout=90,
        check=False,
        creationflags=flags,
    )


def _parse_cli_json_list(result: subprocess.CompletedProcess[str], description: str) -> list[dict[str, Any]]:
    if result.returncode != 0:
        raise M8CloudGuardError(f"X1 read-only {description} inventory failed")
    try:
        resources = json.loads(result.stdout or "[]")
    except json.JSONDecodeError as exc:
        raise M8CloudGuardError(f"X1 read-only {description} inventory returned invalid JSON") from exc
    if not isinstance(resources, list) or any(not isinstance(item, dict) for item in resources):
        raise M8CloudGuardError(f"X1 read-only {description} inventory returned an unexpected shape")
    return resources


def _bq_phase_m8_inventory(project_id: str) -> list[dict[str, Any]]:
    """List only BigQuery datasets carrying the M8 phase label."""
    if not re_project_id(project_id):
        raise M8CloudGuardError("M8 project identifier is malformed")
    result = _run_readonly_cli(
        [
            "bq",
            "ls",
            "--format=prettyjson",
            "--filter=labels.phase:m8",
            f"--project_id={project_id}",
        ]
    )
    return _parse_cli_json_list(result, "BigQuery phase=m8")


def _bq_dataset_not_found(project_id: str, dataset_id: str) -> bool:
    result = _run_readonly_cli(
        ["bq", "show", "--format=prettyjson", f"{project_id}:{dataset_id}"]
    )
    if result.returncode == 0:
        return False
    output = f"{result.stdout}\n{result.stderr}".lower()
    if "not found: dataset" in output and dataset_id.lower() in output:
        return True
    raise M8CloudGuardError("X1 could not confirm the expected BigQuery dataset NotFound response")


def _compute_phase_m8_inventory(project_id: str) -> dict[str, list[dict[str, Any]]]:
    """Read-only Compute Engine lists filtered by M8 labels or M8 names."""
    if not re_project_id(project_id):
        raise M8CloudGuardError("M8 project identifier is malformed")
    filters = "labels.phase=m8 OR name~m8"
    resources: dict[str, list[dict[str, Any]]] = {}
    for resource_type, list_command in (
        ("instances", "instances"),
        ("disks", "disks"),
        ("firewall_rules", "firewall-rules"),
    ):
        result = _run_readonly_cli(
            [
                "gcloud",
                "compute",
                list_command,
                "list",
                f"--project={project_id}",
                f"--filter={filters}",
                "--format=json",
            ]
        )
        resources[resource_type] = _parse_cli_json_list(result, f"Compute {resource_type}")
    return resources


def re_project_id(value: str) -> bool:
    return bool(re.fullmatch(r"[a-z][a-z0-9-]{4,28}[a-z0-9]", value))


def _dataset_snapshot(client: Any, project_id: str, dataset_id: str) -> dict[str, Any]:
    dataset = client.get_dataset(f"{project_id}.{dataset_id}")
    return {
        "dataset_id": dataset.dataset_id,
        "location": dataset.location,
        "labels": dict(dataset.labels or {}),
        "default_table_expiration_ms": dataset.default_table_expiration_ms,
        "max_time_travel_hours": getattr(dataset, "max_time_travel_hours", None),
    }


def run_x1_preflight(client: Any, manifest: Mapping[str, Any], manifest_path: Path) -> dict[str, Any]:
    project_id = str(manifest["project_id"])
    bq_phase_resources = _bq_phase_m8_inventory(project_id)
    if bq_phase_resources:
        raise M8CloudGuardError("X1 found a pre-existing BigQuery resource labelled phase=m8")

    datasets = manifest["datasets"]
    dataset_ids = [str(item["dataset_id"]) for item in datasets]
    if set(dataset_ids) != {"m8_privacy", "m8_restore"} or len(dataset_ids) != 2:
        raise M8CloudGuardError("X1 requires exactly the two frozen M8 datasets")
    dataset_not_found = {
        dataset_id: _bq_dataset_not_found(project_id, dataset_id) for dataset_id in dataset_ids
    }
    if not all(dataset_not_found.values()):
        raise M8CloudGuardError("X1 found a pre-existing M8 dataset; no adoption is allowed")
    compute_resources = _compute_phase_m8_inventory(project_id)
    if any(compute_resources.values()):
        raise M8CloudGuardError("X1 found a pre-existing Compute Engine resource matching M8 filters")

    ledger_path = _private_receipt_path(manifest_path, "bytes_ledger.md")
    _initialize_new_batch_ledger(
        ledger_path,
        {
            "m8_datasets_absent": True,
            "bq_phase_m8_resource_count": 0,
            "compute_phase_m8_resource_counts": {name: len(items) for name, items in compute_resources.items()},
        },
    )

    soak = {dataset_id: _dataset_snapshot(client, project_id, dataset_id) for dataset_id in M5_READ_ONLY_DATASETS}
    for snapshot in soak.values():
        if snapshot["location"] != manifest["location"]:
            raise M8CloudGuardError("M5 read-only dataset location differs from the frozen M8 query location")
    m3_source = _dataset_snapshot(client, project_id, "m3_dev")
    if m3_source["location"] != manifest["location"]:
        raise M8CloudGuardError("M3 synthetic source location differs from the frozen M8 query location")
    partition_date = date.fromisoformat(manifest["retention"]["partition_date_utc"])
    source_ingested_at = datetime.combine(partition_date, time(12, 0), tzinfo=timezone.utc)
    source_select = _base_source_select(
        project_id, source_ingested_at.isoformat().replace("+00:00", "Z")
    )
    source_dryrun, _ = _run_query(
        client,
        sql=source_select,
        purpose="m8-privacy-source-dryrun",
        location=str(manifest["location"]),
        ledger_path=ledger_path,
        dry_run=True,
    )
    preflight = {
        "checked_at_utc": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "manifest_sha256": _manifest_hash(manifest_path),
        "m8_datasets_absent": True,
        "m8_dataset_not_found": dataset_not_found,
        "bq_phase_m8_resource_count": len(bq_phase_resources),
        "compute_phase_m8_resource_counts": {
            name: len(items) for name, items in compute_resources.items()
        },
        "inventory_method": (
            "bq ls --format=prettyjson --filter=labels.phase:m8; bq show NotFound for m8_privacy "
            "and m8_restore; gcloud compute instances/disks/firewall-rules list filtered by "
            "labels.phase=m8 OR name~m8"
        ),
        "m3_source": m3_source,
        "m3_source_select_dry_run_bytes": int(getattr(source_dryrun, "total_bytes_processed", 0) or 0),
        "m5_soak_datasets_read_only": soak,
    }
    _write_json(_private_receipt_path(manifest_path, "x1_preflight.json"), preflight)
    return preflight


def _require_fresh_preflight(manifest_path: Path) -> dict[str, Any]:
    path = _private_receipt_path(manifest_path, "x1_preflight.json")
    try:
        receipt = json.loads(path.read_text(encoding="utf-8"))
        checked_at = datetime.fromisoformat(receipt["checked_at_utc"].replace("Z", "+00:00"))
    except (OSError, KeyError, ValueError, json.JSONDecodeError) as exc:
        raise M8CloudGuardError("M8.1 execution requires a completed X1 preflight receipt") from exc
    if receipt.get("manifest_sha256") != _manifest_hash(manifest_path):
        raise M8CloudGuardError("M8 freeze manifest changed after X1 preflight")
    if datetime.now(timezone.utc) - checked_at > timedelta(hours=4):
        raise M8CloudGuardError("X1 preflight is older than four hours")
    compute_counts = receipt.get("compute_phase_m8_resource_counts", {})
    if (
        receipt.get("m8_datasets_absent") is not True
        or receipt.get("bq_phase_m8_resource_count") != 0
        or not isinstance(compute_counts, dict)
        or any(count != 0 for count in compute_counts.values())
        or not all(receipt.get("m8_dataset_not_found", {}).values())
    ):
        raise M8CloudGuardError("X1 preflight receipt does not authorize M8 writes")
    return receipt


def _verify_m8_resume(client: Any, manifest: Mapping[str, Any], manifest_path: Path) -> dict[str, Any]:
    """Authorize only this run's two schema jobs plus its failed, table-absent raw CTAS."""
    preflight = _require_fresh_preflight(manifest_path)
    project_id = str(manifest["project_id"])
    location = str(manifest["location"])
    ledger_path = _private_receipt_path(manifest_path, "bytes_ledger.md")
    entries = [
        entry
        for entry in _ledger_entries(ledger_path)
        if entry["purpose"].startswith("m8-")
        and entry["purpose"] not in {"m8-daily-soak-check", "m8-review-94"}
    ]
    expected: dict[str, set[str]] = {
        "m8-m8-privacy-schema": {"DONE", "TERMINAL_SUCCESS"},
        "m8-m8-restore-schema": {"DONE", "TERMINAL_SUCCESS"},
        "m8-privacy-raw-ctas": {"FAILED", "TERMINAL_ERROR"},
    }
    purposes = [entry["purpose"] for entry in entries]
    if len(entries) != 3 or sorted(purposes) != sorted(expected):
        raise M8CloudGuardError("M8 resume ledger does not prove the exact schema/raw-CTAS partial state")
    for entry in entries:
        if entry["status"] not in expected[entry["purpose"]]:
            raise M8CloudGuardError("M8 resume ledger contains an unexpected job status")
        if entry["billed_bytes"] not in {0, None} and entry["purpose"] == "m8-privacy-raw-ctas":
            raise M8CloudGuardError("failed raw CTAS billed bytes; M8 resume is refused")

    job_summaries: list[dict[str, Any]] = []
    raw_failure: dict[str, Any] | None = None
    for entry in entries:
        job = client.get_job(entry["job_id"], location=location)
        error_result = getattr(job, "error_result", None)
        if job.state != "DONE":
            raise M8CloudGuardError("M8 resume found a non-terminal recorded job")
        expected_job_labels = {"team": "dataforge", "phase": "m8", "purpose": entry["purpose"]}
        if dict(getattr(job, "labels", None) or {}) != expected_job_labels:
            raise M8CloudGuardError("M8 resume job labels differ from the recorded M8 purpose")
        if entry["status"] in {"DONE", "TERMINAL_SUCCESS"} and error_result:
            raise M8CloudGuardError("M8 schema job recorded DONE but BigQuery reports an error")
        if entry["purpose"] == "m8-privacy-raw-ctas":
            reason = error_result.get("reason") if isinstance(error_result, Mapping) else None
            message = error_result.get("message", "") if isinstance(error_result, Mapping) else ""
            if (
                reason != "invalidQuery"
                or "ORDER BY" not in message
                or "cannot be partitioned" not in message
                or "ingested_at" not in message
            ):
                raise M8CloudGuardError("M8 resume raw CTAS failure differs from the verified partition-order error")
            raw_failure = {"reason": reason, "message": message}
        job_summaries.append(
            {"job_id": entry["job_id"], "purpose": entry["purpose"], "status": entry["status"]}
        )

    dataset_receipts: dict[str, Any] = {}
    expected_datasets = {item["dataset_id"]: item for item in manifest["datasets"]}
    for dataset_id in ("m8_privacy", "m8_restore"):
        dataset = client.get_dataset(f"{project_id}.{dataset_id}")
        frozen = expected_datasets[dataset_id]["create_options"]
        if (
            dataset.location != location
            or dict(dataset.labels or {}) != dict(frozen["labels"])
            or dataset.default_table_expiration_ms != 14 * 24 * 60 * 60 * 1000
        ):
            raise M8CloudGuardError("M8 resume dataset metadata differs from the frozen create options")
        expected_time_travel = 48 if dataset_id == "m8_privacy" else 168
        if int(getattr(dataset, "max_time_travel_hours", 0) or 0) != expected_time_travel:
            raise M8CloudGuardError("M8 resume dataset time-travel setting differs from the created state")
        table_ids = [table.table_id for table in client.list_tables(f"{project_id}.{dataset_id}")]
        if table_ids:
            raise M8CloudGuardError("M8 resume found tables in a dataset expected to be empty")
        dataset_receipts[dataset_id] = {
            "location": dataset.location,
            "labels": dict(dataset.labels or {}),
            "default_table_expiration_ms": dataset.default_table_expiration_ms,
            "max_time_travel_hours": expected_time_travel,
            "table_count": 0,
        }

    verification = {
        "checked_at_utc": preflight["checked_at_utc"],
        "verified_at_utc": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "manifest_sha256": _manifest_hash(manifest_path),
        "x1_preflight_checked_at_utc": preflight["checked_at_utc"],
        "owned_dataset_creation_jobs": job_summaries,
        "failed_raw_ctas": raw_failure,
        "datasets": dataset_receipts,
        "safe_to_resume_listed_raw_ctas": True,
    }
    _write_json(_private_receipt_path(manifest_path, "resume_verification.json"), verification)
    return verification


def _bq_params(values: Sequence[tuple[str, str, Any]]) -> list[Any]:
    from google.cloud import bigquery

    return [bigquery.ScalarQueryParameter(name, type_name, value) for name, type_name, value in values]


def _table_options_sql(labels: Mapping[str, str], expires_at: str) -> str:
    labels_sql = ", ".join(f"({json.dumps(key)}, {json.dumps(value)})" for key, value in labels.items())
    return (
        "OPTIONS ("
        f"expiration_timestamp=TIMESTAMP({json.dumps(expires_at)}), "
        "partition_expiration_days=14, "
        f"labels=[{labels_sql}]"
        ")"
    )


def _create_schema_sql(project_id: str, dataset_id: str, labels: Mapping[str, str]) -> str:
    labels_sql = ", ".join(f"({json.dumps(key)}, {json.dumps(value)})" for key, value in labels.items())
    time_travel_option = ", max_time_travel_hours=48" if dataset_id == "m8_privacy" else ""
    return (
        f"CREATE SCHEMA `{project_id}.{dataset_id}` "
        "OPTIONS (location='us-central1', default_table_expiration_days=14, "
        f"labels=[{labels_sql}]{time_travel_option})"
    )


def _base_source_select(project_id: str, ingested_at: str) -> str:
    return f"""SELECT
      'm3-base' AS fixture_id,
      TO_HEX(SHA256(CAST(customer_id AS STRING))) AS customer_token,
      CAST(NULL AS STRING) AS full_name,
      CAST(NULL AS STRING) AS cccd,
      CAST(NULL AS STRING) AS email,
      CAST(NULL AS STRING) AS phone,
      CAST(NULL AS DATE) AS birth_date,
      province_id,
      CAST(NULL AS STRING) AS age_band,
      'synthetic' AS data_classification,
      TIMESTAMP({json.dumps(ingested_at)}) AS ingested_at,
      'm3-base' AS fixture_role
    FROM `{project_id}.m3_dev.dim_customer`
    WHERE is_current IS TRUE AND is_inferred IS FALSE AND is_unknown IS FALSE
    QUALIFY ROW_NUMBER() OVER (ORDER BY customer_id) = 1"""


def _ctas_sql(
    project_id: str,
    table_id: str,
    select_sql: str,
    expires_at: str,
) -> str:
    return (
        f"CREATE TABLE `{project_id}.m8_privacy.{table_id}` "
        "PARTITION BY DATE(ingested_at) "
        f"{_table_options_sql(M8_PRIVACY_LABELS, expires_at)} AS\n{select_sql}"
    )


def _count_rows(
    client: Any,
    *,
    project_id: str,
    location: str,
    table_id: str,
    target_token: str,
    control_token: str,
    ledger_path: Path,
) -> dict[str, int]:
    sql = f"""SELECT COUNT(*) AS total_rows,
      COUNTIF(customer_token=@subject_token) AS subject_rows,
      COUNTIF(customer_token=@control_token) AS control_rows
    FROM `{project_id}.m8_privacy.{table_id}`"""
    params = _bq_params(
        [
            ("subject_token", "STRING", target_token),
            ("control_token", "STRING", control_token),
        ]
    )
    estimate_job, _ = _run_query(
        client,
        sql=sql,
        purpose="m8-privacy-count",
        location=location,
        ledger_path=ledger_path,
        parameters=params,
        dry_run=True,
    )
    return _count_query(
        client,
        sql,
        params,
        location,
        ledger_path,
        estimate_bytes=int(getattr(estimate_job, "total_bytes_processed", 0) or 0),
    )


def _count_query(
    client: Any,
    sql: str,
    params: Sequence[Any],
    location: str,
    ledger_path: Path,
    *,
    estimate_bytes: int,
) -> dict[str, int]:
    job, rows = _run_query(
        client,
        sql=sql,
        purpose="m8-privacy-count",
        location=location,
        ledger_path=ledger_path,
        parameters=params,
        estimate_bytes=estimate_bytes,
    )
    if len(rows) != 1:
        raise M8CloudGuardError("M8 count query returned an unexpected row count")
    row = rows[0]
    return {
        "total_rows": int(row["total_rows"]),
        "subject_rows": int(row["subject_rows"]),
        "control_rows": int(row["control_rows"]),
    }


def _recover_fixture_tokens_at_checkpoint(
    client: Any,
    *,
    project_id: str,
    location: str,
    ledger_path: Path,
    timestamp: datetime,
) -> tuple[str, str]:
    """Recover only the two process-memory fixture tokens from owned raw-table history."""
    sql = f"""
    SELECT fixture_role, customer_token
    FROM `{project_id}.m8_privacy.raw_customer_profiles`
    FOR SYSTEM_TIME AS OF @checkpoint_timestamp
    WHERE fixture_role IN ('subject', 'control')
    """
    rows = _bq_params([("checkpoint_timestamp", "TIMESTAMP", timestamp)])
    dryrun, _ = _run_query(
        client,
        sql=sql,
        purpose="m8-privacy-recovery-token-dryrun",
        location=location,
        ledger_path=ledger_path,
        parameters=rows,
        dry_run=True,
    )
    _, result = _run_query(
        client,
        sql=sql,
        purpose="m8-privacy-recovery-token-read",
        location=location,
        ledger_path=ledger_path,
        parameters=rows,
        estimate_bytes=int(getattr(dryrun, "total_bytes_processed", 0) or 0),
    )
    tokens: dict[str, str] = {}
    for row in result:
        role = str(row["fixture_role"])
        token = str(row["customer_token"])
        if role not in {"subject", "control"} or role in tokens:
            raise M8CloudGuardError("M8 historical fixture role is duplicated or outside the exact allowlist")
        if not re.fullmatch(r"[0-9a-f]{64}", token):
            raise M8CloudGuardError("M8 historical fixture token is malformed")
        tokens[role] = token
    if set(tokens) != {"subject", "control"}:
        raise M8CloudGuardError("M8 checkpoint timestamp cannot recover both exact synthetic fixture roles")
    return tokens["subject"], tokens["control"]


def _completed_delete_layers(
    client: Any,
    *,
    ledger_path: Path,
    checkpoint: Mapping[str, Any],
    targets: Sequence[M8ErasureTarget],
    location: str,
) -> list[dict[str, Any]]:
    ledger_by_id = {str(item["job_id"]): item for item in _ledger_entries(ledger_path)}
    target_by_layer = {item.layer: item for item in targets}
    completed_map = checkpoint.get("completed_layers")
    if not isinstance(completed_map, Mapping):
        raise M8CloudGuardError("M8 checkpoint completed_layers is malformed")
    completed: list[dict[str, Any]] = []
    for layer, raw_job_id in completed_map.items():
        target = target_by_layer.get(str(layer))
        job_id = str(raw_job_id)
        entry = ledger_by_id.get(job_id)
        if target is None or entry is None:
            raise M8CloudGuardError("M8 checkpoint references an unowned or unledgered completed DELETE")
        if entry["purpose"] != "m8-erasure-delete" or entry["status"] not in {"TERMINAL_SUCCESS", "DONE"}:
            raise M8CloudGuardError("M8 checkpoint completed DELETE lacks terminal-success billing evidence")
        if entry["billed_bytes"] is None or entry["reserved_bytes"] != 0:
            raise M8CloudGuardError("M8 checkpoint completed DELETE retains an unsettled reservation")
        try:
            job = client.get_job(job_id, location=location)
        except Exception as exc:
            raise M8CloudGuardError("M8 checkpoint DELETE job could not be reloaded by exact job ID") from exc
        if (
            getattr(job, "state", None) != "DONE"
            or getattr(job, "error_result", None)
            or dict(getattr(job, "labels", None) or {})
            != _job_labels("m8-erasure-delete")
            or f"{target.project_id}.{target.dataset_id}.{target.table_id}" not in str(getattr(job, "query", ""))
            or "@subject_token" not in str(getattr(job, "query", ""))
            or _final_int(getattr(job, "total_bytes_billed", None)) != entry["billed_bytes"]
        ):
            raise M8CloudGuardError("M8 checkpoint DELETE terminal job metadata failed exact target validation")
        completed.append(
            {
                "layer": str(layer),
                "job_id": job_id,
                "deleted_rows": getattr(job, "num_dml_affected_rows", None),
                "billed_bytes": entry["billed_bytes"],
            }
        )
    return completed


def _final_int(value: Any) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        parsed = int(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return parsed if parsed >= 0 else None


def _verify_erasure_checkpoint_and_write_receipt(
    client: Any,
    *,
    manifest: Mapping[str, Any],
    manifest_path: Path,
    checkpoint: dict[str, Any],
    targets: Sequence[M8ErasureTarget],
    expected_before: Mapping[str, Mapping[str, int]],
    target_token: str,
    control_token: str,
    repeated: Mapping[str, Any],
    resume: bool,
) -> dict[str, Any]:
    project_id = str(manifest["project_id"])
    location = str(manifest["location"])
    ledger_path = _private_receipt_path(manifest_path, "bytes_ledger.md")
    pre_delete_timestamp = datetime.fromisoformat(
        str(checkpoint["pre_delete_timestamp_utc"]).replace("Z", "+00:00")
    )
    if pre_delete_timestamp.tzinfo is None:
        raise M8CloudGuardError("M8 erasure checkpoint timestamp is not timezone aware")
    created_times = dict(checkpoint["table_created_at_utc"])
    after_counts: dict[str, dict[str, int]] = {}
    historical_subject_counts: dict[str, int] = {}
    for _, table_id in M8_PRIVACY_TARGETS:
        after_counts[table_id] = _count_rows(
            client,
            project_id=project_id,
            location=location,
            table_id=table_id,
            target_token=target_token,
            control_token=control_token,
            ledger_path=ledger_path,
        )
        if after_counts[table_id]["subject_rows"] != 0:
            raise M8CloudGuardError("M8 current subject rows remain after erasure")
        if after_counts[table_id]["control_rows"] != int(expected_before[table_id]["control_rows"]):
            raise M8CloudGuardError("M8 unrelated control count changed during erasure")
        historical_sql = (
            f"SELECT COUNT(*) AS subject_rows FROM `{project_id}.m8_privacy.{table_id}` "
            "FOR SYSTEM_TIME AS OF @as_of WHERE customer_token=@subject_token"
        )
        historical_params = _bq_params(
            [
                ("as_of", "TIMESTAMP", pre_delete_timestamp),
                ("subject_token", "STRING", target_token),
            ]
        )
        dryrun, _ = _run_query(
            client,
            sql=historical_sql,
            purpose="m8-privacy-time-travel-check",
            location=location,
            ledger_path=ledger_path,
            parameters=historical_params,
            dry_run=True,
        )
        _, rows_at_time = _run_query(
            client,
            sql=historical_sql,
            purpose="m8-privacy-time-travel-check",
            location=location,
            ledger_path=ledger_path,
            parameters=historical_params,
            estimate_bytes=int(getattr(dryrun, "total_bytes_processed", 0) or 0),
        )
        historical_count = int(rows_at_time[0]["subject_rows"])
        if historical_count != int(expected_before[table_id]["subject_rows"]):
            raise M8CloudGuardError("M8 fixed pre-delete timestamp does not preserve its positive counts")
        historical_subject_counts[table_id] = historical_count

    privacy_dataset = client.get_dataset(f"{project_id}.m8_privacy")
    if int(getattr(privacy_dataset, "max_time_travel_hours", 0) or 0) != 48:
        raise M8CloudGuardError("m8_privacy max_time_travel_hours differs from the approved 48-hour setting")
    table_retention: dict[str, Any] = {}
    for target in targets:
        table = client.get_table(target.resource_id)
        _validate_observed_table(target, table)
        time_partitioning = getattr(table, "time_partitioning", None)
        expiration_ms = getattr(time_partitioning, "expiration_ms", None)
        expires = getattr(table, "expires", None)
        if expiration_ms != M8_MAX_TABLE_RETENTION_DAYS * 24 * 60 * 60 * 1000:
            raise M8CloudGuardError(f"M8 partition retention is not 14 days for {target.layer}")
        if expires is None:
            raise M8CloudGuardError(f"M8 absolute expiry is missing for {target.layer}")
        table_retention[target.table_id] = {
            "created_at_utc": created_times[target.table_id],
            "expires_at_utc": expires.astimezone(timezone.utc).isoformat().replace("+00:00", "Z"),
            "partition_expiration_days": expiration_ms // (24 * 60 * 60 * 1000),
            "num_bytes": int(getattr(table, "num_bytes", 0) or 0),
            "labels": dict(table.labels or {}),
        }

    total_bytes, _ = _read_ledger(ledger_path)
    receipt = {
        "status": "LOGICAL_PURGE_CONFIRMED",
        "resumed_from_owned_partial_state": resume,
        "manifest_sha256": _manifest_hash(manifest_path),
        "preflight_checked_at_utc": checkpoint["preflight_checked_at_utc"],
        "source_base_query_job_id": checkpoint.get("source_base_query_job_id"),
        "pre_delete_timestamp_utc": pre_delete_timestamp.astimezone(timezone.utc).isoformat().replace("+00:00", "Z"),
        "table_created_at_utc": created_times,
        "before_counts": dict(expected_before),
        "after_counts": after_counts,
        "historical_subject_counts_at_fixed_timestamp": historical_subject_counts,
        "erasure_jobs": list(checkpoint.get("delete_jobs", [])),
        "rerun_deleted_rows": [item.get("deleted_rows") for item in repeated.get("completed", [])],
        "time_travel_hours": 48,
        "time_travel_evidence": "CONFIG_VERIFIED plus fixed pre-delete timestamp query; shorter-window expiry is not observed",
        "fail_safe_days_after_time_travel": 7,
        "physical_erasure_claimed": False,
        "timed_expiry": "PENDING until observed",
        "table_retention": table_retention,
        "cumulative_billed_bytes": total_bytes,
        "cumulative_billed_cost_usd_estimate": round(total_bytes / 1024**4 * 6.25, 6),
        "query_job_labels": "team=dataforge,phase=m8,purpose=m8-<step>",
    }
    _write_json(_private_receipt_path(manifest_path, "execution_receipt.json"), receipt)
    checkpoint["phase"] = "COMPLETE"
    checkpoint["verified_at_utc"] = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    _write_json(_erasure_checkpoint_path(manifest_path), checkpoint)
    return receipt


def _resume_erasure_checkpoint(
    client: Any, manifest: Mapping[str, Any], manifest_path: Path
) -> dict[str, Any]:
    project_id = str(manifest["project_id"])
    location = str(manifest["location"])
    ledger_path = _private_receipt_path(manifest_path, "bytes_ledger.md")
    checkpoint = _read_erasure_checkpoint(manifest_path, manifest)
    _require_no_pending_jobs(ledger_path) if checkpoint.get("phase") == "COMPLETE" else None
    try:
        preflight = json.loads(
            _private_receipt_path(manifest_path, "x1_preflight.json").read_text(encoding="utf-8-sig")
        )
    except (OSError, json.JSONDecodeError) as exc:
        raise M8CloudGuardError("M8 checkpoint resume requires the original X1 preflight receipt") from exc
    if preflight.get("manifest_sha256") != _manifest_hash(manifest_path):
        raise M8CloudGuardError("M8 checkpoint resume X1 receipt differs from the frozen manifest")
    if (
        preflight.get("m8_datasets_absent") is not True
        or preflight.get("bq_phase_m8_resource_count") != 0
        or not all(preflight.get("m8_dataset_not_found", {}).values())
    ):
        raise M8CloudGuardError("M8 checkpoint resume X1 receipt does not prove the original clean preflight")
    if checkpoint.get("phase") == "COMPLETE":
        receipt_path = _private_receipt_path(manifest_path, "execution_receipt.json")
        try:
            receipt = json.loads(receipt_path.read_text(encoding="utf-8-sig"))
        except (OSError, json.JSONDecodeError) as exc:
            raise M8CloudGuardError("completed M8 checkpoint has no matching final receipt") from exc
        if receipt.get("manifest_sha256") != _manifest_hash(manifest_path):
            raise M8CloudGuardError("completed M8 erasure receipt differs from its freeze")
        return receipt

    table_entries = {item["table"]: item for item in manifest["table_manifest"]}
    _validate_table_expiry_policy(table_entries)
    targets = m8_targets_from_manifest(manifest)
    recorder = _make_delete_job_recorder(manifest_path, checkpoint)
    _reconcile_pending_jobs(
        client,
        ledger_path,
        location,
        manifest_path=manifest_path,
        delete_recorder=recorder,
        delete_targets=targets,
    )
    _require_no_pending_jobs(ledger_path)
    marker = datetime.fromisoformat(str(checkpoint["pre_delete_timestamp_utc"]).replace("Z", "+00:00"))
    if marker.tzinfo is None:
        raise M8CloudGuardError("M8 checkpoint timestamp lacks timezone information")
    marker = marker.astimezone(timezone.utc)
    if datetime.now(timezone.utc) - marker > timedelta(hours=48):
        raise M8CloudGuardError(
            "M8 erasure checkpoint is outside the configured 48-hour historical verification window"
        )
    created_times = dict(checkpoint["table_created_at_utc"])
    if set(created_times) != {target.table_id for target in targets}:
        raise M8CloudGuardError("M8 checkpoint table creation set differs from the exact frozen targets")
    for target in targets:
        table = client.get_table(target.resource_id)
        _validate_observed_table(target, table)
        created_at = table.created
        expected_created = datetime.fromisoformat(created_times[target.table_id].replace("Z", "+00:00"))
        if created_at is None or created_at.astimezone(timezone.utc) != expected_created.astimezone(timezone.utc):
            raise M8CloudGuardError("M8 checkpoint table creation time differs from live metadata")
        if created_at.astimezone(timezone.utc) > marker:
            raise M8CloudGuardError("M8 checkpoint marker precedes a target table creation")

    target_token, control_token = _recover_fixture_tokens_at_checkpoint(
        client,
        project_id=project_id,
        location=location,
        ledger_path=ledger_path,
        timestamp=marker,
    )
    completed = _completed_delete_layers(
        client,
        ledger_path=ledger_path,
        checkpoint=checkpoint,
        targets=targets,
        location=location,
    )
    do_first_pass, do_idempotency_pass = _resume_checkpoint_steps(str(checkpoint["phase"]))
    if do_first_pass:
        def before_job() -> int:
            assert_m8_job_window(datetime.now(timezone.utc))
            total, _ = _read_ledger(ledger_path)
            remaining = M8_CUMULATIVE_BYTES_CAP - total
            if remaining < M8_MINIMUM_BILLED_BYTES:
                raise M8CloudGuardError("M8 deletion would exceed the remaining cumulative byte reserve")
            return remaining

        apply_m8_cloud_erasure(
            client,
            targets,
            target_token,
            project_id=project_id,
            apply=True,
            before_job=before_job,
            job_labels=_job_labels("m8-erasure-delete"),
            on_job=recorder,
            skip_completed=completed,
        )
        checkpoint["phase"] = "ERASURE_IDEMPOTENCY_PASS"
        checkpoint["first_pass_completed_at_utc"] = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
        _write_json(_erasure_checkpoint_path(manifest_path), checkpoint)
    else:
        def before_job() -> int:
            assert_m8_job_window(datetime.now(timezone.utc))
            total, _ = _read_ledger(ledger_path)
            remaining = M8_CUMULATIVE_BYTES_CAP - total
            if remaining < M8_MINIMUM_BILLED_BYTES:
                raise M8CloudGuardError("M8 deletion would exceed the remaining cumulative byte reserve")
            return remaining

    if not do_idempotency_pass:
        repeated = {
            "completed": [
                {
                    "layer": item["layer"],
                    "job_id": item["job_id"],
                    "deleted_rows": item.get("deleted_rows"),
                }
                for item in checkpoint.get("delete_jobs", [])
                if item.get("pass") == "ERASURE_IDEMPOTENCY_PASS"
                and item.get("status") == TERMINAL_SUCCESS
            ]
        }
    else:
        checkpoint["phase"] = "ERASURE_IDEMPOTENCY_PASS"
        _write_json(_erasure_checkpoint_path(manifest_path), checkpoint)
        repeated = apply_m8_cloud_erasure(
            client,
            targets,
            target_token,
            project_id=project_id,
            apply=True,
            before_job=before_job,
            job_labels=_job_labels("m8-erasure-delete"),
            on_job=recorder,
        )
        _require_no_pending_jobs(ledger_path)
        checkpoint["phase"] = "VERIFYING"
        _write_json(_erasure_checkpoint_path(manifest_path), checkpoint)
    receipt = _verify_erasure_checkpoint_and_write_receipt(
        client,
        manifest=manifest,
        manifest_path=manifest_path,
        checkpoint=checkpoint,
        targets=targets,
        expected_before=checkpoint["before_counts"],
        target_token=target_token,
        control_token=control_token,
        repeated=repeated,
        resume=True,
    )
    return receipt


def _run_m8_1(
    client: Any,
    manifest: Mapping[str, Any],
    manifest_path: Path,
    *,
    resume: bool = False,
) -> dict[str, Any]:
    project_id = str(manifest["project_id"])
    location = str(manifest["location"])
    table_entries = {item["table"]: item for item in manifest["table_manifest"]}
    ledger_path = _private_receipt_path(manifest_path, "bytes_ledger.md")
    if resume:
        _assert_cli_resume_scope(ledger_path, manifest_path)
        if _erasure_checkpoint_path(manifest_path).exists():
            return _resume_erasure_checkpoint(client, manifest, manifest_path)
        _reconcile_pending_jobs(client, ledger_path, location)
        preflight = _verify_m8_resume(client, manifest, manifest_path)
    else:
        preflight = _require_fresh_preflight(manifest_path)
        _assert_new_execution_scope(ledger_path, manifest_path)
        _initialize_new_batch_ledger(ledger_path, preflight)
    partition_date = date.fromisoformat(manifest["retention"]["partition_date_utc"])
    if partition_date != datetime.now(timezone.utc).date():
        raise M8CloudGuardError("frozen M8 ingestion partition is no longer today's UTC date")
    ingested_at_timestamp = datetime.now(timezone.utc)
    ingested_at = ingested_at_timestamp.isoformat().replace("+00:00", "Z")
    expiry = str(manifest["retention"]["table_expiration_utc"])
    source_caps = _validate_table_expiry_policy(table_entries)
    retention_plan = {
        "recorded_before_create": True,
        "partition_column": "DATE(ingested_at)",
        "partition_date_utc": partition_date.isoformat(),
        "partition_start_utc": f"{partition_date.isoformat()}T00:00:00Z",
        "partition_expiration_days": 14,
        "predicted_partition_expiry_utc": manifest["retention"]["table_expiration_utc"],
        "table_expiration_utc": expiry,
        "source_retention_cap_utc_by_table": source_caps,
        "predicted_rows_by_table": {
            table: int(table_entries[table]["predicted_rows"])
            for _, table in M8_PRIVACY_TABLES_CREATE_ORDER
        },
        "predicted_target_control_rows_by_table": {
            table: {
                "subject": int(table_entries[table]["target_rows"]),
                "control": int(table_entries[table]["control_rows"]),
            }
            for _, table in M8_PRIVACY_TABLES_CREATE_ORDER
        },
    }
    _write_json(_private_receipt_path(manifest_path, "retention_plan.json"), retention_plan)

    if not resume:
        for item in manifest["datasets"]:
            dataset_id = str(item["dataset_id"])
            labels = item["create_options"]["labels"]
            sql = _create_schema_sql(project_id, dataset_id, labels)
            _run_query(
                client,
                sql=sql,
                purpose=f"m8-{dataset_id.replace('_', '-')}-schema",
                location=location,
                ledger_path=ledger_path,
            )

    base_select = _base_source_select(project_id, ingested_at)
    base_dryrun, _ = _run_query(
        client,
        sql=base_select,
        purpose="m8-privacy-source-dryrun",
        location=location,
        ledger_path=ledger_path,
        dry_run=True,
    )
    raw_sql = _ctas_sql(
        project_id,
        "raw_customer_profiles",
        base_select,
        table_entries["raw_customer_profiles"]["table_expiration_utc"],
    )
    _run_query(
        client,
        sql=raw_sql,
        purpose="m8-privacy-raw-ctas",
        location=location,
        ledger_path=ledger_path,
        estimate_bytes=int(getattr(base_dryrun, "total_bytes_processed", 0) or 0),
    )

    fixture_key = secrets.token_bytes(32)
    profiles = generate_customer_profiles(
        count=2,
        seed=20261210,
        key=fixture_key,
        as_of=partition_date,
    )
    target_profile, control_profile = profiles
    target_token = target_profile.customer_token
    control_token = control_profile.customer_token
    del fixture_key
    from google.cloud import bigquery

    values: list[tuple[str, str, Any]] = []
    rows = [
        ("m8-subject", target_profile, "subject"),
        ("m8-control", control_profile, "control"),
    ]
    insert_values: list[str] = []
    for index, (fixture_id, profile, role) in enumerate(rows):
        column_values = [
            ("fixture_id", "STRING", fixture_id),
            ("customer_token", "STRING", profile.customer_token),
            ("full_name", "STRING", profile.full_name),
            ("cccd", "STRING", profile.cccd),
            ("email", "STRING", profile.email),
            ("phone", "STRING", profile.phone),
            ("birth_date", "DATE", profile.birth_date),
            ("province_id", "STRING", profile.province_id),
            ("age_band", "STRING", profile.age_band),
            ("data_classification", "STRING", profile.data_classification),
            ("ingested_at", "TIMESTAMP", ingested_at_timestamp),
            ("fixture_role", "STRING", role),
        ]
        placeholders: list[str] = []
        for field, type_name, value in column_values:
            parameter_name = f"{field}_{index}"
            placeholders.append(f"@{parameter_name}")
            values.append((parameter_name, type_name, value))
        insert_values.append("(" + ", ".join(placeholders) + ")")
    insert_sql = (
        f"INSERT INTO `{project_id}.m8_privacy.raw_customer_profiles` "
        "(fixture_id, customer_token, full_name, cccd, email, phone, birth_date, province_id, "
        "age_band, data_classification, ingested_at, fixture_role) VALUES "
        + ", ".join(insert_values)
    )
    insert_params = [bigquery.ScalarQueryParameter(name, type_name, value) for name, type_name, value in values]
    _run_query(
        client,
        sql=insert_sql,
        purpose="m8-privacy-fixture-insert",
        location=location,
        ledger_path=ledger_path,
        parameters=insert_params,
        estimate_bytes=M8_MINIMUM_BILLED_BYTES,
    )

    selects = {
        "bronze_customer_profiles": "SELECT * FROM `" + project_id + ".m8_privacy.raw_customer_profiles`",
        "stg_customer_profiles": "SELECT * FROM `" + project_id + ".m8_privacy.bronze_customer_profiles`",
        "gold_customer_profiles": f"""SELECT customer_token,
          IF(email IS NULL, NULL, CONCAT(SUBSTR(email, 1, 1), '***@example.com')) AS email_masked,
          province_id, age_band, data_classification, ingested_at, fixture_role
        FROM `{project_id}.m8_privacy.stg_customer_profiles`""",
        "snap_customer_profiles": f"""SELECT customer_token, province_id, age_band,
          data_classification, ingested_at, fixture_role, version_seq,
          IF(version_seq=1, TIMESTAMP_SUB(ingested_at, INTERVAL 1 DAY), ingested_at) AS valid_from,
          IF(version_seq=1, ingested_at, CAST(NULL AS TIMESTAMP)) AS valid_to
        FROM `{project_id}.m8_privacy.stg_customer_profiles`
        CROSS JOIN UNNEST([1, 2]) AS version_seq""",
    }
    for table_id in ("bronze_customer_profiles", "stg_customer_profiles", "gold_customer_profiles", "snap_customer_profiles"):
        select_sql = selects[table_id]
        dryrun, _ = _run_query(
            client,
            sql=select_sql,
            purpose="m8-privacy-source-dryrun",
            location=location,
            ledger_path=ledger_path,
            dry_run=True,
        )
        _run_query(
            client,
            sql=_ctas_sql(
                project_id,
                table_id,
                select_sql,
                table_entries[table_id]["table_expiration_utc"],
            ),
            purpose=f"m8-privacy-{table_id.split('_')[0]}-ctas",
            location=location,
            ledger_path=ledger_path,
            estimate_bytes=int(getattr(dryrun, "total_bytes_processed", 0) or 0),
        )

    targets = m8_targets_from_manifest(manifest)
    expected_before: dict[str, dict[str, int]] = {}
    for _, table_id in M8_PRIVACY_TARGETS:
        counts = _count_rows(
            client,
            project_id=project_id,
            location=location,
            table_id=table_id,
            target_token=target_token,
            control_token=control_token,
            ledger_path=ledger_path,
        )
        expected = table_entries[table_id]
        if counts["total_rows"] != int(expected["predicted_rows"]):
            raise M8CloudGuardError("M8 table count differs from the frozen pre-create prediction")
        if counts["subject_rows"] != int(expected["target_rows"]):
            raise M8CloudGuardError("M8 subject count differs from the frozen positive-count prediction")
        if counts["control_rows"] != int(expected["control_rows"]):
            raise M8CloudGuardError("M8 control count differs from the frozen prediction")
        expected_before[table_id] = counts

    time_job, time_rows = _run_query(
        client,
        sql="SELECT CURRENT_TIMESTAMP() AS pre_delete_timestamp",
        purpose="m8-privacy-time-travel-marker",
        location=location,
        ledger_path=ledger_path,
    )
    if len(time_rows) != 1:
        raise M8CloudGuardError("M8 pre-delete timestamp query returned an unexpected row count")
    pre_delete_timestamp = time_rows[0]["pre_delete_timestamp"]
    if not isinstance(pre_delete_timestamp, datetime) or pre_delete_timestamp.tzinfo is None:
        raise M8CloudGuardError("M8 pre-delete marker is not an aware UTC timestamp")
    created_times: dict[str, str] = {}
    for target in targets:
        table = client.get_table(target.resource_id)
        created_at = table.created
        if created_at is None or created_at > pre_delete_timestamp:
            raise M8CloudGuardError("M8 pre-delete timestamp is not after every table creation")
        created_times[target.table_id] = created_at.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")

    checkpoint = {
        "checkpoint_version": 1,
        "manifest_sha256": _manifest_hash(manifest_path),
        "phase": "ERASURE_FIRST_PASS",
        "prepared_before_first_delete": True,
        "subject_token_persisted": False,
        "hmac_key_persisted": False,
        "preflight_checked_at_utc": preflight["checked_at_utc"],
        "source_base_query_job_id": getattr(base_dryrun, "job_id", None),
        "pre_delete_timestamp_utc": pre_delete_timestamp.astimezone(timezone.utc).isoformat().replace("+00:00", "Z"),
        "table_created_at_utc": created_times,
        "before_counts": expected_before,
        "delete_jobs": [],
        "completed_layers": {},
        "created_at_utc": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
    }
    _write_json(_erasure_checkpoint_path(manifest_path), checkpoint)
    delete_recorder = _make_delete_job_recorder(manifest_path, checkpoint)

    def before_delete_job() -> int:
        assert_m8_job_window(datetime.now(timezone.utc))
        total, _ = _read_ledger(ledger_path)
        remaining = M8_CUMULATIVE_BYTES_CAP - total
        if remaining < M8_MINIMUM_BILLED_BYTES:
            raise M8CloudGuardError("M8 deletion would exceed the remaining cumulative byte reserve")
        return remaining

    try:
        apply_m8_cloud_erasure(
            client,
            targets,
            target_token,
            project_id=project_id,
            apply=True,
            before_job=before_delete_job,
            job_labels=_job_labels("m8-erasure-delete"),
            on_job=delete_recorder,
        )
    except M8ErasureApplyError as exc:
        raise M8CloudGuardError(
            f"M8 erasure partially stopped at {exc.failed_layer}; completed {len(exc.completed)} layers; "
            f"job_status={exc.job_status}; reserved_bytes={exc.reservation_bytes}; "
            f"cancellation_requested={exc.cancellation_requested}; see private ledger/checkpoint by exact job ID"
        ) from exc

    checkpoint["phase"] = "ERASURE_IDEMPOTENCY_PASS"
    checkpoint["first_pass_completed_at_utc"] = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    _write_json(_erasure_checkpoint_path(manifest_path), checkpoint)
    repeated = apply_m8_cloud_erasure(
        client,
        targets,
        target_token,
        project_id=project_id,
        apply=True,
        before_job=before_delete_job,
        job_labels=_job_labels("m8-erasure-delete"),
        on_job=delete_recorder,
    )
    _require_no_pending_jobs(ledger_path)
    checkpoint["phase"] = "VERIFYING"
    checkpoint["idempotency_pass_completed_at_utc"] = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    _write_json(_erasure_checkpoint_path(manifest_path), checkpoint)
    after_counts: dict[str, dict[str, int]] = {}
    historical_subject_counts: dict[str, int] = {}
    for _, table_id in M8_PRIVACY_TARGETS:
        after_counts[table_id] = _count_rows(
            client,
            project_id=project_id,
            location=location,
            table_id=table_id,
            target_token=target_token,
            control_token=control_token,
            ledger_path=ledger_path,
        )
        if after_counts[table_id]["subject_rows"] != 0:
            raise M8CloudGuardError("M8 current subject rows remain after erasure")
        if after_counts[table_id]["control_rows"] != expected_before[table_id]["control_rows"]:
            raise M8CloudGuardError("M8 unrelated control count changed during erasure")
        as_of_sql = (
            f"SELECT COUNT(*) AS subject_rows FROM `{project_id}.m8_privacy.{table_id}` "
            "FOR SYSTEM_TIME AS OF @as_of WHERE customer_token=@subject_token"
        )
        as_of_params = _bq_params(
            [
                ("as_of", "TIMESTAMP", pre_delete_timestamp),
                ("subject_token", "STRING", target_token),
            ]
        )
        dryrun, _ = _run_query(
            client,
            sql=as_of_sql,
            purpose="m8-privacy-time-travel-check",
            location=location,
            ledger_path=ledger_path,
            parameters=as_of_params,
            dry_run=True,
        )
        _, rows_as_of = _run_query(
            client,
            sql=as_of_sql,
            purpose="m8-privacy-time-travel-check",
            location=location,
            ledger_path=ledger_path,
            parameters=as_of_params,
            estimate_bytes=int(getattr(dryrun, "total_bytes_processed", 0) or 0),
        )
        historical_count = int(rows_as_of[0]["subject_rows"])
        if historical_count != expected_before[table_id]["subject_rows"]:
            raise M8CloudGuardError("M8 fixed pre-delete timestamp does not preserve its positive counts")
        historical_subject_counts[table_id] = historical_count

    privacy_dataset = client.get_dataset(f"{project_id}.m8_privacy")
    if int(getattr(privacy_dataset, "max_time_travel_hours", 0) or 0) != 48:
        raise M8CloudGuardError("m8_privacy max_time_travel_hours differs from the approved 48-hour setting")
    table_retention: dict[str, Any] = {}
    for target in targets:
        table = client.get_table(target.resource_id)
        time_partitioning = getattr(table, "time_partitioning", None)
        expiration_ms = getattr(time_partitioning, "expiration_ms", None)
        expires = getattr(table, "expires", None)
        if expiration_ms != 14 * 24 * 60 * 60 * 1000:
            raise M8CloudGuardError(f"M8 partition retention is not 14 days for {target.layer}")
        if expires is None or expires.astimezone(timezone.utc).isoformat().replace("+00:00", "Z") != target.expires_at:
            raise M8CloudGuardError(f"M8 table expiry differs from the frozen boundary for {target.layer}")
        table_retention[target.table_id] = {
            "created_at_utc": created_times[target.table_id],
            "expires_at_utc": expires.astimezone(timezone.utc).isoformat().replace("+00:00", "Z"),
            "partition_expiration_days": expiration_ms // (24 * 60 * 60 * 1000),
            "num_bytes": int(getattr(table, "num_bytes", 0) or 0),
            "labels": dict(table.labels or {}),
        }

    total_bytes, _ = _read_ledger(ledger_path)
    receipt = {
        "status": "LOGICAL_PURGE_CONFIRMED",
        "resumed_from_owned_partial_state": resume,
        "manifest_sha256": _manifest_hash(manifest_path),
        "preflight_checked_at_utc": preflight["checked_at_utc"],
        "source_base_query_job_id": getattr(base_dryrun, "job_id", None),
        "pre_delete_timestamp_utc": pre_delete_timestamp.astimezone(timezone.utc).isoformat().replace("+00:00", "Z"),
        "table_created_at_utc": created_times,
        "before_counts": expected_before,
        "after_counts": after_counts,
        "historical_subject_counts_at_fixed_timestamp": historical_subject_counts,
        "erasure_jobs": list(checkpoint["delete_jobs"]),
        "rerun_deleted_rows": [item.get("deleted_rows") for item in repeated["completed"]],
        "time_travel_hours": 48,
        "time_travel_evidence": "CONFIG_VERIFIED plus fixed pre-delete timestamp query; shorter-window expiry is not observed",
        "fail_safe_days_after_time_travel": 7,
        "physical_erasure_claimed": False,
        "timed_expiry": "PENDING until observed",
        "table_retention": table_retention,
        "cumulative_billed_bytes": total_bytes,
        "cumulative_billed_cost_usd_estimate": round(total_bytes / 1024**4 * 6.25, 6),
        "query_job_labels": "team=dataforge,phase=m8,purpose=m8-<step>",
    }
    _write_json(_private_receipt_path(manifest_path, "execution_receipt.json"), receipt)
    checkpoint["phase"] = "COMPLETE"
    checkpoint["verified_at_utc"] = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    _write_json(_erasure_checkpoint_path(manifest_path), checkpoint)
    return receipt


def _make_client(project_id: str, location: str) -> Any:
    try:
        from google.cloud import bigquery
    except ImportError as exc:  # pragma: no cover - cloud extra is installed for execution
        raise M8CloudGuardError("M8 cloud runner requires google-cloud-bigquery") from exc
    return bigquery.Client(project=project_id, location=location)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--manifest",
        type=Path,
        default=Path("codex/runs/M8.1/private_freeze_manifest.json"),
        help="private ignored M8 freeze manifest",
    )
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--preflight-only", action="store_true", help="run read-only X1 checks")
    mode.add_argument("--execute", action="store_true", help="create and verify the M8.1 synthetic drill")
    mode.add_argument(
        "--resume",
        action="store_true",
        help="resume the verified raw-CTAS recovery or a phase-checkpointed erasure within 48 hours",
    )
    args = parser.parse_args(argv)
    try:
        manifest_path = args.manifest.resolve(strict=True)
        manifest = _read_manifest(manifest_path)
        client = _make_client(str(manifest["project_id"]), str(manifest["location"]))
        if args.preflight_only:
            result = run_x1_preflight(client, manifest, manifest_path)
            print(
                "M8_X1_PREFLIGHT="
                + json.dumps(
                    {
                        "status": "PASS",
                        "checked_at_utc": result["checked_at_utc"],
                        "m8_datasets_absent": result["m8_datasets_absent"],
                        "bq_phase_m8_resource_count": result["bq_phase_m8_resource_count"],
                        "compute_phase_m8_resource_counts": result[
                            "compute_phase_m8_resource_counts"
                        ],
                        "soak_dataset_count": len(result["m5_soak_datasets_read_only"]),
                    },
                    sort_keys=True,
                )
            )
            return 0
        receipt = _run_m8_1(client, manifest, manifest_path, resume=args.resume)
        print(
            "M8_1_PRIVACY_RECEIPT="
            + json.dumps(
                {
                    "status": receipt["status"],
                    "before_counts": receipt["before_counts"],
                    "after_counts": receipt["after_counts"],
                    "time_travel_evidence": receipt["time_travel_evidence"],
                    "cumulative_billed_bytes": receipt["cumulative_billed_bytes"],
                    "cumulative_billed_cost_usd_estimate": receipt["cumulative_billed_cost_usd_estimate"],
                },
                sort_keys=True,
            )
        )
        return 0
    except (M8CloudGuardError, ErasureDrillError, M8ErasureApplyError) as exc:
        print(f"M8_CLOUD_STATUS=HARD_STOP reason={exc}", file=sys.stderr)
        return 2
    except Exception as exc:
        print(
            f"M8_CLOUD_STATUS=HARD_STOP reason=unexpected {type(exc).__name__}; inspect private job ledger",
            file=sys.stderr,
        )
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
