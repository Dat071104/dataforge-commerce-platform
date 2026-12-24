"""Bounded M8.2 restore discovery and clone verification for the approved M5 Gold table."""

from __future__ import annotations

import argparse
import json
import re
import sys
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path
from typing import Any
from uuid import uuid4
from zoneinfo import ZoneInfo

from dataforge.privacy.bigquery_jobs import (
    BILLING_SUBMISSION_REJECTED,
    TERMINAL_SUCCESS,
    reconcile_m8_job,
    settle_m8_query,
)
from scripts.m8_privacy_drill import (
    _append_job_status_event,
    _ledger_entries,
    _ledger_total,
    _pending_ledger_entries,
    _require_no_pending_jobs,
    _upsert_ledger_job,
)

SOURCE_DATASET = "m_soak_marts"
SOURCE_TABLE = "mart_soak_commerce_weather_daily"
METADATA_DATASET = "m_soak_dq"
METADATA_TABLE = "run_metadata"
DESTINATION_DATASET = "m8_restore"
DESTINATION_TABLE = "mart_soak_commerce_weather_daily_restored_m8_20261210"
M5_T0_DATE = date(2026, 12, 10)
M5_R_UTC = datetime(2026, 12, 31, tzinfo=timezone.utc)
DESTINATION_EXPIRY_UTC = datetime(2026, 12, 24, tzinfo=timezone.utc)
LOCATION = "us-central1"
ICT = ZoneInfo("Asia/Ho_Chi_Minh")
P3_START = time(8, 55)
P3_END = time(10, 15)
MAX_QUERY_BYTES = 5 * 1024**3
CUMULATIVE_BYTES = 50 * 1024**3
LEDGER_PATH = Path("codex/runs/M8.1/bytes_ledger.md")
SOURCE_FREEZE_PATH = Path("codex/runs/M8.1/private_freeze_manifest.json")
M8_FREEZE_PATH = Path("codex/runs/M8.2/private_freeze_manifest.json")
RESTORE_RECEIPT_PATH = Path("codex/runs/M8.2/restore_receipt.json")
PROJECT_RE = re.compile(r"^[a-z][a-z0-9-]{4,28}[a-z0-9]$")
TABLE_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,1023}$")
RESTORE_LABELS = {
    "team": "dataforge",
    "phase": "m8",
    "purpose": "m8-restore",
    "managed_by": "dataforge",
    "ttl": "2026-12-24",
}


class RestoreDrillError(RuntimeError):
    """Raised when an M8.2 restore precondition or bounded job guard fails."""


def _utc_iso(value: datetime | None = None) -> str:
    current = value or datetime.now(timezone.utc)
    return current.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _parse_utc(value: str) -> datetime:
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except (TypeError, ValueError) as exc:
        raise RestoreDrillError("frozen restore timestamp is malformed") from exc
    if parsed.tzinfo is None:
        raise RestoreDrillError("frozen restore timestamp must include a UTC offset")
    return parsed.astimezone(timezone.utc)


def _assert_outside_p3(now: datetime | None = None) -> int:
    """Refuse M8 BigQuery jobs in P3 and bound each job before the next window."""
    local_now = (now or datetime.now(timezone.utc)).astimezone(ICT)
    if P3_START <= local_now.time() <= P3_END:
        raise RestoreDrillError("M8 BigQuery jobs are prohibited during 08:55-10:15 ICT")
    boundary = local_now.replace(hour=P3_START.hour, minute=P3_START.minute, second=0, microsecond=0)
    if local_now.time() >= P3_START:
        boundary += timedelta(days=1)
    remaining = (boundary - local_now).total_seconds() - 30
    if remaining < 30:
        raise RestoreDrillError("not enough runtime remains before the next P3 window")
    return int(min(600, remaining) * 1000)


def _read_json(path: Path) -> dict[str, Any]:
    try:
        value = json.loads(path.read_text(encoding="utf-8-sig"))
    except (OSError, json.JSONDecodeError) as exc:
        raise RestoreDrillError(f"private run manifest is unreadable: {path.as_posix()}") from exc
    if not isinstance(value, dict):
        raise RestoreDrillError("private run manifest must be a JSON object")
    return value


def _write_json(path: Path, value: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + ".tmp")
    temporary.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    temporary.replace(path)


def _labels(table_manifest: dict[str, Any]) -> dict[str, str]:
    labels = table_manifest.get("labels")
    if labels != RESTORE_LABELS:
        raise RestoreDrillError("clone labels differ from the frozen M8 restore labels")
    return dict(labels)


def _current_ledger_bytes() -> int:
    return _ledger_total(_ledger_entries(LEDGER_PATH))


class _BoundedClient:
    """Bound individual BigQuery RPCs; settlement controls the overall drain deadline."""

    def __init__(self, client: Any) -> None:
        self.client = client

    def query(self, sql: str, **kwargs: Any) -> Any:
        return self.client.query(sql, timeout=10, retry=None, **kwargs)

    def get_job(self, job_id: str, **kwargs: Any) -> Any:
        return self.client.get_job(job_id, timeout=10, retry=None, **kwargs)

    def cancel_job(self, job_id: str, **kwargs: Any) -> Any:
        return self.client.cancel_job(job_id, timeout=10, retry=None, **kwargs)


def _reconcile_restore_jobs(client: Any, location: str) -> None:
    """Resolve only our exact recorded jobs; never start a new job while one is unknown."""
    for entry in _pending_ledger_entries(LEDGER_PATH):
        purpose = str(entry["purpose"])
        if purpose not in {"m8-restore", "m8-restore-preflight", "m8-restore-verify",
                           "m8-restore-storage-check", "m8-adaptive-volume-check"}:
            raise RestoreDrillError("another M8 job is unresolved; reconcile it in its owning lane")
        timeout_ms = _assert_outside_p3()
        if timeout_ms < 90000:
            raise RestoreDrillError("insufficient time before P3 to reconcile safely")
        def persist(**record: Any) -> None:
            job = record.get("job")
            if record["status"] in {"TERMINAL_SUCCESS", "TERMINAL_ERROR"}:
                expected = {"team": "dataforge", "phase": "m8", "purpose": purpose}
                if job is None or dict(getattr(job, "labels", None) or {}) != expected:
                    raise RestoreDrillError("reconciled job labels differ from the recorded purpose")
            _upsert_ledger_job(LEDGER_PATH, job_id=str(record["job_id"]), purpose=purpose,
                               estimated_bytes=int(entry["estimated_bytes"]),
                               billed_bytes=record.get("billed_bytes"), status=record["status"],
                               reserved_bytes=int(record.get("reserved_bytes", 0)))
            _append_job_status_event(LEDGER_PATH, purpose=purpose, **{k: v for k, v in record.items() if k != "job"}, **({"cancellation_attempted": False} if "cancellation_attempted" not in record else {}))
        result = reconcile_m8_job(_BoundedClient(client), job_id=str(entry["job_id"]), location=location,
                                  reserved_bytes=int(entry["reserved_bytes"]),
                                  cancellation_requested=True, drain_timeout_seconds=60,
                                  on_status=persist)
        if result.status == TERMINAL_SUCCESS and result.job is not None:
            _save_job_record(result.job, purpose, "DONE")
        if result.status != TERMINAL_SUCCESS:
            raise RestoreDrillError("recorded M8 job did not settle successfully; no new job submitted")
    _require_no_pending_jobs(LEDGER_PATH)


def _submit_settled(client: Any, *, sql: str, config: Any, purpose: str, location: str,
                    estimated: int, clone: bool = False) -> tuple[list[Any], Any]:
    _require_no_pending_jobs(LEDGER_PATH)
    timeout_ms = _assert_outside_p3()
    # Reserve time for the lost-response lookup, final polling, and bounded RPCs.
    if timeout_ms < 165000:
        raise RestoreDrillError("insufficient time before P3 for submission and settlement")
    reservation = int(config.maximum_bytes_billed)
    job_id = "m8_" + uuid4().hex
    # Persist the clone identity first, so even a crash between files cannot trigger another clone.
    if clone:
        receipt = _read_json(RESTORE_RECEIPT_PATH) if RESTORE_RECEIPT_PATH.exists() else {}
        receipt["clone_job_id"] = job_id
        _write_json(RESTORE_RECEIPT_PATH, receipt)
    def persist(**record: Any) -> None:
        job = record.get("job")
        if record["status"] in {"TERMINAL_SUCCESS", "TERMINAL_ERROR"} and record.get("billing_basis") != BILLING_SUBMISSION_REJECTED:
            expected = {"team": "dataforge", "phase": "m8", "purpose": purpose}
            if job is None or dict(getattr(job, "labels", None) or {}) != expected:
                raise RestoreDrillError("terminal job labels differ from the recorded purpose")
        _upsert_ledger_job(LEDGER_PATH, job_id=job_id, purpose=purpose,
                           estimated_bytes=estimated, billed_bytes=record.get("billed_bytes"),
                           status=record["status"], reserved_bytes=int(record.get("reserved_bytes", 0)))
        _append_job_status_event(LEDGER_PATH, purpose=purpose, **{k: v for k, v in record.items() if k != "job"}, **({"cancellation_attempted": False} if "cancellation_attempted" not in record else {}))
        if job is not None:
            _save_job_record(job, purpose, record["status"])
    result = settle_m8_query(_BoundedClient(client), sql=sql, job_config=config, job_id=job_id, location=location,
                             result_timeout_seconds=max(1, min(int(config.job_timeout_ms), timeout_ms - 140000) // 1000),
                             reserved_bytes=reservation, drain_timeout_seconds=60, on_status=persist)
    if result.status != TERMINAL_SUCCESS or result.job is None:
        raise RestoreDrillError("M8 job not settled successfully; reservation retained if unknown")
    return list(result.rows), result.job


def _save_job_record(job: Any, purpose: str, status: str) -> None:
    receipt: dict[str, Any] = {}
    if RESTORE_RECEIPT_PATH.is_file():
        receipt = _read_json(RESTORE_RECEIPT_PATH)
    jobs = receipt.setdefault("jobs", [])
    record = next((item for item in jobs if item.get("job_id") == job.job_id), None)
    if record is None:
        record = {"job_id": job.job_id, "purpose": purpose}
        jobs.append(record)
    record.update(
        {
            "status": status,
            "submitted_at_utc": _utc_iso(job.created) if getattr(job, "created", None) else None,
            "started_at_utc": _utc_iso(getattr(job, "started", None)) if getattr(job, "started", None) else None,
            "ended_at_utc": _utc_iso(getattr(job, "ended", None)) if getattr(job, "ended", None) else None,
            "estimated_bytes": int(getattr(job, "total_bytes_processed", 0) or 0),
            "billed_bytes": getattr(job, "total_bytes_billed", None),
            "error_class": type(getattr(job, "error_result", None)).__name__
            if getattr(job, "error_result", None)
            else None,
        }
    )
    _write_json(RESTORE_RECEIPT_PATH, receipt)


def _new_job_config(bigquery: Any, *, purpose: str, dry_run: bool, query_parameters: list[Any]) -> Any:
    timeout_ms = _assert_outside_p3()
    _require_no_pending_jobs(LEDGER_PATH)
    current = _current_ledger_bytes()
    remaining = CUMULATIVE_BYTES - current
    if remaining <= 0:
        raise RestoreDrillError("M8 cumulative billed-bytes cap is exhausted")
    return bigquery.QueryJobConfig(
        dry_run=dry_run,
        use_query_cache=False,
        maximum_bytes_billed=min(MAX_QUERY_BYTES, remaining),
        job_timeout_ms=timeout_ms,
        labels={"team": "dataforge", "phase": "m8", "purpose": purpose},
        query_parameters=query_parameters,
    )


def _run_read_query(
    client: Any,
    bigquery: Any,
    *,
    sql: str,
    purpose: str,
    location: str,
    parameters: list[Any] | None = None,
) -> tuple[list[Any], Any]:
    _reconcile_restore_jobs(client, location)
    params = parameters or []
    dry_config = _new_job_config(bigquery, purpose=purpose, dry_run=True, query_parameters=params)
    dry_job = _BoundedClient(client).query(sql, job_config=dry_config, location=location, job_retry=None)
    estimated = int(getattr(dry_job, "total_bytes_processed", 0) or 0)
    config = _new_job_config(bigquery, purpose=purpose, dry_run=False, query_parameters=params)
    if estimated > int(config.maximum_bytes_billed):
        raise RestoreDrillError(f"read query dry-run exceeds its M8 bytes ceiling: {purpose}")
    return _submit_settled(client, sql=sql, config=config, purpose=purpose,
                           location=location, estimated=estimated)


def _table_ref(project: str, dataset: str, table: str) -> str:
    if not PROJECT_RE.fullmatch(project):
        raise RestoreDrillError("frozen project identifier is malformed")
    if not TABLE_RE.fullmatch(dataset) or not TABLE_RE.fullmatch(table):
        raise RestoreDrillError("frozen dataset or table identifier is malformed")
    return f"{project}.{dataset}.{table}"


def _schema_signature(schema: list[Any]) -> list[dict[str, Any]]:
    def field_signature(field: Any) -> dict[str, Any]:
        return {
            "name": str(field.name),
            "type": str(field.field_type),
            "mode": str(field.mode),
            "fields": [field_signature(child) for child in (field.fields or [])],
        }

    return [field_signature(field) for field in schema]


def _table_storage_bytes(table: Any) -> tuple[int, int | None]:
    """Read logical/physical byte counters available from the Tables API metadata."""
    api = table.to_api_repr()
    logical = api.get("numTotalLogicalBytes", api.get("numBytes", 0))
    physical = api.get("numTotalPhysicalBytes")
    return int(logical or 0), int(physical) if physical is not None else None


def _row_multiset_sql(table_ref: str, schema: list[Any], as_of_utc: str | None = None) -> str:
    if not schema:
        raise RestoreDrillError("source table has no schema; refusing to hash an empty projection")
    struct_fields = ", ".join(f"`{field.name}` AS `{field.name}`" for field in schema)
    as_of = f" FOR SYSTEM_TIME AS OF TIMESTAMP '{as_of_utc}'" if as_of_utc else ""
    return f"""
    WITH row_hashes AS (
      SELECT TO_HEX(SHA256(TO_JSON_STRING(STRUCT({struct_fields})))) AS row_hash
      FROM `{table_ref}`{as_of}
    )
    SELECT COUNT(*) AS row_count,
           TO_HEX(SHA256(COALESCE(STRING_AGG(row_hash, '' ORDER BY row_hash), ''))) AS multiset_sha256
    FROM row_hashes
    """.strip()


def _resolve_copy_job(client: Any, location: str, row: Any, project: str) -> Any:
    try:
        job_ids = json.loads(str(row["job_ids_json"]))
    except (KeyError, TypeError, json.JSONDecodeError) as exc:
        raise RestoreDrillError("M5 run metadata contains malformed job_ids_json") from exc
    if not isinstance(job_ids, list):
        raise RestoreDrillError("M5 run metadata job_ids_json is not a list")
    expected_dest = (project, SOURCE_DATASET, SOURCE_TABLE)
    matches = []
    for raw_job_id in job_ids:
        if not isinstance(raw_job_id, str) or not raw_job_id.strip():
            continue
        try:
            job = client.get_job(raw_job_id, location=location)
        except Exception as exc:
            if type(exc).__name__ == "NotFound":
                continue
            raise
        destination = getattr(job, "destination", None)
        destination_tuple = (
            getattr(destination, "project", None),
            getattr(destination, "dataset_id", None),
            getattr(destination, "table_id", None),
        )
        if (
            str(getattr(job, "job_type", "")).upper() == "COPY"
            and destination_tuple == expected_dest
            and getattr(job, "state", None) == "DONE"
            and not getattr(job, "error_result", None)
        ):
            matches.append(job)
    if not matches:
        raise RestoreDrillError("no completed successful M5 copy job to the frozen Gold table was found")
    return max(matches, key=lambda item: item.ended or datetime.min.replace(tzinfo=timezone.utc))


def _reuse_preflight_query(client: Any, location: str) -> tuple[list[Any], Any] | None:
    """Recover the exact recorded read job after a local interruption; never resubmit it."""
    if not RESTORE_RECEIPT_PATH.is_file():
        return None
    receipt = _read_json(RESTORE_RECEIPT_PATH)
    records = [item for item in receipt.get("jobs", []) if item.get("purpose") == "m8-restore-preflight"]
    if not records:
        return None
    from google.api_core.exceptions import NotFound

    record = records[-1]
    try:
        job = client.get_job(str(record["job_id"]), location=location)
    except NotFound:
        return None
    expected_labels = {
        "team": "dataforge",
        "phase": "m8",
        "purpose": "m8-restore-preflight",
    }
    if (
        job.state != "DONE"
        or job.error_result
        or dict(job.labels or {}) != expected_labels
        or "m_soak_dq.run_metadata" not in str(job.query)
        or "logical_date" not in str(job.query)
    ):
        raise RestoreDrillError("recorded preflight job cannot be safely reused")
    rows = list(job.result(timeout=60))
    if not any(entry["job_id"] == job.job_id and entry["billed_bytes"] is not None
               for entry in _ledger_entries(LEDGER_PATH)):
        raise RestoreDrillError("recorded preflight job is not settled in the shared ledger")
    _save_job_record(job, "m8-restore-preflight", "DONE")
    return rows, job


def _reuse_recorded_read_query(
    client: Any,
    location: str,
    *,
    purpose: str,
    table_ref: str,
    require_time_travel: bool,
) -> tuple[list[Any], Any] | None:
    if not RESTORE_RECEIPT_PATH.is_file():
        return None
    receipt = _read_json(RESTORE_RECEIPT_PATH)
    records = [item for item in receipt.get("jobs", []) if item.get("purpose") == purpose]
    for record in reversed(records):
        try:
            job = client.get_job(str(record["job_id"]), location=location)
        except Exception as exc:
            if type(exc).__name__ == "NotFound":
                continue
            raise
        query = str(getattr(job, "query", ""))
        has_time_travel = "FOR SYSTEM_TIME AS OF" in query.upper()
        if (
            job.state == "DONE"
            and not job.error_result
            and dict(job.labels or {}).get("purpose") == purpose
            and table_ref in query
            and has_time_travel is require_time_travel
        ):
            if not any(entry["job_id"] == job.job_id and entry["billed_bytes"] is not None
                       for entry in _ledger_entries(LEDGER_PATH)):
                raise RestoreDrillError("recorded read job is not settled in the shared ledger")
            return list(job.result(timeout=60)), job
    return None


def _discover() -> None:
    if M8_FREEZE_PATH.exists():
        raise RestoreDrillError("M8.2 private freeze already exists; refusing to replace its timestamp")
    source_manifest = _read_json(SOURCE_FREEZE_PATH)
    project = str(source_manifest.get("project_id", ""))
    location = str(source_manifest.get("location", ""))
    if not PROJECT_RE.fullmatch(project) or location != LOCATION:
        raise RestoreDrillError("M8.1 private freeze project/location is malformed")
    if source_manifest.get("soak", {}).get("t0_date") != M5_T0_DATE.isoformat():
        raise RestoreDrillError("M5 D0 logical date differs from the frozen RUN_M8 manifest")
    table_entry = next(
        (
            item
            for item in source_manifest.get("table_manifest", [])
            if isinstance(item, dict) and item.get("table") == DESTINATION_TABLE
        ),
        None,
    )
    if not isinstance(table_entry, dict) or not str(table_entry.get("operation", "")).startswith(
        "CREATE TABLE CLONE"
    ):
        raise RestoreDrillError("approved M8 restore clone is absent from the frozen table manifest")
    if table_entry.get("dataset_id") != DESTINATION_DATASET or table_entry.get("table_type") != "CLONE":
        raise RestoreDrillError("M8 restore destination differs from the frozen manifest")
    labels = _labels(table_entry)
    expiry = _parse_utc(str(table_entry.get("table_expiration_utc", "")))
    now = datetime.now(timezone.utc)
    r_utc = _parse_utc(str(source_manifest.get("soak", {}).get("r_utc", "")))
    if expiry <= now or expiry > now + timedelta(days=14) or expiry > r_utc:
        raise RestoreDrillError("frozen clone expiry violates the 14-day or M5 R cap")

    from google.api_core.exceptions import NotFound
    from google.cloud import bigquery

    client = bigquery.Client(project=project, location=location)
    _reconcile_restore_jobs(client, location)
    restore_dataset = client.get_dataset(f"{project}.{DESTINATION_DATASET}")
    if restore_dataset.location != location or dict(restore_dataset.labels or {}) != {
        "team": "dataforge",
        "phase": "m8",
        "purpose": "m8-restore",
        "managed_by": "dataforge",
        "ttl": "2026-12-24",
    }:
        raise RestoreDrillError("existing m8_restore dataset metadata differs from its frozen manifest")
    try:
        client.get_table(f"{project}.{DESTINATION_DATASET}.{DESTINATION_TABLE}")
    except NotFound:
        pass
    else:
        raise RestoreDrillError("frozen M8 clone destination already exists; adoption is refused")

    source_dataset = client.get_dataset(f"{project}.{SOURCE_DATASET}")
    source = client.get_table(f"{project}.{SOURCE_DATASET}.{SOURCE_TABLE}")
    if source_dataset.location != location or source.table_type != "TABLE":
        raise RestoreDrillError("M5 Gold source is not the frozen native table in the approved location")
    if int(source_dataset.max_time_travel_hours or 0) != 168:
        raise RestoreDrillError("M5 source dataset time-travel window is not the observed 168 hours")
    source_expiry = getattr(source, "expires", None)
    if source_expiry is not None and source_expiry.astimezone(timezone.utc) > r_utc:
        raise RestoreDrillError("M5 source table expiration exceeds the frozen retention end")

    metadata_sql = f"""
    SELECT run_id, attempt, logical_date, run_classification, slo_qualifying,
           is_late_recovery, status, published_at, ended_at, job_ids_json
    FROM `{project}.{METADATA_DATASET}.{METADATA_TABLE}`
    WHERE logical_date = @logical_date
      AND run_classification = 'SCHEDULED'
      AND slo_qualifying IS TRUE
      AND is_late_recovery IS FALSE
      AND status = 'SUCCESS'
    ORDER BY attempt DESC, ended_at DESC, run_id ASC
    LIMIT 1
    """
    reused = _reuse_preflight_query(client, location)
    if reused is None:
        rows, metadata_job = _run_read_query(
            client,
            bigquery,
            sql=metadata_sql,
            purpose="m8-restore-preflight",
            location=location,
            parameters=[bigquery.ScalarQueryParameter("logical_date", "DATE", M5_T0_DATE)],
        )
    else:
        rows, metadata_job = reused
    if len(rows) != 1:
        raise RestoreDrillError("no unique qualifying successful M5 D0 metadata row was found")
    run_row = rows[0]
    if run_row["logical_date"] != M5_T0_DATE or str(run_row["status"]) != "SUCCESS":
        raise RestoreDrillError("selected M5 metadata row does not match successful D0")
    copy_job = _resolve_copy_job(client, location, run_row, project)
    copy_end = getattr(copy_job, "ended", None)
    published_at = run_row["published_at"]
    if copy_end is None or published_at is None or copy_end < published_at:
        raise RestoreDrillError("completed Gold publication job end does not follow published_at")
    if source.created is None or source.created > copy_end:
        raise RestoreDrillError("M5 source table was created after the completed publication job")
    if datetime.now(timezone.utc) - copy_end.astimezone(timezone.utc) > timedelta(hours=168):
        raise RestoreDrillError("M5 publication timestamp is outside the observed time-travel window")

    manifest = json.loads(json.dumps(source_manifest))
    manifest["subphase"] = "M8.2"
    manifest["frozen_at_utc"] = _utc_iso()
    manifest["m8_2_restore"] = {
        "status": "FROZEN_BEFORE_CLONE",
        "source_table": f"{project}.{SOURCE_DATASET}.{SOURCE_TABLE}",
        "source_table_type": source.table_type,
        "source_creation_time_utc": _utc_iso(source.created),
        "source_dataset_location": source_dataset.location,
        "source_dataset_max_time_travel_hours": int(source_dataset.max_time_travel_hours),
        "m5_run_id": str(run_row["run_id"]),
        "m5_attempt": int(run_row["attempt"]),
        "m5_published_at_utc": _utc_iso(published_at),
        "publication_copy_job_id": copy_job.job_id,
        "publication_copy_job_state": copy_job.state,
        "publication_copy_job_started_at_utc": _utc_iso(copy_job.started),
        "publication_copy_job_ended_at_utc": _utc_iso(copy_end),
        "source_timestamp_utc": _utc_iso(copy_end),
        "source_schema_signature": _schema_signature(list(source.schema)),
        "metadata_query_job_id": metadata_job.job_id,
        "destination_table": DESTINATION_TABLE,
        "destination_dataset": DESTINATION_DATASET,
        "destination_labels": labels,
        "destination_expiration_utc": _utc_iso(expiry),
        "destination_absent_at_freeze": True,
        "source_mutation": "none",
        "operation": "CREATE TABLE CLONE FOR SYSTEM_TIME AS OF",
    }
    _write_json(M8_FREEZE_PATH, manifest)
    print(
        json.dumps(
            {
                "result": "FROZEN_BEFORE_CLONE",
                "source_table_type": source.table_type,
                "source_timestamp_utc": _utc_iso(copy_end),
                "source_time_travel_hours": int(source_dataset.max_time_travel_hours),
                "destination_table": DESTINATION_TABLE,
                "destination_expiry_utc": _utc_iso(expiry),
                "metadata_query_job_id": metadata_job.job_id,
                "publication_copy_job_id": copy_job.job_id,
            },
            sort_keys=True,
        )
    )


def _recover_clone_job(client: Any, job_id: str, location: str, destination_ref: str,
                       source_ref: str, timestamp_literal: str) -> Any:
    """Recover a settled clone even if the separate receipt update was interrupted."""
    entry = next((item for item in _ledger_entries(LEDGER_PATH)
                  if item["job_id"] == job_id and item["purpose"] == "m8-restore"
                  and item["status"] in {"DONE", "TERMINAL_SUCCESS"}), None)
    if entry is None:
        raise RestoreDrillError("existing clone cannot be tied to a settled M8 clone job")
    job = _BoundedClient(client).get_job(job_id, location=location)
    if (job.state != "DONE" or job.error_result
            or dict(job.labels or {}) != {"team": "dataforge", "phase": "m8", "purpose": "m8-restore"}
            or str(job.job_type).upper() != "QUERY" or destination_ref not in str(job.query)
            or source_ref not in str(job.query) or timestamp_literal not in str(job.query)):
        raise RestoreDrillError("recorded clone job does not prove the frozen source and timestamp")
    return job


def _complete_clone_receipt(receipt: dict[str, Any], job: Any, *, destination_ref: str,
                            source_ref: str, source_timestamp: datetime) -> None:
    """Fill each missing timestamp from the exact job, rejecting contradictions."""
    values: dict[str, str] = {}
    times: list[datetime] = []
    for field, attribute in (("submitted_at_utc", "created"),
                             ("clone_started_at_utc", "started"),
                             ("clone_ended_at_utc", "ended")):
        value = getattr(job, attribute, None)
        if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
            raise RestoreDrillError(f"terminal clone job lacks an aware {attribute} timestamp")
        value = value.astimezone(timezone.utc)
        if receipt.get(field) is not None and _parse_utc(str(receipt[field])) != value:
            raise RestoreDrillError(f"receipt {field} contradicts terminal clone job metadata")
        values[field] = _utc_iso(value)
        times.append(value)
    if not times[0] <= times[1] <= times[2]:
        raise RestoreDrillError("terminal clone job timestamps are out of order")
    for field, value in (("destination_table", destination_ref), ("source_table", source_ref)):
        if receipt.get(field) is not None and receipt[field] != value:
            raise RestoreDrillError(f"receipt {field} contradicts frozen clone")
    if (receipt.get("source_timestamp_utc") is not None
            and _parse_utc(str(receipt["source_timestamp_utc"])) != source_timestamp):
        raise RestoreDrillError("receipt source timestamp contradicts frozen clone")
    receipt.update(values)
    receipt.update({"destination_table": destination_ref, "source_table": source_ref,
                    "source_timestamp_utc": _utc_iso(source_timestamp), "clone_job_state": "DONE"})


def _apply() -> None:
    manifest = _read_json(M8_FREEZE_PATH)
    project = str(manifest.get("project_id", ""))
    location = str(manifest.get("location", ""))
    frozen = manifest.get("m8_2_restore")
    if not PROJECT_RE.fullmatch(project) or location != LOCATION or not isinstance(frozen, dict):
        raise RestoreDrillError("M8.2 restore freeze is incomplete")
    if frozen.get("status") != "FROZEN_BEFORE_CLONE" or frozen.get("destination_absent_at_freeze") is not True:
        raise RestoreDrillError("M8.2 clone is not frozen for a first creation")
    if frozen.get("destination_table") != DESTINATION_TABLE or frozen.get("source_table") != f"{project}.{SOURCE_DATASET}.{SOURCE_TABLE}":
        raise RestoreDrillError("M8.2 source or destination differs from the frozen manifest")
    expiry = _parse_utc(str(frozen.get("destination_expiration_utc", "")))
    timestamp = _parse_utc(str(frozen.get("source_timestamp_utc", "")))
    now = datetime.now(timezone.utc)
    if timestamp >= now or now - timestamp > timedelta(hours=int(frozen.get("source_dataset_max_time_travel_hours", 0))):
        raise RestoreDrillError("frozen source timestamp is outside the current time-travel window")
    if expiry <= now or expiry > now + timedelta(days=14) or expiry > M5_R_UTC:
        raise RestoreDrillError("frozen destination expiry violates the 14-day or M5 R cap")
    if frozen.get("publication_copy_job_state") != "DONE":
        raise RestoreDrillError("M8.2 frozen publication copy job is not complete")

    from google.api_core.exceptions import Forbidden, NotFound
    from google.cloud import bigquery

    client = bigquery.Client(project=project, location=location)
    _reconcile_restore_jobs(client, location)
    source = client.get_table(str(frozen["source_table"]))
    destination_ref = f"{project}.{DESTINATION_DATASET}.{DESTINATION_TABLE}"
    labels = dict(frozen.get("destination_labels") or {})
    if labels != RESTORE_LABELS:
        raise RestoreDrillError("frozen M8 restore labels changed")
    existing = None
    try:
        existing = client.get_table(destination_ref)
    except NotFound:
        pass

    receipt: dict[str, Any] = {}
    if RESTORE_RECEIPT_PATH.is_file():
        receipt = _read_json(RESTORE_RECEIPT_PATH)
    restore_job_id = receipt.get("clone_job_id")
    if existing is None:
        if restore_job_id:
            raise RestoreDrillError(
                "a clone attempt is already recorded; reconcile that exact job before another create"
            )
        ts_sql = timestamp.strftime("%Y-%m-%d %H:%M:%S.%f UTC")
        expiry_sql = expiry.strftime("%Y-%m-%d %H:%M:%S.%f UTC")
        label_sql = ", ".join(f"(\"{key}\", \"{value}\")" for key, value in sorted(labels.items()))
        ddl = f"""
        CREATE TABLE `{destination_ref}`
        CLONE `{frozen['source_table']}`
        FOR SYSTEM_TIME AS OF TIMESTAMP '{ts_sql}'
        OPTIONS(
          expiration_timestamp=TIMESTAMP '{expiry_sql}',
          labels=[{label_sql}]
        )
        """.strip()
        _assert_outside_p3()
        config = _new_job_config(bigquery, purpose="m8-restore", dry_run=False, query_parameters=[])
        _, job = _submit_settled(client, sql=ddl, config=config, purpose="m8-restore",
                                 location=location, estimated=MAX_QUERY_BYTES, clone=True)
        restore_job_id = job.job_id
        receipt = _read_json(RESTORE_RECEIPT_PATH)
        _complete_clone_receipt(receipt, job, destination_ref=destination_ref,
                                source_ref=str(frozen["source_table"]), source_timestamp=timestamp)
        receipt["copied_bytes_reported_by_job"] = int(getattr(job, "total_bytes_processed", 0) or 0)
        receipt["clone_job_billed_bytes"] = job.total_bytes_billed
        _write_json(RESTORE_RECEIPT_PATH, receipt)
    elif not restore_job_id:
        raise RestoreDrillError("destination exists without this run's recorded clone job; adoption is refused")
    else:
        previous_job = _recover_clone_job(
            client, restore_job_id, location, destination_ref, str(frozen["source_table"]),
            timestamp.strftime("%Y-%m-%d %H:%M:%S.%f UTC"),
        )

        _complete_clone_receipt(receipt, previous_job, destination_ref=destination_ref,
                                source_ref=str(frozen["source_table"]), source_timestamp=timestamp)
        _write_json(RESTORE_RECEIPT_PATH, receipt)
    destination = client.get_table(destination_ref)
    if destination.table_type != "TABLE" or destination.clone_definition is None:
        raise RestoreDrillError("destination is not a native BigQuery table clone")
    clone_base = destination.clone_definition.base_table_reference
    if (
        clone_base.project != project
        or clone_base.dataset_id != SOURCE_DATASET
        or clone_base.table_id != SOURCE_TABLE
    ):
        raise RestoreDrillError("clone base reference differs from the frozen source")
    if dict(destination.labels or {}) != labels:
        raise RestoreDrillError("clone labels differ from the frozen M8 labels")
    if destination.expires is None or destination.expires.astimezone(timezone.utc) != expiry:
        raise RestoreDrillError("clone expiration differs from the frozen absolute expiry")

    source_schema = _schema_signature(list(source.schema))
    destination_schema = _schema_signature(list(destination.schema))
    if source_schema != destination_schema:
        raise RestoreDrillError("clone schema differs from the source table schema")
    timestamp_sql = _utc_iso(timestamp)
    source_sql = _row_multiset_sql(str(frozen["source_table"]), list(source.schema), timestamp_sql)
    destination_sql = _row_multiset_sql(destination_ref, list(destination.schema))
    reused_source = _reuse_recorded_read_query(
        client,
        location,
        purpose="m8-restore-verify",
        table_ref=str(frozen["source_table"]),
        require_time_travel=True,
    )
    source_rows, source_job = reused_source or _run_read_query(
        client, bigquery, sql=source_sql, purpose="m8-restore-verify", location=location
    )
    reused_clone = _reuse_recorded_read_query(
        client,
        location,
        purpose="m8-restore-verify",
        table_ref=destination_ref,
        require_time_travel=False,
    )
    clone_rows, clone_job = reused_clone or _run_read_query(
        client, bigquery, sql=destination_sql, purpose="m8-restore-verify", location=location
    )
    if len(source_rows) != 1 or len(clone_rows) != 1:
        raise RestoreDrillError("restore comparison query did not return one aggregate row per table")
    source_count = int(source_rows[0]["row_count"])
    clone_count = int(clone_rows[0]["row_count"])
    source_hash = str(source_rows[0]["multiset_sha256"])
    clone_hash = str(clone_rows[0]["multiset_sha256"])
    if source_count != clone_count or source_hash != clone_hash:
        raise RestoreDrillError("clone row count or duplicate-preserving multiset hash differs")

    storage_sql = f"""
    SELECT total_logical_bytes, total_physical_bytes
    FROM `{project}.region-{location}.INFORMATION_SCHEMA.TABLE_STORAGE`
    WHERE table_schema = @dataset_name AND table_name = @table_name
    """
    logical_storage_bytes, physical_storage_bytes = _table_storage_bytes(destination)
    storage_job = None
    storage_status = "TABLES_GET_METADATA"
    storage_error = None
    if physical_storage_bytes is None:
        previous_denial = any(
            item.get("purpose") == "m8-restore-storage-check"
            and item.get("status") == "DRY_RUN_FORBIDDEN"
            for item in receipt.get("jobs", [])
        )
        if previous_denial:
            storage_status = "PHYSICAL_STORAGE_UNAVAILABLE_PERMISSION_DENIED"
            storage_error = "INFORMATION_SCHEMA.TABLE_STORAGE returned 403; no IAM changes are authorized"
        else:
            try:
                storage_rows, storage_job = _run_read_query(
                    client,
                    bigquery,
                    sql=storage_sql,
                    purpose="m8-restore-storage-check",
                    location=location,
                    parameters=[
                        bigquery.ScalarQueryParameter("dataset_name", "STRING", DESTINATION_DATASET),
                        bigquery.ScalarQueryParameter("table_name", "STRING", DESTINATION_TABLE),
                    ],
                )
                if len(storage_rows) != 1:
                    raise RestoreDrillError("M8 clone storage metadata did not return one destination row")
                logical_storage_bytes = int(storage_rows[0]["total_logical_bytes"] or 0)
                physical_storage_bytes = int(storage_rows[0]["total_physical_bytes"] or 0)
                storage_status = "INFORMATION_SCHEMA_TABLE_STORAGE"
            except Forbidden:
                storage_status = "PHYSICAL_STORAGE_UNAVAILABLE_PERMISSION_DENIED"
                storage_error = "INFORMATION_SCHEMA.TABLE_STORAGE returned 403; no IAM changes are authorized"
    verified_at = datetime.now(timezone.utc)
    # Comparison queries persist their own job records while the local receipt
    # snapshot is in use. Reload before writing the final receipt so a later
    # cold resume can reuse those exact settled jobs.
    receipt = _read_json(RESTORE_RECEIPT_PATH)
    submitted_at = _parse_utc(str(receipt.get("submitted_at_utc", "")))
    clone_started = _parse_utc(str(receipt.get("clone_started_at_utc", "")))
    clone_ended = _parse_utc(str(receipt.get("clone_ended_at_utc", "")))
    parity_ended = max(source_job.ended, clone_job.ended)
    receipt.update(
        {
            "status": (
                "RESTORED_AND_VERIFIED"
                if physical_storage_bytes is not None
                else "RESTORED_ROW_PARITY_STORAGE_BYTES_UNAVAILABLE"
            ),
            "source_table_type": source.table_type,
            "source_timestamp_utc": timestamp_sql,
            "source_creation_time_utc": _utc_iso(source.created),
            "source_dataset_max_time_travel_hours": int(frozen["source_dataset_max_time_travel_hours"]),
            "destination_table": destination_ref,
            "destination_table_type": "CLONE",
            "destination_labels": labels,
            "destination_expiration_utc": _utc_iso(expiry),
            "schema_equal": True,
            "source_row_count": source_count,
            "clone_row_count": clone_count,
            "source_multiset_sha256": source_hash,
            "clone_multiset_sha256": clone_hash,
            "logical_bytes_source": int(getattr(source, "num_bytes", 0) or 0),
            "logical_bytes_clone": int(getattr(destination, "num_bytes", 0) or 0),
            "physical_storage_bytes_clone": physical_storage_bytes,
            "logical_storage_bytes_clone": logical_storage_bytes,
            "storage_metadata_status": storage_status,
            "storage_metadata_error": storage_error,
            "source_compare_job_id": source_job.job_id,
            "clone_compare_job_id": clone_job.job_id,
            "storage_metadata_job_id": storage_job.job_id if storage_job is not None else None,
            "verified_at_utc": _utc_iso(verified_at),
            "clone_server_seconds": round((clone_ended - clone_started).total_seconds(), 3),
            "clone_submit_to_done_seconds": round((clone_ended - submitted_at).total_seconds(), 3),
            "restore_rto_seconds": round((parity_ended - submitted_at).total_seconds(), 3),
            "submit_to_final_receipt_seconds": round((verified_at - submitted_at).total_seconds(), 3),
            "rpo_assumption": "table state at the completed M5 publication copy-job end timestamp",
            "metric_label": "sandbox restore RTO: submission to parity-query completion; not production MTTR or an SLA",
            "source_mutation": "none",
            "cumulative_billed_bytes": _current_ledger_bytes(),
        }
    )
    _write_json(RESTORE_RECEIPT_PATH, receipt)
    print(
        json.dumps(
            {
                "result": receipt["status"],
                "row_count": clone_count,
                "schema_equal": True,
                "restore_rto_seconds": receipt["restore_rto_seconds"],
                "cumulative_billed_bytes": receipt["cumulative_billed_bytes"],
                "logical_storage_bytes_clone": logical_storage_bytes,
                "physical_storage_bytes_clone": physical_storage_bytes,
                "storage_metadata_status": storage_status,
            },
            sort_keys=True,
        )
    )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    actions = parser.add_mutually_exclusive_group(required=True)
    actions.add_argument("--discover", action="store_true", help="read-only source/job evidence and private freeze")
    actions.add_argument("--apply", action="store_true", help="create only the frozen M8 restore clone")
    args = parser.parse_args()
    try:
        if args.discover:
            _discover()
        else:
            _apply()
        return 0
    except Exception as exc:
        print(f"M8 restore drill stopped: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
