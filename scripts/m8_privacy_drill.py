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

from dataforge.privacy.erasure import (
    M8_MAXIMUM_BYTES_BILLED,
    M8_PRIVACY_LABELS,
    M8_PRIVACY_TARGETS,
    M8_QUERY_TIMEOUT_SECONDS,
    ErasureDrillError,
    M8ErasureApplyError,
    M8ErasureTarget,
    apply_m8_cloud_erasure,
    m8_targets_from_manifest,
)
from dataforge.privacy.synthetic import generate_customer_profiles

M8_RESTORE_LABELS = {
    "team": "dataforge",
    "phase": "m8",
    "purpose": "m8-restore",
    "ttl": "2026-12-24",
    "managed_by": "codex",
}
M8_CUMULATIVE_BYTES_CAP = 50 * 1024**3
M8_MINIMUM_BILLED_BYTES = 10 * 1024**2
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
    path.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def _datetime_utc(value: Any) -> str | None:
    if not isinstance(value, datetime) or value.tzinfo is None:
        return None
    return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _read_ledger(ledger_path: Path) -> tuple[int, set[str]]:
    if not ledger_path.exists():
        ledger_path.parent.mkdir(parents=True, exist_ok=True)
        ledger_path.write_text(
            "# M8.1 + M8.2 BigQuery billed-bytes ledger\n\n"
            "| job_id | purpose | estimated_bytes | billed_bytes | status |\n"
            "| --- | --- | ---: | ---: | --- |\n"
            "| m8_daily_soak_check_20261210_1047z | m8-daily-soak-check | 500 | 20971520 | DONE |\n",
            encoding="utf-8",
        )
    total = 0
    job_ids: set[str] = set()
    for line in ledger_path.read_text(encoding="utf-8").splitlines():
        if not line.startswith("|") or line.startswith("| ---") or line.startswith("| job_id"):
            continue
        cells = [cell.strip() for cell in line.strip().strip("|").split("|")]
        if len(cells) != 5:
            raise M8CloudGuardError("M8 billed-bytes ledger has a malformed row")
        job_id, _, _, billed, _ = cells
        try:
            billed_bytes = int(billed)
        except ValueError as exc:
            raise M8CloudGuardError("M8 billed-bytes ledger has a non-integer byte count") from exc
        if job_id in job_ids:
            raise M8CloudGuardError("M8 billed-bytes ledger contains a duplicate job ID")
        job_ids.add(job_id)
        total += billed_bytes
    return total, job_ids


def _ledger_entries(ledger_path: Path) -> list[dict[str, Any]]:
    if not ledger_path.exists():
        raise M8CloudGuardError("M8 resume requires the private billed-bytes ledger")
    entries: list[dict[str, Any]] = []
    for line in ledger_path.read_text(encoding="utf-8").splitlines():
        if not line.startswith("|") or line.startswith("| ---") or line.startswith("| job_id"):
            continue
        cells = [cell.strip() for cell in line.strip().strip("|").split("|")]
        if len(cells) != 5:
            raise M8CloudGuardError("M8 billed-bytes ledger has a malformed row")
        try:
            estimated_bytes, billed_bytes = int(cells[2]), int(cells[3])
        except ValueError as exc:
            raise M8CloudGuardError("M8 billed-bytes ledger contains invalid byte counts") from exc
        entries.append(
            {
                "job_id": cells[0],
                "purpose": cells[1],
                "estimated_bytes": estimated_bytes,
                "billed_bytes": billed_bytes,
                "status": cells[4],
            }
        )
    return entries


def _append_ledger(
    ledger_path: Path,
    *,
    job_id: str,
    purpose: str,
    estimated_bytes: int,
    billed_bytes: int,
    status: str,
) -> int:
    total, job_ids = _read_ledger(ledger_path)
    if not job_id or job_id in job_ids:
        raise M8CloudGuardError("M8 job ID is missing or already present in the billed-bytes ledger")
    if billed_bytes < 0 or estimated_bytes < 0:
        raise M8CloudGuardError("M8 billed-byte counts cannot be negative")
    with ledger_path.open("a", encoding="utf-8", newline="\n") as stream:
        stream.write(
            f"| {job_id} | {purpose} | {estimated_bytes} | {billed_bytes} | {status} |\n"
        )
    return total + billed_bytes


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
        query_parameters=query_parameters,
        labels=labels,
        use_legacy_sql=False,
    )
    job = None
    job_id = f"m8_{purpose.replace('-', '_')}_{uuid.uuid4().hex}"
    try:
        job = client.query(sql, job_config=config, job_id=job_id, location=location, job_retry=None)
        rows = list(job.result(timeout=M8_QUERY_TIMEOUT_SECONDS))
    except Exception:
        ledger_job_id = getattr(job, "job_id", None) if job is not None else job_id
        if ledger_job_id:
            billed = int(getattr(job, "total_bytes_billed", 0) or 0)
            cumulative = _append_ledger(
                ledger_path,
                job_id=ledger_job_id,
                purpose=purpose,
                estimated_bytes=estimate,
                billed_bytes=billed,
                status="FAILED",
            )
            try:
                if job is None or not job.done():
                    client.cancel_job(ledger_job_id, location=location)
            except Exception as cancel_error:
                if cancel_error.__class__.__name__ not in {"NotFound", "NotFoundError"}:
                    raise M8CloudGuardError(
                        "M8 job failed and its exact job ID could not be confirmed cancelled"
                    ) from cancel_error
            if cumulative > M8_CUMULATIVE_BYTES_CAP:
                raise M8CloudGuardError("M8 cumulative billed bytes exceeded the frozen 50-GiB limit")
        raise
    billed = int(getattr(job, "total_bytes_billed", 0) or 0)
    cumulative = _append_ledger(
        ledger_path,
        job_id=getattr(job, "job_id", job_id),
        purpose=purpose,
        estimated_bytes=estimate,
        billed_bytes=billed,
        status="DONE",
    )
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
    ledger_path = _private_receipt_path(manifest_path, "bytes_ledger.md")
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
        if entry["purpose"].startswith("m8-") and entry["purpose"] != "m8-daily-soak-check"
    ]
    expected: dict[str, str] = {
        "m8-m8-privacy-schema": "DONE",
        "m8-m8-restore-schema": "DONE",
        "m8-privacy-raw-ctas": "FAILED",
    }
    purposes = [entry["purpose"] for entry in entries]
    if len(entries) != 3 or sorted(purposes) != sorted(expected):
        raise M8CloudGuardError("M8 resume ledger does not prove the exact schema/raw-CTAS partial state")
    for entry in entries:
        if entry["status"] != expected[entry["purpose"]]:
            raise M8CloudGuardError("M8 resume ledger contains an unexpected job status")
        if entry["billed_bytes"] != 0 and entry["purpose"] == "m8-privacy-raw-ctas":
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
        if entry["status"] == "DONE" and error_result:
            raise M8CloudGuardError("M8 schema job recorded DONE but BigQuery reports an error")
        if entry["status"] == "FAILED":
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


def _run_m8_1(
    client: Any,
    manifest: Mapping[str, Any],
    manifest_path: Path,
    *,
    resume: bool = False,
) -> dict[str, Any]:
    preflight = (
        _verify_m8_resume(client, manifest, manifest_path)
        if resume
        else _require_fresh_preflight(manifest_path)
    )
    project_id = str(manifest["project_id"])
    location = str(manifest["location"])
    table_entries = {item["table"]: item for item in manifest["table_manifest"]}
    ledger_path = _private_receipt_path(manifest_path, "bytes_ledger.md")
    partition_date = date.fromisoformat(manifest["retention"]["partition_date_utc"])
    if partition_date != datetime.now(timezone.utc).date():
        raise M8CloudGuardError("frozen M8 ingestion partition is no longer today's UTC date")
    ingested_at_timestamp = datetime.now(timezone.utc)
    ingested_at = ingested_at_timestamp.isoformat().replace("+00:00", "Z")
    expiry = str(manifest["retention"]["table_expiration_utc"])
    retention_plan = {
        "recorded_before_create": True,
        "partition_column": "DATE(ingested_at)",
        "partition_date_utc": partition_date.isoformat(),
        "partition_start_utc": f"{partition_date.isoformat()}T00:00:00Z",
        "partition_expiration_days": 14,
        "predicted_partition_expiry_utc": manifest["retention"]["table_expiration_utc"],
        "table_expiration_utc": expiry,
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

    erasure_job_records: list[dict[str, Any]] = []

    def before_delete_job() -> int:
        assert_m8_job_window(datetime.now(timezone.utc))
        total, _ = _read_ledger(ledger_path)
        remaining = M8_CUMULATIVE_BYTES_CAP - total
        if remaining < M8_MINIMUM_BILLED_BYTES:
            raise M8CloudGuardError("M8 deletion would exceed the remaining cumulative byte reserve")
        return remaining

    def record_delete_job(
        *, job: Any, target: M8ErasureTarget, status: str, job_id: str | None
    ) -> None:
        job_id = (getattr(job, "job_id", None) if job is not None else None) or job_id
        billed = int(getattr(job, "total_bytes_billed", 0) or 0) if job is not None else 0
        estimated = M8_MINIMUM_BILLED_BYTES
        if job_id:
            cumulative = _append_ledger(
                ledger_path,
                job_id=job_id,
                purpose="m8-erasure-delete",
                estimated_bytes=estimated,
                billed_bytes=billed,
                status=status,
            )
        else:
            cumulative, _ = _read_ledger(ledger_path)
        erasure_job_records.append(
            {
                "layer": target.layer,
                "job_id": job_id,
                "status": status,
                "billed_bytes": billed,
                "cumulative_billed_bytes": cumulative,
                "submitted_at_utc": _datetime_utc(getattr(job, "created", None)),
                "started_at_utc": _datetime_utc(getattr(job, "started", None)),
                "ended_at_utc": _datetime_utc(getattr(job, "ended", None)),
            }
        )

    try:
        apply_m8_cloud_erasure(
            client,
            targets,
            target_token,
            project_id=project_id,
            apply=True,
            before_job=before_delete_job,
            job_labels=_job_labels("m8-erasure-delete"),
            on_job=record_delete_job,
        )
    except M8ErasureApplyError as exc:
        raise M8CloudGuardError(
            f"M8 erasure partially stopped at {exc.failed_layer}; completed {len(exc.completed)} layers; "
            f"cancellation_confirmed={exc.cancellation_confirmed}; see private ledger for exact M8 job IDs"
        ) from exc

    repeated = apply_m8_cloud_erasure(
        client,
        targets,
        target_token,
        project_id=project_id,
        apply=True,
        before_job=before_delete_job,
        job_labels=_job_labels("m8-erasure-delete"),
        on_job=record_delete_job,
    )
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
        "erasure_jobs": erasure_job_records,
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
    mode.add_argument("--resume", action="store_true", help="resume only a ledger-proven M8.1 partial run")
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
