"""Offline-safe Day-2 operations: contract checks and bounded execution plans.

Every subcommand is dry-run safe by default: it prints a deterministic plan and
makes zero cloud calls. Live mode fails closed unless DATAFORGE_ALLOW_LIVE_OPS=1
and GCP_PROJECT_ID are set. No project IDs, emails, or credentials are embedded.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import sys
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import yaml

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

MAX_BYTES_BILLED_CAP = 10 * 1024**3
DEFAULT_MAX_BYTES_BILLED = 1024**3
DEFAULT_LOOKBACK_HOURS = 24
MAX_CHUNK_DAYS = 14
MAX_REPLAY_DATES = 31
ISO_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
DIRECT_PII_FIELDS = {
    "email",
    "phone",
    "phone_number",
    "full_name",
    "national_id",
    "cccd",
    "date_of_birth",
    "birth_date",
    "salary",
}
CONTRACT_REQUIRED_KEYS = (
    "apiVersion",
    "kind",
    "id",
    "name",
    "version",
    "status",
    "domain",
    "dataProduct",
    "schema",
)
ALLOWED_CLASSIFICATIONS = {"public", "internal", "confidential", "restricted"}


def parse_iso_date(raw: str, label: str = "date") -> date:
    value = raw.strip()
    if not ISO_DATE_RE.match(value):
        raise ValueError(f"{label} must use YYYY-MM-DD")
    try:
        return date.fromisoformat(value)
    except ValueError as exc:
        raise ValueError(f"{label} is not a valid calendar date") from exc


def validate_max_bytes_billed(value: int) -> int:
    if value <= 0 or value > MAX_BYTES_BILLED_CAP:
        raise ValueError(
            "--max-bytes-billed must be within 1.."
            f"{MAX_BYTES_BILLED_CAP} bytes (10 GiB FinOps hard ceiling)"
        )
    return value


def require_live_authorization() -> str | None:
    if os.environ.get("DATAFORGE_ALLOW_LIVE_OPS") != "1":
        return (
            "live mode refused: set DATAFORGE_ALLOW_LIVE_OPS=1 and GCP_PROJECT_ID, "
            "or pass --dry-run"
        )
    if not os.environ.get("GCP_PROJECT_ID", "").strip():
        return "live mode refused: GCP_PROJECT_ID is required, or pass --dry-run"
    return None


def _relative(path: Path) -> str:
    return path.relative_to(ROOT).as_posix()


def _validate_contract(path: Path) -> list[str]:
    rel = _relative(path)
    errors: list[str] = []
    try:
        data = yaml.safe_load(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, yaml.YAMLError) as exc:
        return [f"{rel}: YAML parse failed ({type(exc).__name__})"]
    if not isinstance(data, dict) or not data:
        return [f"{rel}: contract root must be a non-empty mapping"]
    for key in CONTRACT_REQUIRED_KEYS:
        if key not in data:
            errors.append(f"{rel}: missing required key '{key}'")
    if data.get("kind") != "DataContract":
        errors.append(f"{rel}: kind must be DataContract")
    schema = data.get("schema")
    if not isinstance(schema, list) or not schema:
        errors.append(f"{rel}: schema must be a non-empty list")
        return errors
    for table_index, table in enumerate(schema):
        if not isinstance(table, dict) or not str(table.get("name", "")).strip():
            errors.append(f"{rel}: schema[{table_index}] must be a named mapping")
            continue
        table_name = str(table["name"]).strip()
        properties = table.get("properties")
        if not isinstance(properties, list) or not properties:
            errors.append(f"{rel}: schema[{table_name}] properties must be non-empty")
            continue
        for prop_index, prop in enumerate(properties):
            if not isinstance(prop, dict) or not str(prop.get("name", "")).strip():
                errors.append(
                    f"{rel}: schema[{table_name}].properties[{prop_index}] needs a name"
                )
                continue
            prop_name = str(prop["name"]).strip()
            if not str(prop.get("logicalType", "")).strip():
                errors.append(f"{rel}: {table_name}.{prop_name} needs logicalType")
            lowered = prop_name.lower()
            if lowered in DIRECT_PII_FIELDS:
                errors.append(
                    f"{rel}: {table_name}.{prop_name} is a direct identity field; "
                    "contract must not expose raw PII"
                )
            classification = str(prop.get("classification", "")).strip().lower()
            pii_type = str(prop.get("pii_type", prop.get("piiType", ""))).strip().lower()
            if classification and classification not in ALLOWED_CLASSIFICATIONS:
                errors.append(
                    f"{rel}: {table_name}.{prop_name} has unknown classification"
                )
            if pii_type and not classification:
                errors.append(
                    f"{rel}: {table_name}.{prop_name} declares pii_type without classification"
                )
            if pii_type and classification == "public":
                errors.append(
                    f"{rel}: {table_name}.{prop_name} marks PII as public"
                )
    return errors


def _run_manifest_pii_guard() -> tuple[str, list[str]]:
    manifest = ROOT / "dbt" / "dataforge" / "target" / "manifest.json"
    if not manifest.is_file():
        return "skipped_no_manifest", []
    try:
        from scripts.week9_pii_guard import ManifestGuardError, scan_manifest_file
    except ImportError as exc:
        return "error", [f"week9_pii_guard import failed: {type(exc).__name__}"]
    try:
        result = scan_manifest_file(manifest)
    except (ManifestGuardError, OSError, ValueError) as exc:
        return "error", [f"week9_pii_guard: {type(exc).__name__}: {exc}"]
    if result.findings:
        failures = [
            f"{finding.model}.{finding.column}: {finding.reason}"
            for finding in result.findings
        ]
        return "fail", failures
    return "pass", []


def run_contract_check() -> int:
    contracts_root = ROOT / "contracts"
    paths = sorted(
        {p for p in contracts_root.rglob("*.y*ml") if p.is_file()},
        key=lambda p: _relative(p),
    )
    errors: list[str] = []
    if not paths:
        errors.append("contracts/: no YAML contracts found")
    for path in paths:
        errors.extend(_validate_contract(path))
    guard_status, guard_errors = _run_manifest_pii_guard()
    errors.extend(guard_errors)
    cli = shutil.which("datacontract")
    result = {
        "command": "contract-check",
        "status": "PASS" if not errors else "FAIL",
        "contracts_checked": len(paths),
        "contract_files": [_relative(path) for path in paths],
        "pii_guard": guard_status,
        "datacontract_cli": "present" if cli else "absent",
        "errors": errors,
    }
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0 if not errors else 1


def build_backfill_plan(
    start_raw: str,
    end_raw: str,
    chunk_days: int,
    max_bytes_billed: int,
    dry_run: bool,
) -> dict[str, Any]:
    start = parse_iso_date(start_raw, "--start")
    end = parse_iso_date(end_raw, "--end")
    if start > end:
        raise ValueError("--start must be on or before --end")
    if not 1 <= chunk_days <= MAX_CHUNK_DAYS:
        raise ValueError(f"--chunk-days must be within 1..{MAX_CHUNK_DAYS}")
    validate_max_bytes_billed(max_bytes_billed)
    chunks: list[dict[str, Any]] = []
    cursor = start
    while cursor <= end:
        chunk_end = min(cursor + timedelta(days=chunk_days - 1), end)
        chunks.append(
            {
                "chunk": len(chunks) + 1,
                "start": cursor.isoformat(),
                "end": chunk_end.isoformat(),
                "inclusive_days": (chunk_end - cursor).days + 1,
                "strategy": "insert_overwrite",
                "partition_column": "order_date",
                "maximum_bytes_billed": max_bytes_billed,
                "finops_flag": f"--maximum_bytes_billed={max_bytes_billed}",
                "dbt_command": (
                    "dbt run --project-dir dbt/dataforge "
                    "--select fct_order_lifecycle_daily "
                    f"--vars \"{{backfill_start: '{cursor.isoformat()}', "
                    f"backfill_end: '{chunk_end.isoformat()}'}}\""
                ),
            }
        )
        cursor = chunk_end + timedelta(days=1)
    return {
        "command": "backfill",
        "mode": "dry_run" if dry_run else "live",
        "model": "fct_order_lifecycle_daily",
        "strategy": "insert_overwrite",
        "partition_column": "order_date",
        "start": start.isoformat(),
        "end": end.isoformat(),
        "inclusive_days": (end - start).days + 1,
        "chunk_days": chunk_days,
        "chunk_count": len(chunks),
        "maximum_bytes_billed": max_bytes_billed,
        "finops_flag": f"--maximum_bytes_billed={max_bytes_billed}",
        "chunks": chunks,
    }


def _parse_replay_dates(raw: str) -> tuple[list[str], int]:
    if not raw or not raw.strip():
        raise ValueError("--dates must be a non-empty comma-separated ISO date list")
    tokens = [token.strip() for token in raw.split(",")]
    if any(not token for token in tokens):
        raise ValueError("--dates contains an empty date token")
    parsed = [parse_iso_date(token, "--dates") for token in tokens]
    unique = sorted(set(parsed))
    if len(unique) > MAX_REPLAY_DATES:
        raise ValueError(f"--dates accepts at most {MAX_REPLAY_DATES} unique dates")
    return [item.isoformat() for item in unique], len(parsed) - len(unique)


def build_replay_plan(
    dates_raw: str,
    max_bytes_billed: int,
    dry_run: bool,
) -> dict[str, Any]:
    dates, duplicates_removed = _parse_replay_dates(dates_raw)
    validate_max_bytes_billed(max_bytes_billed)
    date_csv = ",".join(dates)
    return {
        "command": "replay-late-facts",
        "mode": "dry_run" if dry_run else "live",
        "model": "fct_order_lifecycle_daily",
        "strategy": "insert_overwrite",
        "partition_column": "order_date",
        "lookback_window_days": 14,
        "dates": dates,
        "date_count": len(dates),
        "duplicates_removed": duplicates_removed,
        "maximum_bytes_billed": max_bytes_billed,
        "finops_flag": f"--maximum_bytes_billed={max_bytes_billed}",
        "dbt_vars": {"late_arrival_backfill_dates": date_csv},
        "dbt_command": (
            "dbt run --project-dir dbt/dataforge "
            "--select fct_order_lifecycle_daily "
            f"--vars \"{{late_arrival_backfill_dates: '{date_csv}'}}\""
        ),
        "post_replay_check": [
            "python",
            "scripts/verify_financial_controls.py",
        ],
    }


def build_incident_plan(lookback_hours: int, dry_run: bool) -> dict[str, Any]:
    if not 1 <= lookback_hours <= 720:
        raise ValueError("--lookback-hours must be within 1..720")
    project = os.environ.get("GCP_PROJECT_ID", "").strip() or "<GCP_PROJECT_ID>"
    jobs_sql = (
        "SELECT job_id, job_type, state, error_result.message AS error_message,\n"
        "       total_bytes_billed, creation_time\n"
        "FROM `region-us-central1`.INFORMATION_SCHEMA.JOBS_BY_PROJECT\n"
        f"WHERE creation_time >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL {lookback_hours} HOUR)\n"
        "  AND state = 'DONE' AND error_result IS NOT NULL\n"
        "ORDER BY creation_time DESC\n"
        "LIMIT 50"
    )
    dq_sql = (
        "SELECT ts, run_id, check_id, layer, severity, status, failing_rows, published\n"
        f"FROM `{project}.m_soak_dq.dq_results`\n"
        f"WHERE ts >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL {lookback_hours} HOUR)\n"
        "ORDER BY ts DESC\n"
        "LIMIT 50"
    )
    metadata_sql = (
        "SELECT run_id, status, started_at, ended_at, job_ids_json\n"
        f"FROM `{project}.m_soak_dq.run_metadata`\n"
        "ORDER BY ended_at DESC\n"
        "LIMIT 20"
    )
    return {
        "command": "incident-triage",
        "mode": "dry_run" if dry_run else "read_only",
        "read_only": True,
        "mutates_cloud_state": False,
        "lookback_hours": lookback_hours,
        "alert_policies": ["m5-m5soak01-dq-p1", "m5-m5soak01-deadman"],
        "steps": [
            {
                "step": 1,
                "name": "Airflow VM status and scheduler heartbeat",
                "checks": [
                    "dataforge-m5-airflow-m5soak01 status is RUNNING or TERMINATED",
                    "scheduler heartbeat logs inside the lookback window",
                ],
                "commands": [
                    "gcloud compute instances describe dataforge-m5-airflow-m5soak01 "
                    "--format='value(status)'",
                    "gcloud logging read "
                    "'resource.type=\"gce_instance\" AND "
                    "labels.\"compute.googleapis.com/resource_name\"="
                    "\"dataforge-m5-airflow-m5soak01\"' "
                    f"--freshness={lookback_hours}h --limit=50",
                ],
            },
            {
                "step": 2,
                "name": "Cloud Run executions and BigQuery job errors",
                "commands": [
                    "gcloud run jobs executions list --job m5-weather-m5soak01 "
                    "--region us-central1 --limit 20",
                ],
                "queries": [
                    {
                        "name": "bigquery_job_errors",
                        "maximum_bytes_billed": DEFAULT_MAX_BYTES_BILLED,
                        "finops_flag": (
                            f"--maximum_bytes_billed={DEFAULT_MAX_BYTES_BILLED}"
                        ),
                        "sql": jobs_sql,
                    }
                ],
            },
            {
                "step": 3,
                "name": "WAP/DQ gate rows before any re-run",
                "queries": [
                    {
                        "name": "dq_results",
                        "maximum_bytes_billed": DEFAULT_MAX_BYTES_BILLED,
                        "finops_flag": (
                            f"--maximum_bytes_billed={DEFAULT_MAX_BYTES_BILLED}"
                        ),
                        "sql": dq_sql,
                    },
                    {
                        "name": "run_metadata",
                        "maximum_bytes_billed": DEFAULT_MAX_BYTES_BILLED,
                        "finops_flag": (
                            f"--maximum_bytes_billed={DEFAULT_MAX_BYTES_BILLED}"
                        ),
                        "sql": metadata_sql,
                    },
                ],
            },
        ],
    }


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="command", required=True)

    subparsers.add_parser("contract-check", help="validate ODCS contracts offline")

    backfill = subparsers.add_parser("backfill", help="plan chunked dbt backfill")
    backfill.add_argument("--start", required=True)
    backfill.add_argument("--end", required=True)
    backfill.add_argument("--chunk-days", type=int, default=7)
    backfill.add_argument(
        "--max-bytes-billed", type=int, default=DEFAULT_MAX_BYTES_BILLED
    )
    backfill.add_argument("--dry-run", action="store_true")

    replay = subparsers.add_parser(
        "replay-late-facts", help="plan controlled late-fact partition reopen"
    )
    replay.add_argument("--dates", required=True)
    replay.add_argument(
        "--max-bytes-billed", type=int, default=DEFAULT_MAX_BYTES_BILLED
    )
    replay.add_argument("--dry-run", action="store_true")

    triage = subparsers.add_parser(
        "incident-triage", help="print read-only 3-step incident triage plan"
    )
    triage.add_argument("--lookback-hours", type=int, default=DEFAULT_LOOKBACK_HOURS)
    triage.add_argument("--dry-run", action="store_true")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    if args.command == "contract-check":
        return run_contract_check()
    try:
        if args.command == "backfill":
            if not args.dry_run:
                refusal = require_live_authorization()
                if refusal:
                    print(refusal, file=sys.stderr)
                    return 2
            plan = build_backfill_plan(
                args.start,
                args.end,
                args.chunk_days,
                args.max_bytes_billed,
                args.dry_run,
            )
        elif args.command == "replay-late-facts":
            if not args.dry_run:
                refusal = require_live_authorization()
                if refusal:
                    print(refusal, file=sys.stderr)
                    return 2
            plan = build_replay_plan(
                args.dates,
                args.max_bytes_billed,
                args.dry_run,
            )
        else:
            plan = build_incident_plan(args.lookback_hours, args.dry_run)
    except ValueError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2
    print(json.dumps(plan, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
