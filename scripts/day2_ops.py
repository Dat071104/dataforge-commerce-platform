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
import subprocess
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
DEFAULT_SUBPROCESS_TIMEOUT_S = 900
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


def _live_project_id() -> str:
    return (
        os.environ.get("GCP_PROJECT_ID", "").strip()
        or os.environ.get("DATAFORGE_GCP_PROJECT", "").strip()
    )


def require_live_authorization() -> str | None:
    if os.environ.get("DATAFORGE_ALLOW_LIVE_OPS") != "1":
        return (
            "live mode refused: set DATAFORGE_ALLOW_LIVE_OPS=1 and GCP_PROJECT_ID "
            "(or DATAFORGE_GCP_PROJECT), or pass --dry-run"
        )
    if not _live_project_id():
        return (
            "live mode refused: GCP_PROJECT_ID (or DATAFORGE_GCP_PROJECT) is required, "
            "or pass --dry-run"
        )
    return None


def _default_dbt_bin() -> str:
    return os.environ.get("DBT_BIN") or shutil.which("dbt") or "dbt"


def _live_dbt_env(project_id: str, max_bytes_billed: int) -> dict[str, str]:
    env = os.environ.copy()
    env["DBT_DATAFORGE_PROJECT_ID"] = project_id
    env["DATAFORGE_M3_ENTRY_PROJECT"] = project_id
    env["DBT_DATAFORGE_MAX_BYTES_BILLED"] = str(max_bytes_billed)
    return env


def _dbt_command(
    dbt_bin: str,
    *,
    dbt_vars: dict[str, str],
    profiles_dir: str | None = None,
    target: str = "m3_dev",
) -> list[str]:
    cmd = [
        dbt_bin,
        "run",
        "--project-dir",
        "dbt/dataforge",
        "--select",
        "fct_order_lifecycle_daily",
        "--target",
        target,
    ]
    if profiles_dir:
        cmd.extend(["--profiles-dir", profiles_dir])
    cmd.extend(["--vars", json.dumps(dbt_vars, sort_keys=True)])
    return cmd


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
        chunk_days_list = [
            (cursor + timedelta(days=offset)).isoformat()
            for offset in range((chunk_end - cursor).days + 1)
        ]
        date_csv = ",".join(chunk_days_list)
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
                "dbt_vars": {"late_arrival_backfill_dates": date_csv},
                "dbt_command": (
                    "dbt run --project-dir dbt/dataforge "
                    "--select fct_order_lifecycle_daily "
                    f"--vars \"{{late_arrival_backfill_dates: '{date_csv}'}}\""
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


def execute_backfill_plan(
    plan: dict[str, Any],
    *,
    dbt_bin: str,
    profiles_dir: str | None = None,
    target: str = "m3_dev",
    project_id: str | None = None,
    runner: Any = None,
) -> tuple[dict[str, Any], int]:
    run_fn = runner or subprocess.run
    project = project_id or _live_project_id()
    env = _live_dbt_env(project, int(plan["maximum_bytes_billed"]))
    executed: list[dict[str, Any]] = []
    for chunk in plan["chunks"]:
        cmd = _dbt_command(
            dbt_bin,
            dbt_vars=dict(chunk["dbt_vars"]),
            profiles_dir=profiles_dir,
            target=target,
        )
        try:
            proc = run_fn(
                cmd,
                cwd=ROOT,
                env=env,
                capture_output=True,
                text=True,
                check=False,
                timeout=DEFAULT_SUBPROCESS_TIMEOUT_S,
            )
        except subprocess.TimeoutExpired:
            executed.append(
                {
                    "chunk": chunk["chunk"],
                    "start": chunk["start"],
                    "end": chunk["end"],
                    "returncode": 124,
                    "timed_out": True,
                    "dbt_command": cmd,
                    "error": f"dbt run timed out after {DEFAULT_SUBPROCESS_TIMEOUT_S}s",
                }
            )
            plan["executed_chunks"] = executed
            plan["returncodes"] = [item["returncode"] for item in executed]
            plan["status"] = "FAILED"
            plan["error"] = (
                f"dbt run timed out for chunk {chunk['chunk']} "
                f"after {DEFAULT_SUBPROCESS_TIMEOUT_S}s"
            )
            return plan, 1
        rc = int(getattr(proc, "returncode", 1))
        entry: dict[str, Any] = {
            "chunk": chunk["chunk"],
            "start": chunk["start"],
            "end": chunk["end"],
            "returncode": rc,
            "dbt_command": cmd,
        }
        if rc != 0:
            detail = str(getattr(proc, "stderr", "") or getattr(proc, "stdout", "") or "").strip()[-400:]
            if detail:
                entry["error"] = detail
        executed.append(entry)
        if rc != 0:
            plan["executed_chunks"] = executed
            plan["returncodes"] = [item["returncode"] for item in executed]
            plan["status"] = "FAILED"
            plan["error"] = f"dbt run failed for chunk {chunk['chunk']} (rc={rc})"
            return plan, 1
    plan["executed_chunks"] = executed
    plan["returncodes"] = [item["returncode"] for item in executed]
    plan["status"] = "SUCCESS"
    return plan, 0


def execute_replay_plan(
    plan: dict[str, Any],
    *,
    dbt_bin: str,
    profiles_dir: str | None = None,
    target: str = "m3_dev",
    project_id: str | None = None,
    skip_verify: bool = False,
    runner: Any = None,
) -> tuple[dict[str, Any], int]:
    run_fn = runner or subprocess.run
    project = project_id or _live_project_id()
    env = _live_dbt_env(project, int(plan["maximum_bytes_billed"]))
    cmd = _dbt_command(
        dbt_bin,
        dbt_vars=dict(plan["dbt_vars"]),
        profiles_dir=profiles_dir,
        target=target,
    )
    plan["executed_dbt_command"] = cmd
    try:
        proc = run_fn(
            cmd,
            cwd=ROOT,
            env=env,
            capture_output=True,
            text=True,
            check=False,
            timeout=DEFAULT_SUBPROCESS_TIMEOUT_S,
        )
    except subprocess.TimeoutExpired:
        plan["dbt_returncode"] = 124
        plan["timed_out"] = True
        plan["status"] = "FAILED"
        plan["error"] = f"dbt run timed out after {DEFAULT_SUBPROCESS_TIMEOUT_S}s"
        return plan, 1
    rc = int(getattr(proc, "returncode", 1))
    plan["dbt_returncode"] = rc
    if rc != 0:
        plan["status"] = "FAILED"
        plan["error"] = f"dbt run failed (rc={rc})"
        return plan, 1
    if skip_verify:
        plan["verify_returncode"] = None
        plan["verify_skipped"] = True
        plan["status"] = "SUCCESS"
        return plan, 0
    verify_cmd = [sys.executable, "scripts/verify_financial_controls.py"]
    plan["executed_verify_command"] = verify_cmd
    try:
        vproc = run_fn(
            verify_cmd,
            cwd=ROOT,
            env=env,
            capture_output=True,
            text=True,
            check=False,
            timeout=DEFAULT_SUBPROCESS_TIMEOUT_S,
        )
    except subprocess.TimeoutExpired:
        plan["verify_returncode"] = 124
        plan["timed_out"] = True
        plan["status"] = "FAILED"
        plan["error"] = (
            f"verify_financial_controls.py timed out after {DEFAULT_SUBPROCESS_TIMEOUT_S}s"
        )
        return plan, 1
    vrc = int(getattr(vproc, "returncode", 1))
    plan["verify_returncode"] = vrc
    if vrc != 0:
        plan["status"] = "FAILED"
        plan["error"] = f"verify_financial_controls.py failed (rc={vrc})"
        return plan, 1
    plan["status"] = "SUCCESS"
    return plan, 0


def build_incident_plan(lookback_hours: int, dry_run: bool) -> dict[str, Any]:
    if not 1 <= lookback_hours <= 720:
        raise ValueError("--lookback-hours must be within 1..720")
    project = os.environ.get("GCP_PROJECT_ID", "").strip() or os.environ.get(
        "DATAFORGE_GCP_PROJECT", ""
    ).strip() or "<GCP_PROJECT_ID>"
    raw_token = os.environ.get("DATAFORGE_SOAK_TOKEN", "").strip()
    run_token = raw_token if re.fullmatch(r"[a-z0-9]{8}", raw_token) else "<run_token>"
    airflow_instance = f"dataforge-m5-airflow-{run_token}"
    weather_job = f"m5-weather-{run_token}"
    dq_alert = f"m5-{run_token}-dq-p1"
    deadman_alert = f"m5-{run_token}-deadman"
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
        "alert_policies": [dq_alert, deadman_alert],
        "steps": [
            {
                "step": 1,
                "name": "Airflow VM status and scheduler heartbeat",
                "checks": [
                    f"{airflow_instance} status is RUNNING or TERMINATED",
                    "scheduler heartbeat logs inside the lookback window",
                ],
                "commands": [
                    f"gcloud compute instances describe {airflow_instance} "
                    "--format='value(status)'",
                    "gcloud logging read "
                    "'resource.type=\"gce_instance\" AND "
                    "labels.\"compute.googleapis.com/resource_name\"="
                    f"\"{airflow_instance}\"' "
                    f"--freshness={lookback_hours}h --limit=50",
                ],
            },
            {
                "step": 2,
                "name": "Cloud Run executions and BigQuery job errors",
                "commands": [
                    f"gcloud run jobs executions list --job {weather_job} "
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
    backfill.add_argument("--dbt-bin", default=_default_dbt_bin())
    backfill.add_argument("--profiles-dir", default=None)
    backfill.add_argument("--target", default="m3_dev")

    replay = subparsers.add_parser(
        "replay-late-facts", help="plan controlled late-fact partition reopen"
    )
    replay.add_argument("--dates", required=True)
    replay.add_argument(
        "--max-bytes-billed", type=int, default=DEFAULT_MAX_BYTES_BILLED
    )
    replay.add_argument("--dry-run", action="store_true")
    replay.add_argument("--dbt-bin", default=_default_dbt_bin())
    replay.add_argument("--profiles-dir", default=None)
    replay.add_argument("--target", default="m3_dev")
    replay.add_argument("--skip-verify", action="store_true")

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
            returncode = 0
            if not args.dry_run:
                plan, returncode = execute_backfill_plan(
                    plan,
                    dbt_bin=args.dbt_bin,
                    profiles_dir=args.profiles_dir,
                    target=args.target,
                    project_id=_live_project_id(),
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
            returncode = 0
            if not args.dry_run:
                plan, returncode = execute_replay_plan(
                    plan,
                    dbt_bin=args.dbt_bin,
                    profiles_dir=args.profiles_dir,
                    target=args.target,
                    project_id=_live_project_id(),
                    skip_verify=args.skip_verify,
                )
        else:
            plan = build_incident_plan(args.lookback_hours, args.dry_run)
            returncode = 0
    except ValueError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2
    print(json.dumps(plan, indent=2, sort_keys=True))
    return returncode


if __name__ == "__main__":
    raise SystemExit(main())
