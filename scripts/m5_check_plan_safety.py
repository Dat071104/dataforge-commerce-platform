#!/usr/bin/env python3
"""Verify M5 Terraform plan JSON satisfies R1-R3 staging, B1 allowlists, and protection rules."""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import sys
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[1]
_SOAK_DEPLOY_DIR = REPO_ROOT / "deploy" / "airflow_vm" / "m5_soak"
_BUILD_SCRIPT_PATH = _SOAK_DEPLOY_DIR / "build_images.sh"
_RUNTIME_SCRIPT_PATH = _SOAK_DEPLOY_DIR / "startup_soak.sh"

_DIGEST_RE = re.compile(
    r"^us-central1-docker\.pkg\.dev/[a-z0-9-]+/dataforge-m5-[a-z0-9]{8}/[a-z0-9-]+@sha256:([0-9a-f]{64})$"
)

PROTECTED_STATEFUL_AND_IDENTITY_PREFIXES: tuple[str, ...] = (
    "google_bigquery_dataset.soak",
    "google_bigquery_dataset.ci_pr",
    "google_compute_disk.soak_data",
    "google_compute_instance.soak_airflow",
    "google_compute_network.soak",
    "google_compute_subnetwork.soak",
    "google_compute_router.soak",
    "google_compute_router_nat.soak",
    "google_compute_firewall.allow_iap",
    "google_compute_firewall.deny_public_admin",
    "google_compute_instance_iam_member.schedule_service_agent",
    "google_service_account.airflow",
    "google_service_account.weather",
    "google_secret_manager_secret.soak",
    "google_secret_manager_secret_version.soak",
    "google_storage_bucket.soak_data",
    "google_storage_bucket.soak_state",
    "google_artifact_registry_repository.soak",
    "google_project_iam_custom_role.weather_job_runner",
    "google_project_iam_custom_role.schedule_start_stop",
)

_DESTRUCTIVE_ACTIONS = frozenset({"delete", "forget", "removed"})

_STAGE_B_PATTERNS: tuple[re.Pattern[str], ...] = tuple(
    re.compile(p)
    for p in (
        r'^google_bigquery_dataset\.soak\["(m_soak_raw|m_soak_core|m_soak_marts|m_soak_dq)"\]$',
        r'^google_bigquery_dataset\.ci_pr\["dbt_ci_pr_[0-9]+"\]$',
        r"^google_storage_bucket\.soak_data\[0\]$",
        r"^google_artifact_registry_repository\.soak\[0\]$",
        r"^google_service_account\.(airflow|weather)\[0\]$",
        r'^google_secret_manager_secret\.soak\["(fernet|metadata_db_password|admin_password|source_db_password)"\]$',
        r'^google_secret_manager_secret_version\.soak\["(fernet|metadata_db_password|admin_password|source_db_password)"\]$',
        r'^google_bigquery_dataset_iam_member\.airflow_datasets\["(m_soak_raw|m_soak_core|m_soak_marts|m_soak_dq)"\]$',
        r'^google_bigquery_dataset_iam_member\.weather_datasets\["(m_soak_raw|m_soak_dq)"\]$',
        r'^google_bigquery_dataset_iam_member\.ci_pr_datasets\["dbt_ci_pr_[0-9]+"\]$',
        r"^google_storage_bucket_iam_member\.(airflow|weather)_bucket_object_(creator|viewer)\[0\]$",
        r"^google_artifact_registry_repository_iam_member\.airflow_ar_reader\[0\]$",
        r'^google_secret_manager_secret_iam_member\.airflow_accessor\["(fernet|metadata_db_password|admin_password|source_db_password)"\]$',
        r"^google_project_iam_member\.(airflow|weather)_(job_user|log_writer|metric_writer)\[0\]$",
    )
)

_STAGE_C1_EXTRA_PATTERNS: tuple[re.Pattern[str], ...] = tuple(
    re.compile(p)
    for p in (
        r"^google_compute_(network|subnetwork|router|router_nat)\.soak\[0\]$",
        r"^google_compute_firewall\.(allow_iap|deny_public_admin)\[0\]$",
        r"^google_compute_disk\.soak_data\[0\]$",
        r"^google_compute_instance\.soak_airflow\[0\]$",
        r"^google_project_iam_custom_role\.schedule_start_stop\[0\]$",
        r"^google_compute_instance_iam_member\.schedule_service_agent\[0\]$",
        r"^google_artifact_registry_repository_iam_member\.airflow_ar_temp_writer\[0\]$",
    )
)

_STAGE_C2_EXTRA_PATTERNS: tuple[re.Pattern[str], ...] = tuple(
    re.compile(p)
    for p in (
        r"^google_cloud_run_v2_job\.weather\[0\]$",
        r"^google_project_iam_custom_role\.weather_job_runner\[0\]$",
        r"^google_cloud_run_v2_job_iam_member\.airflow_run_weather\[0\]$",
        r'^google_logging_metric\.soak\["(dq_failure|heartbeat|cost)"\]$',
        r"^google_monitoring_alert_policy\.(dq_p1|deadman|cost_warning)\[0\]$",
        r"^google_monitoring_dashboard\.soak_slo\[0\]$",
    )
)

_STAGE_D_EXTRA_PATTERNS: tuple[re.Pattern[str], ...] = tuple(
    re.compile(p)
    for p in (
        r"^google_compute_resource_policy\.soak_window\[0\]$",
        r"^google_billing_budget\.soak_forecast\[0\]$",
    )
)

_C1R_ALLOWED_METADATA_KEYS: frozenset[str] = frozenset(
    {
        "startup-script",
        "dataforge-build-commit",
        "dataforge-build-bundle-uri",
        "dataforge-build-bundle-sha256",
        "dataforge-build-receipt-uri",
        "serial-port-logging-enable",
    }
)

_STAGE_ALLOWLISTS: dict[str, tuple[re.Pattern[str], ...]] = {
    "b": _STAGE_B_PATTERNS,
    "c1": _STAGE_B_PATTERNS + _STAGE_C1_EXTRA_PATTERNS,
    "c1r": _STAGE_B_PATTERNS + _STAGE_C1_EXTRA_PATTERNS,
    "c2": _STAGE_B_PATTERNS + _STAGE_C1_EXTRA_PATTERNS + _STAGE_C2_EXTRA_PATTERNS,
    "d": _STAGE_B_PATTERNS
    + _STAGE_C1_EXTRA_PATTERNS
    + _STAGE_C2_EXTRA_PATTERNS
    + _STAGE_D_EXTRA_PATTERNS,
}


def is_placeholder_digest(image_ref: Any) -> bool:
    """Return True if an image reference is missing, invalid, or uses an all-same-hex digest."""
    if not isinstance(image_ref, str):
        return True
    match = _DIGEST_RE.fullmatch(image_ref.strip())
    if match is None:
        return True
    hex_part = match.group(1)
    return len(set(hex_part)) <= 1


def _is_address_allowed_for_stage(address: str, stage: str) -> bool:
    patterns = _STAGE_ALLOWLISTS.get(stage)
    if patterns is None:
        return False
    return any(pattern.fullmatch(address) is not None for pattern in patterns)


def check_plan_safety(plan_doc: dict[str, Any], *, stage: str | None = None) -> list[str]:
    """Return invariant violations found in a Terraform plan JSON object."""
    violations: list[str] = []
    if stage is not None and stage not in _STAGE_ALLOWLISTS:
        return [f"unknown M5 stage {stage!r}; expected one of {sorted(_STAGE_ALLOWLISTS)}"]

    changes = plan_doc.get("resource_changes", [])
    if not isinstance(changes, list):
        return ["plan JSON resource_changes is not a list"]

    c1r_vm_updates = 0
    for item in changes:
        if not isinstance(item, dict):
            continue
        mode = str(item.get("mode", "managed"))
        address = str(item.get("address", ""))
        res_type = str(item.get("type", ""))
        action_reason = str(item.get("action_reason", "")).lower()
        change = item.get("change") or {}
        actions = list(change.get("actions") or [])
        before = change.get("before")
        after = change.get("after") or {}
        after_unknown = change.get("after_unknown") or {}

        is_destructive = any(str(a).lower() in _DESTRUCTIVE_ACTIONS for a in actions) or (
            action_reason in {"forget", "removed"}
        )

        # B1: Reject delete, replace (create+delete either order), and forget/removed on ALL protected classes BEFORE any early return.
        if is_destructive and any(
            address.startswith(prefix) for prefix in PROTECTED_STATEFUL_AND_IDENTITY_PREFIXES
        ):
            violations.append(
                f"protected stateful/identity resource {address} cannot be deleted/replaced/forgotten "
                f"(actions={actions}, reason={action_reason or 'none'})"
            )

        if mode != "managed":
            continue

        # B1: Reject any resource address outside the explicit per-stage allowlist.
        if stage is not None and not _is_address_allowed_for_stage(address, stage):
            violations.append(
                f"resource {address} is outside stage {stage} explicit allowlist"
            )

        # Stages (b) and (c1) allow create/no-op only; write-only ephemeral secret_version plans emit a
        # zero-diff update (before == after, nothing unknown) when secret_data_wo stays supplied.
        is_write_only_secret_noop = (
            res_type == "google_secret_manager_secret_version"
            and actions == ["update"]
            and isinstance(before, dict)
            and before == after
            and not after_unknown
        )
        if stage in {"b", "c1"} and actions not in (["create"], ["no-op"]) and not is_write_only_secret_noop:
            violations.append(
                f"stage {stage} allows create/no-op only; rejected {address} with actions={actions}"
            )

        if stage == "c1r":
            if address != "google_compute_instance.soak_airflow[0]":
                if actions != ["no-op"]:
                    violations.append(
                        f"stage c1r allows no-op only outside soak_airflow[0]; rejected {address} with actions={actions}"
                    )
                continue
            if actions != ["update"]:
                violations.append(
                    f"stage c1r requires update in-place on {address}; rejected actions={actions}"
                )
                continue
            c1r_vm_updates += 1
            if not isinstance(before, dict) or not isinstance(after, dict):
                violations.append(
                    f"stage c1r requires before and after attribute maps on {address} to verify metadata-only diff"
                )
                continue
            is_recomputed_fingerprint = (
                after.get("metadata_fingerprint") is None
                and isinstance(after_unknown, dict)
                and after_unknown.get("metadata_fingerprint") is True
            )
            allowed_changed = {"metadata"} | ({"metadata_fingerprint"} if is_recomputed_fingerprint else set())
            changed_attrs = sorted(
                k for k in (set(before) | set(after)) if k not in allowed_changed and before.get(k) != after.get(k)
            )
            if changed_attrs:
                violations.append(
                    f"stage c1r forbids non-metadata attribute changes on {address}: {changed_attrs}"
                )
            if isinstance(after_unknown, dict):
                unknown_attrs = sorted(
                    k for k, v in after_unknown.items() if k not in allowed_changed and bool(v)
                )
                if unknown_attrs:
                    violations.append(
                        f"stage c1r forbids unknown non-metadata attributes on {address}: {unknown_attrs}"
                    )
            before_meta = before.get("metadata") if isinstance(before.get("metadata"), dict) else None
            after_meta = after.get("metadata") if isinstance(after.get("metadata"), dict) else None
            if before_meta is None or after_meta is None:
                violations.append(
                    f"stage c1r requires both before.metadata and after.metadata maps on {address}"
                )
            else:
                changed_meta_keys = sorted(
                    k
                    for k in (set(before_meta) | set(after_meta))
                    if before_meta.get(k) != after_meta.get(k) and k not in _C1R_ALLOWED_METADATA_KEYS
                )
                if changed_meta_keys:
                    violations.append(
                        f"stage c1r forbids metadata changes on {address} outside allowed keys: {changed_meta_keys}"
                    )
                if isinstance(after_unknown, dict) and isinstance(after_unknown.get("metadata"), dict):
                    unknown_meta = sorted(
                        k
                        for k, v in after_unknown["metadata"].items()
                        if bool(v) and k not in _C1R_ALLOWED_METADATA_KEYS
                    )
                    if unknown_meta:
                        violations.append(
                            f"stage c1r forbids unknown disallowed metadata keys on {address}: {unknown_meta}"
                        )

        # Temporary AR writer may be created ONLY in c1; c2/d may only delete it (never keep/create/update).
        if address == "google_artifact_registry_repository_iam_member.airflow_ar_temp_writer[0]":
            if stage in {"c2", "d"} and actions != ["delete"]:
                violations.append(
                    f"stage {stage} forbids active temporary AR writer {address} (actions={actions}); "
                    "only explicit removal ['delete'] is permitted"
                )

        if "no-op" in actions or actions == ["delete"] or "forget" in actions or "removed" in actions:
            continue

        if res_type == "google_compute_instance" and address.startswith(
            "google_compute_instance.soak_airflow"
        ):
            metadata = after.get("metadata") if isinstance(after, dict) else None
            meta_map = metadata if isinstance(metadata, dict) else {}
            if isinstance(after, dict) and after.get("metadata_startup_script"):
                violations.append(
                    f"{address} sets metadata_startup_script directly (forces VM replacement in c2); "
                    "deliver startup script via metadata['startup-script']"
                )
            img = meta_map.get("dataforge-airflow-image")
            vm_mode = meta_map.get("dataforge-vm-mode")
            startup_script = meta_map.get("startup-script")
            if stage in {"c1", "c1r"}:
                if vm_mode != "build":
                    violations.append(
                        f"{address} requires metadata['dataforge-vm-mode'] == 'build' in stage {stage}, got {vm_mode!r}"
                    )
                if "dataforge-airflow-image" in meta_map and img is not None:
                    violations.append(
                        f"{address} must omit metadata['dataforge-airflow-image'] in stage {stage}"
                    )
                expected_sha = hashlib.sha256(_BUILD_SCRIPT_PATH.read_bytes()).hexdigest()
                actual_sha = (
                    hashlib.sha256(startup_script.encode("utf-8")).hexdigest()
                    if isinstance(startup_script, str)
                    else ""
                )
                if actual_sha != expected_sha:
                    violations.append(
                        f"{address} startup-script sha256 ({actual_sha or 'missing'}) does not match "
                        f"reviewed build_images.sh ({expected_sha})"
                    )
            else:
                if stage in {"c2", "d"}:
                    if vm_mode != "runtime":
                        violations.append(
                            f"{address} requires metadata['dataforge-vm-mode'] == 'runtime' in stage {stage}, "
                            f"got {vm_mode!r}"
                        )
                    build_keys = sorted(
                        k for k, v in meta_map.items() if k.startswith("dataforge-build-") and v is not None
                    )
                    if build_keys:
                        violations.append(
                            f"{address} forbids stage c1 build metadata keys in stage {stage}: {build_keys}"
                        )
                    expected_rt_sha = hashlib.sha256(_RUNTIME_SCRIPT_PATH.read_bytes()).hexdigest()
                    actual_rt_sha = (
                        hashlib.sha256(startup_script.encode("utf-8")).hexdigest()
                        if isinstance(startup_script, str)
                        else ""
                    )
                    if actual_rt_sha != expected_rt_sha:
                        violations.append(
                            f"{address} startup-script sha256 ({actual_rt_sha or 'missing'}) does not match "
                            f"reviewed startup_soak.sh ({expected_rt_sha})"
                        )
                if is_placeholder_digest(img):
                    violations.append(
                        f"{address} carries missing or placeholder dataforge-airflow-image: {img!r}"
                    )
            if stage in {"b", "c1", "c1r", "c2"} and isinstance(after, dict):
                policies = after.get("resource_policies") or []
                if policies:
                    violations.append(
                        f"{address} must not attach schedule policies in stage {stage}"
                    )

        if res_type == "google_cloud_run_v2_job" and address.startswith(
            "google_cloud_run_v2_job.weather"
        ):
            img = None
            if isinstance(after, dict):
                tpl_outer = after.get("template") or []
                if tpl_outer and isinstance(tpl_outer[0], dict):
                    tpl_inner = tpl_outer[0].get("template") or []
                    if tpl_inner and isinstance(tpl_inner[0], dict):
                        containers = tpl_inner[0].get("containers") or []
                        if containers and isinstance(containers[0], dict):
                            img = containers[0].get("image")
            if is_placeholder_digest(img):
                violations.append(f"{address} carries missing or placeholder image: {img!r}")

        if stage in {"b", "c1", "c1r", "c2"}:
            if res_type == "google_compute_resource_policy":
                violations.append(f"stage {stage} forbids schedule resource {address}")
            if res_type == "google_billing_budget":
                violations.append(f"stage {stage} forbids budget resource {address}")
            if res_type == "google_monitoring_alert_policy" and isinstance(after, dict):
                if after.get("enabled") is True:
                    violations.append(
                        f"stage {stage} requires alert policy {address} enabled=false"
                    )

    if stage == "c1r" and c1r_vm_updates != 1:
        violations.append(
            f"stage c1r requires exactly 1 update in-place of google_compute_instance.soak_airflow[0], got {c1r_vm_updates}"
        )

    return violations


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("plan_json", type=Path, help="Path to terraform show -json output")
    parser.add_argument(
        "--stage",
        choices=["b", "c1", "c1r", "c2", "d"],
        default=None,
        help="Optional staged envelope rules to enforce alongside R2/R3/B1 checks.",
    )
    args = parser.parse_args(argv)
    doc = json.loads(args.plan_json.read_text(encoding="utf-8"))
    violations = check_plan_safety(doc, stage=args.stage)
    if violations:
        for err in violations:
            print(f"PLAN_SAFETY_FAIL: {err}", file=sys.stderr)
        return 1
    print(f"PLAN_SAFETY_OK: {args.plan_json} (stage={args.stage or 'any'})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
