#!/usr/bin/env python3
"""Verify M5 Terraform plan JSON satisfies R1-R3 staging, B1 allowlists, and protection rules."""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import subprocess
import sys
from copy import deepcopy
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

_STAGE_D_TTL_LABEL_PATTERNS: tuple[re.Pattern[str], ...] = tuple(
    re.compile(pattern)
    for pattern in (
        r'^google_bigquery_dataset\.soak\["m_soak_(raw|core|marts|dq)"\]$',
        r'^google_bigquery_dataset\.ci_pr\["dbt_ci_pr_[0-9]+"\]$',
        r"^google_storage_bucket\.soak_data\[0\]$",
        r"^google_artifact_registry_repository\.soak\[0\]$",
        r'^google_secret_manager_secret\.soak\["(fernet|metadata_db_password|admin_password|source_db_password)"\]$',
        r"^google_compute_disk\.soak_data\[0\]$",
        r"^google_cloud_run_v2_job\.weather\[0\]$",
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

_C2R_ALLOWED_METADATA_KEYS: frozenset[str] = _C1R_ALLOWED_METADATA_KEYS | frozenset(
    {
        "dataforge-vm-mode",
        "dataforge-airflow-image",
        "dataforge-head-sha",
        "dataforge-weather-cloud-enabled",
        "dataforge-soak-live-schedule",
    }
)

_STAGE_ALLOWLISTS: dict[str, tuple[re.Pattern[str], ...]] = {
    "b": _STAGE_B_PATTERNS,
    "c1": _STAGE_B_PATTERNS + _STAGE_C1_EXTRA_PATTERNS,
    "c1r": _STAGE_B_PATTERNS + _STAGE_C1_EXTRA_PATTERNS,
    "c2r": _STAGE_B_PATTERNS + _STAGE_C1_EXTRA_PATTERNS + _STAGE_C2_EXTRA_PATTERNS,
    "c2": _STAGE_B_PATTERNS + _STAGE_C1_EXTRA_PATTERNS + _STAGE_C2_EXTRA_PATTERNS,
    "d": _STAGE_B_PATTERNS
    + _STAGE_C1_EXTRA_PATTERNS
    + _STAGE_C2_EXTRA_PATTERNS
    + _STAGE_D_EXTRA_PATTERNS,
}

# M8.3 closeout contract (RUN_M5 X9 / RUN_M8 C-R4). Only retained containers
# may be no-op and only the enumerated M5 runtime/IAM/observability resources
# may be deleted. Any shared, W7/C3, project-metadata or EXTERNAL resource is
# rejected, and no create/update/replace/forget/removed action is permitted.
_CLOSEOUT_T0 = "2026-12-10T00:00:00Z"
_CLOSEOUT_R = "2026-12-31T00:00:00Z"
_CLOSEOUT_INTENT_VARIABLES: tuple[str, ...] = (
    "enable_closeout",
    "t0_timestamp",
    "r_timestamp",
    "closeout_destroy_soak_data_disk",
)
_CLOSEOUT_RETAINED_DATASET_PATTERNS: tuple[re.Pattern[str], ...] = tuple(
    re.compile(p)
    for p in (
        r'^google_bigquery_dataset\.soak\["(m_soak_raw|m_soak_core|m_soak_marts|m_soak_dq)"\]$',
        r'^google_bigquery_dataset\.ci_pr\["dbt_ci_pr_[0-9]+"\]$',
    )
)
_CLOSEOUT_DATA_DISK_ADDRESS = "google_compute_disk.soak_data[0]"
# The 7 resources a genuine closeout plan always retains (as no-ops) both before and after apply.
_CLOSEOUT_RETAINED_ADDRESSES: tuple[str, ...] = (
    'google_bigquery_dataset.soak["m_soak_raw"]',
    'google_bigquery_dataset.soak["m_soak_core"]',
    'google_bigquery_dataset.soak["m_soak_marts"]',
    'google_bigquery_dataset.soak["m_soak_dq"]',
    'google_bigquery_dataset.ci_pr["dbt_ci_pr_77"]',
    "google_storage_bucket.soak_data[0]",
    _CLOSEOUT_DATA_DISK_ADDRESS,
)
_CLOSEOUT_RETIRED_PATTERNS: tuple[re.Pattern[str], ...] = tuple(
    re.compile(p)
    for p in (
        r"^google_compute_resource_policy\.soak_window\[0\]$",
        r"^google_compute_instance\.soak_airflow\[0\]$",
        r"^google_compute_firewall\.(allow_iap|deny_public_admin)\[0\]$",
        r"^google_compute_(network|subnetwork|router|router_nat)\.soak\[0\]$",
        r"^google_cloud_run_v2_job\.weather\[0\]$",
        r"^google_cloud_run_v2_job_iam_member\.airflow_run_weather\[0\]$",
        r"^google_project_iam_custom_role\.(weather_job_runner|schedule_start_stop)\[0\]$",
        r"^google_compute_instance_iam_member\.schedule_service_agent\[0\]$",
        r"^google_project_iam_member\.(airflow|weather)_(job_user|log_writer|metric_writer)\[0\]$",
        r'^google_bigquery_dataset_iam_member\.airflow_datasets\["(m_soak_raw|m_soak_core|m_soak_marts|m_soak_dq)"\]$',
        r'^google_bigquery_dataset_iam_member\.weather_datasets\["(m_soak_raw|m_soak_dq)"\]$',
        r'^google_bigquery_dataset_iam_member\.ci_pr_datasets\["dbt_ci_pr_[0-9]+"\]$',
        r"^google_storage_bucket_iam_member\.(airflow|weather)_bucket_object_(creator|viewer)\[0\]$",
        r"^google_artifact_registry_repository_iam_member\.airflow_ar_(reader|temp_writer)\[0\]$",
        r'^google_secret_manager_secret_iam_member\.airflow_accessor\["(fernet|metadata_db_password|admin_password|source_db_password)"\]$',
        r'^google_secret_manager_secret_version\.soak\["(fernet|metadata_db_password|admin_password|source_db_password)"\]$',
        r'^google_secret_manager_secret\.soak\["(fernet|metadata_db_password|admin_password|source_db_password)"\]$',
        r"^google_service_account\.(airflow|weather)\[0\]$",
        r"^google_artifact_registry_repository\.soak\[0\]$",
        r'^google_logging_metric\.soak\["(dq_failure|heartbeat|cost)"\]$',
        r"^google_monitoring_alert_policy\.(dq_p1|deadman|cost_warning)\[0\]$",
        r"^google_monitoring_dashboard\.soak_slo\[0\]$",
        r"^google_billing_budget\.soak_forecast\[0\]$",
    )
)
def _closeout_matches(address: str, patterns: tuple[re.Pattern[str], ...]) -> bool:
    return any(pattern.fullmatch(address) is not None for pattern in patterns)


def _closeout_has_pose_marker(value: Any, *, depth: int = 0) -> bool:
    if depth > 5:
        return False
    if isinstance(value, dict):
        for key, nested in value.items():
            if str(key).lower() == "team" and str(nested).strip().lower() == "pose":
                return True
            if isinstance(nested, (dict, list)) and _closeout_has_pose_marker(nested, depth=depth + 1):
                return True
    elif isinstance(value, list):
        return any(_closeout_has_pose_marker(nested, depth=depth + 1) for nested in value)
    return False


def _closeout_retained_label_errors(address: str, after: Any) -> list[str]:
    """Require retained resources to carry the dataforge team label and the R TTL label."""
    if not isinstance(after, dict):
        return [f"{address} retained resource must include an after mapping with labels"]
    labels = after.get("labels")
    if not isinstance(labels, dict):
        return [
            f"{address} retained resource must include after.labels with team=dataforge and "
            f"ttl={_CLOSEOUT_R[:10]}"
        ]
    errors: list[str] = []
    if labels.get("team") != "dataforge":
        errors.append(f"{address} retained resource labels.team must remain dataforge")
    if labels.get("ttl") != _CLOSEOUT_R[:10]:
        errors.append(f"{address} retained resource labels.ttl must remain {_CLOSEOUT_R[:10]} (R)")
    return errors


def _closeout_variable_errors(
    plan_doc: dict[str, Any],
    *,
    allow_data_disk_destroy: bool,
) -> list[str]:
    """Require all four closeout intent variables to be present with their exact values."""
    variables = plan_doc.get("variables")
    if not isinstance(variables, dict):
        return [
            "closeout plan JSON must include a root 'variables' mapping carrying "
            f"{', '.join(_CLOSEOUT_INTENT_VARIABLES)}"
        ]
    errors: list[str] = []
    missing = [name for name in _CLOSEOUT_INTENT_VARIABLES if name not in variables]
    if missing:
        errors.append(f"closeout plan variables is missing required intent variable(s): {missing}")

    def _var_value(name: str) -> Any:
        entry = variables.get(name)
        return entry.get("value") if isinstance(entry, dict) and "value" in entry else None

    if "enable_closeout" in variables and _var_value("enable_closeout") is not True:
        errors.append("closeout plan requires variables.enable_closeout=true")
    if "t0_timestamp" in variables and _var_value("t0_timestamp") != _CLOSEOUT_T0:
        errors.append(f"closeout plan requires variables.t0_timestamp={_CLOSEOUT_T0}")
    if "r_timestamp" in variables and _var_value("r_timestamp") != _CLOSEOUT_R:
        errors.append(f"closeout plan requires variables.r_timestamp={_CLOSEOUT_R} (R)")
    if "closeout_destroy_soak_data_disk" in variables:
        requested = _var_value("closeout_destroy_soak_data_disk")
        if requested is True and not allow_data_disk_destroy:
            errors.append(
                "closeout plan sets closeout_destroy_soak_data_disk=true without explicit "
                "--allow-data-disk-destroy owner approval"
            )
        if type(requested) is not bool:
            errors.append("closeout plan variables.closeout_destroy_soak_data_disk must be a boolean")
    return errors


def _closeout_retained_presence_errors(
    raw_changes: list[Any],
    *,
    allow_data_disk_destroy: bool,
) -> list[str]:
    """Assert each retained address appears exactly once as a no-op (data disk may be an approved delete)."""
    counts = dict.fromkeys(_CLOSEOUT_RETAINED_ADDRESSES, 0)
    actions_by_address: dict[str, tuple[str, ...]] = {}
    for item in raw_changes:
        if not isinstance(item, dict):
            continue
        address = str(item.get("address", ""))
        if address not in counts:
            continue
        counts[address] += 1
        change = item.get("change") if isinstance(item.get("change"), dict) else {}
        actions_by_address[address] = tuple(
            str(action).lower() for action in (change.get("actions") or [])
        )

    errors: list[str] = []
    for address in _CLOSEOUT_RETAINED_ADDRESSES:
        count = counts[address]
        if count == 0:
            errors.append(
                f"closeout plan must retain {address} as an explicit no-op; "
                "the address is missing from resource_changes"
            )
            continue
        if count > 1:
            errors.append(
                f"closeout plan lists retained resource {address} {count} times; expected exactly once"
            )
            continue
        actions = actions_by_address[address]
        if actions == ("no-op",):
            continue
        if (
            address == _CLOSEOUT_DATA_DISK_ADDRESS
            and actions == ("delete",)
            and allow_data_disk_destroy
        ):
            continue
        errors.append(
            f"closeout plan must retain {address} with actions=['no-op']; rejected actions={list(actions)}"
        )
    return errors


def _validate_closeout_plan(
    plan_doc: dict[str, Any],
    *,
    allow_data_disk_destroy: bool = False,
) -> list[str]:
    """Validate M8.3 closeout plan JSON against the retained/retired allowlists."""
    errors: list[str] = []
    raw_changes = plan_doc.get("resource_changes")
    if not isinstance(raw_changes, list) or not raw_changes:
        return ["closeout plan JSON must contain a non-empty resource_changes list"]

    errors.extend(
        _closeout_variable_errors(plan_doc, allow_data_disk_destroy=allow_data_disk_destroy)
    )

    for item in raw_changes:
        if not isinstance(item, dict):
            errors.append("closeout resource_changes entries must be mappings")
            continue
        mode = str(item.get("mode", "managed"))
        address = str(item.get("address", ""))
        res_type = str(item.get("type", ""))
        action_reason = str(item.get("action_reason", "")).lower()
        change = item.get("change") if isinstance(item.get("change"), dict) else {}
        actions = tuple(str(action).lower() for action in (change.get("actions") or []))
        before = change.get("before")
        after = change.get("after")

        if mode != "managed":
            errors.append(f"non-managed closeout resource_changes entry is not permitted: {address or mode}")
            continue

        if action_reason in {"forget", "removed"}:
            errors.append(
                f"closeout forbids state removal/forget for {address} (reason={action_reason})"
            )
        if not actions:
            errors.append(f"closeout resource change {address} has no action vector")
            continue

        # Never allow EXTERNAL team=pose or clearly external resource entries.
        after_dict = after if isinstance(after, dict) else {}
        before_dict = before if isinstance(before, dict) else {}
        identity_tokens = " ".join(
            str(part)
            for part in (
                address,
                res_type,
                after_dict.get("name", ""),
                before_dict.get("name", ""),
                after_dict.get("display_name", ""),
            )
        ).lower()
        if (
            _closeout_has_pose_marker(before)
            or _closeout_has_pose_marker(after)
            or re.search(r"(^|[_./-])pose([_./-]|$)", identity_tokens) is not None
            or re.search(r"(^|[_./-])external([_./-]|$)", identity_tokens) is not None
        ):
            errors.append(
                f"EXTERNAL/team=pose resource {address or res_type} must never appear in a closeout plan "
                f"(actions={list(actions)})"
            )
            continue

        # Shared notification channels are never editable/deletable here.
        if res_type.startswith("google_monitoring_notification_channel") or address.startswith(
            "google_monitoring_notification_channel."
        ):
            errors.append(
                f"shared notification channel {address} must be preserved; closeout cannot modify/delete it "
                f"(actions={list(actions)})"
            )
            continue

        # Project SSH metadata and project metadata resources stay untouched.
        lowered_type = res_type.lower()
        lowered_address = address.lower()
        if (
            "project_metadata" in lowered_type
            or "project_metadata" in lowered_address
            or "project_ssh_key" in lowered_type
            or "project_ssh_key" in lowered_address
        ):
            errors.append(
                f"project metadata/SSH metadata resource {address} must be preserved; closeout cannot touch it "
                f"(actions={list(actions)})"
            )
            continue

        # Retained Terraform state backend bucket is never part of this root's changes.
        if "soak_state" in lowered_address or "soak_state" in lowered_type:
            if actions != ("no-op",):
                errors.append(
                    f"retained Terraform state backend {address} cannot be deleted/replaced/forgotten; "
                    f"only no-op is allowed (actions={list(actions)})"
                )
            continue

        # Retained BigQuery datasets (accepted soak datasets + enumerated CI scratch datasets).
        if res_type == "google_bigquery_dataset":
            if _closeout_matches(address, _CLOSEOUT_RETAINED_DATASET_PATTERNS):
                if actions != ("no-op",):
                    errors.append(
                        f"retained BigQuery dataset {address} must remain no-op; rejected actions={list(actions)}"
                    )
                else:
                    errors.extend(_closeout_retained_label_errors(address, after))
            else:
                errors.append(
                    f"BigQuery dataset {address} is not approved for closeout retirement; "
                    f"accepted soak and retained datasets are protected (actions={list(actions)})"
                )
            continue

        # Retained transport bucket; any other bucket (state/EXTERNAL) is rejected.
        if res_type == "google_storage_bucket":
            if address == "google_storage_bucket.soak_data[0]":
                if actions != ("no-op",):
                    errors.append(
                        f"retained transport bucket {address} must remain no-op; rejected actions={list(actions)}"
                    )
                else:
                    errors.extend(_closeout_retained_label_errors(address, after))
            else:
                errors.append(
                    f"storage bucket {address} is outside the M5 closeout allowlist; state/EXTERNAL/shared "
                    f"buckets must be preserved (actions={list(actions)})"
                )
            continue

        # Shared APIs: already absent from this root state in M5, and any present
        # google_project_service entry must remain an untouched no-op.
        if res_type == "google_project_service" or address.startswith("google_project_service."):
            if actions != ("no-op",):
                errors.append(
                    f"shared API resource {address} must be preserved (only no-op permitted); "
                    f"rejected actions={list(actions)}"
                )
            continue

        # 40 GiB data disk: retained by default behind static prevent_destroy
        # lifecycle; deletion is allowed only with an explicit owner-approved flag.
        if res_type == "google_compute_disk" and address == "google_compute_disk.soak_data[0]":
            if actions == ("no-op",):
                errors.extend(_closeout_retained_label_errors(address, after))
            elif actions == ("delete",):
                if not allow_data_disk_destroy:
                    errors.append(
                        "retained data disk google_compute_disk.soak_data[0] cannot be deleted without "
                        "explicit owner approval (--allow-data-disk-destroy) and a reviewed lifecycle change"
                    )
            else:
                errors.append(
                    f"retained data disk google_compute_disk.soak_data[0] only permits no-op or owner-approved "
                    f"delete; rejected actions={list(actions)}"
                )
            continue

        # W7/C3/shared alert policies other than the three enumerated M5 policies.
        if res_type == "google_monitoring_alert_policy" and not _closeout_matches(
            address, _CLOSEOUT_RETIRED_PATTERNS
        ):
            errors.append(
                f"shared/W7/C3 alert policy {address} must be preserved; closeout only retires the 3 M5 policies "
                f"(actions={list(actions)})"
            )
            continue

        if _closeout_matches(address, _CLOSEOUT_RETIRED_PATTERNS):
            if actions != ("delete",):
                errors.append(
                    f"closeout resource {address} must be explicitly deleted (or absent after apply), not retained "
                    f"or modified; rejected actions={list(actions)}"
                )
            continue

        errors.append(
            f"resource {address or res_type} is outside the M5 closeout allowlist; retained, shared, "
            f"W7/C3, project-metadata and EXTERNAL resources cannot be modified (actions={list(actions)})"
        )
    errors.extend(
        _closeout_retained_presence_errors(
            raw_changes, allow_data_disk_destroy=allow_data_disk_destroy
        )
    )
    return errors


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


def _matches_any(address: str, patterns: tuple[re.Pattern[str], ...]) -> bool:
    return any(pattern.fullmatch(address) is not None for pattern in patterns)


def _stage_d_ttl_label_resource(address: str) -> bool:
    return _matches_any(address, _STAGE_D_TTL_LABEL_PATTERNS)


def _m5_common_labels(ttl_date: str, *, purpose: str = "soak") -> dict[str, str]:
    return {
        "managed_by": "terraform",
        "phase": "m5",
        "project": "dataforge",
        "purpose": purpose,
        "synthetic": "true",
        "team": "dataforge",
        "ttl": ttl_date,
    }


def _planned_script_sha(script_path: Path, ref: str | None) -> str:
    if not ref:
        raise ValueError("a git ref is required to hash a reviewed startup script")
    relative = script_path.relative_to(REPO_ROOT).as_posix()
    result = subprocess.run(
        ["git", "show", f"{ref}:{relative}"],
        cwd=REPO_ROOT,
        check=False,
        capture_output=True,
    )
    if result.returncode:
        raise ValueError(f"unable to read {relative} from git ref {ref!r}")
    return hashlib.sha256(result.stdout).hexdigest()


def _nested_list(value: Any, *keys: str) -> Any:
    current = value
    for key in keys:
        if not isinstance(current, list) or not current or not isinstance(current[0], dict):
            return None
        current = current[0].get(key)
    return current


def _configuration_resource(plan_doc: dict[str, Any], address: str) -> dict[str, Any] | None:
    """Find a resource's configuration node, including resources nested in child modules."""
    config = plan_doc.get("configuration")
    root_module = config.get("root_module") if isinstance(config, dict) else None
    target = address.removesuffix("[0]")

    def visit(module: Any) -> dict[str, Any] | None:
        if not isinstance(module, dict):
            return None
        resources = module.get("resources") or []
        if isinstance(resources, list):
            for resource in resources:
                if isinstance(resource, dict) and resource.get("address") == target:
                    return resource
        children = module.get("module_calls") or {}
        if isinstance(children, dict):
            for child in children.values():
                found = visit(child.get("module") if isinstance(child, dict) else None)
                if found is not None:
                    return found
        return None

    return visit(root_module)


def _validate_google_label_maps(
    address: str,
    *,
    before: dict[str, Any] | None,
    after: dict[str, Any],
    expected_labels: dict[str, str],
    check_stage_d_diff: bool,
    allow_unchanged_ttl: bool = False,
) -> list[str]:
    """Validate labels, effective_labels, and terraform_labels match M5 expectations and only ttl changes."""
    errs: list[str] = []
    if after.get("labels") != expected_labels:
        errs.append(f"{address} labels must exactly match the M5 contract and configured R date")
    for map_attr in ("effective_labels", "terraform_labels"):
        present = map_attr in after or (isinstance(before, dict) and map_attr in before)
        if not present:
            continue
        raw_after_map = after.get(map_attr)
        if not isinstance(raw_after_map, dict):
            errs.append(f"{address} {map_attr} must be a label mapping matching the M5 contract")
            continue
        provisioned = raw_after_map.get("goog-terraform-provisioned")
        if provisioned not in (None, "true"):
            errs.append(f"{address} {map_attr} has unexpected goog-terraform-provisioned value: {provisioned!r}")
        stripped = {k: v for k, v in raw_after_map.items() if k != "goog-terraform-provisioned"}
        if stripped != expected_labels:
            errs.append(f"{address} {map_attr} must exactly match the M5 contract and configured R date")

    if not check_stage_d_diff:
        return errs

    before_labels = before.get("labels") if isinstance(before, dict) else None
    after_labels = after.get("labels")
    if not isinstance(before_labels, dict) or not isinstance(after_labels, dict):
        errs.append(f"{address} stage d label update requires before/after labels")
        return errs

    changed_label_keys = {
        key
        for key in set(before_labels) | set(after_labels)
        if before_labels.get(key) != after_labels.get(key)
    }
    if allow_unchanged_ttl:
        if not changed_label_keys <= {"ttl"}:
            errs.append(f"{address} stage d may change only the ttl label")
    elif changed_label_keys != {"ttl"}:
        errs.append(f"{address} stage d may change only the ttl label")

    for map_attr in ("effective_labels", "terraform_labels"):
        has_before = isinstance(before, dict) and isinstance(before.get(map_attr), dict)
        has_after = isinstance(after.get(map_attr), dict)
        if not (has_before or has_after):
            continue
        before_map = before.get(map_attr) if has_before and isinstance(before, dict) else None
        after_map = after.get(map_attr) if has_after else None
        if not isinstance(before_map, dict) or not isinstance(after_map, dict):
            errs.append(f"{address} stage d {map_attr} update requires before/after label maps")
            continue
        diff_keys = {
            key
            for key in set(before_map) | set(after_map)
            if before_map.get(key) != after_map.get(key)
        }
        if diff_keys != changed_label_keys:
            errs.append(f"{address} stage d {map_attr} may change only the ttl label")
    return errs


def _weather_template_only_changed_r_timestamp(
    before_template: Any,
    after_template: Any,
    expected_r_timestamp: str,
) -> bool:
    """Return True iff Cloud Run job template diff is confined to DATAFORGE_SOAK_R_TIMESTAMP."""
    norm_before = deepcopy(before_template)
    norm_after = deepcopy(after_template)
    for tpl in (norm_before, norm_after):
        containers = _nested_list(_nested_list(tpl, "template"), "containers")
        if not isinstance(containers, list) or not containers or not isinstance(containers[0], dict):
            return False
        env_list = containers[0].get("env")
        if not isinstance(env_list, list):
            return False
        matched = False
        for entry in env_list:
            if isinstance(entry, dict) and entry.get("name") == "DATAFORGE_SOAK_R_TIMESTAMP":
                if entry.get("value_source"):
                    return False
                entry["value"] = expected_r_timestamp
                matched = True
        if not matched:
            return False
    return bool(norm_before == norm_after)


def _vm_boot_disk_only_changed_ttl(
    before_boot: Any,
    after_boot: Any,
    expected_labels: dict[str, str],
) -> bool:
    """Return True iff boot_disk changes only initialize_params[0].labels['ttl'] to expected_labels."""
    if not isinstance(before_boot, list) or not isinstance(after_boot, list) or len(before_boot) != 1 or len(after_boot) != 1:
        return False
    norm_before = deepcopy(before_boot)
    norm_after = deepcopy(after_boot)
    if not isinstance(norm_before[0], dict) or not isinstance(norm_after[0], dict):
        return False
    b_init_list = norm_before[0].get("initialize_params")
    a_init_list = norm_after[0].get("initialize_params")
    if (
        not isinstance(b_init_list, list)
        or not isinstance(a_init_list, list)
        or len(b_init_list) != 1
        or len(a_init_list) != 1
        or not isinstance(b_init_list[0], dict)
        or not isinstance(a_init_list[0], dict)
    ):
        return False
    b_labels = b_init_list[0].get("labels")
    a_labels = a_init_list[0].get("labels")
    if not isinstance(b_labels, dict) or not isinstance(a_labels, dict) or a_labels != expected_labels:
        return False
    diff_keys = {k for k in set(b_labels) | set(a_labels) if b_labels.get(k) != a_labels.get(k)}
    if not diff_keys <= {"ttl"}:
        return False
    b_labels["ttl"] = expected_labels["ttl"]
    return bool(norm_before == norm_after)


def _canonical_whitespace(value: str) -> str:
    return re.sub(r"\s+", " ", value.strip())


def _parse_utc_timestamp(value: Any) -> Any:
    """Parse an aware ISO-8601 timestamp normalized to UTC, or return None."""
    from datetime import datetime, timezone

    if not isinstance(value, str) or not value.strip():
        return None
    try:
        parsed = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        return None
    return parsed.astimezone(timezone.utc)


def _aware_r_timestamp(value: Any) -> bool:
    return _parse_utc_timestamp(value) is not None


def _expected_action(address: str, stage: str) -> set[tuple[str, ...]] | None:
    """Return the permitted action vector(s) for this stage and exact resource address."""
    if not _is_address_allowed_for_stage(address, stage):
        return None
    if stage == "b":
        return {("create",), ("no-op",)}
    if stage == "c1r":
        return {("update",)} if address == "google_compute_instance.soak_airflow[0]" else {("no-op",)}
    if stage == "c2r":
        if address == "google_compute_instance.soak_airflow[0]":
            return {("update",)}
        if address == "google_artifact_registry_repository_iam_member.airflow_ar_temp_writer[0]":
            return {("create",), ("no-op",)}
        if address.startswith("google_monitoring_alert_policy."):
            return {("create",), ("no-op",)}
        return {("no-op",)}
    if address == "google_compute_instance.soak_airflow[0]":
        return {("update",)} if stage in {"c2", "d"} else {("create",)}
    if stage == "d" and _stage_d_ttl_label_resource(address):
        return {("no-op",), ("update",)}
    if address == "google_artifact_registry_repository_iam_member.airflow_ar_temp_writer[0]":
        return {("delete",)} if stage == "c2" else ({("create",), ("no-op",)} if stage == "c1" else None)
    if _matches_any(address, _STAGE_B_PATTERNS):
        return {("no-op",)} if stage in {"c1", "c2", "d"} else {("create",), ("no-op",)}
    if _matches_any(address, _STAGE_C1_EXTRA_PATTERNS):
        return {("create",), ("no-op",)} if stage == "c1" else {("no-op",)}
    if _matches_any(address, _STAGE_C2_EXTRA_PATTERNS):
        if stage == "c2":
            if address.startswith("google_monitoring_alert_policy."):
                return {("create",), ("no-op",)}
            if address == "google_cloud_run_v2_job.weather[0]":
                return {("create",), ("update",), ("no-op",)}
            return {("create",), ("no-op",)}
        if stage == "d":
            if address.startswith("google_monitoring_alert_policy."):
                return {("update",), ("no-op",)}
            if address == "google_cloud_run_v2_job.weather[0]":
                return {("update",), ("no-op",)}
            return {("no-op",)}
    if _matches_any(address, _STAGE_D_EXTRA_PATTERNS):
        return {("create",), ("no-op",)} if stage == "d" else None
    return None


def _validate_alert_policy_conditions(address: str, after: dict[str, Any]) -> list[str]:
    """Validate alert policy conditions restrict monitored resource to global."""
    errs: list[str] = []
    conditions = after.get("conditions")
    if not isinstance(conditions, list) or not conditions:
        return [f"{address} requires non-empty alert conditions with global resource filters"]
    for cond_idx, condition in enumerate(conditions):
        if not isinstance(condition, dict):
            errs.append(f"{address} conditions[{cond_idx}] must be a mapping")
            continue
        checked_subcondition = False
        for block_key in ("condition_threshold", "condition_absent"):
            subblocks = condition.get(block_key)
            if isinstance(subblocks, list) and subblocks:
                for sub_idx, subblock in enumerate(subblocks):
                    checked_subcondition = True
                    filt = subblock.get("filter") if isinstance(subblock, dict) else None
                    if not isinstance(filt, str) or not re.search(
                        r'\bresource\.type\s*=\s*"global"', filt
                    ):
                        errs.append(
                            f"{address} conditions[{cond_idx}].{block_key}[{sub_idx}] "
                            'must restrict resource.type="global" in filter'
                        )
        prom_blocks = condition.get("condition_prometheus_query_language")
        if isinstance(prom_blocks, list) and prom_blocks:
            for sub_idx, prom in enumerate(prom_blocks):
                checked_subcondition = True
                query = prom.get("query") if isinstance(prom, dict) else None
                if not isinstance(query, str) or not re.search(
                    r'\{[^}]*\bmonitored_resource\s*=\s*"global"[^}]*\}', query
                ):
                    errs.append(
                        f"{address} conditions[{cond_idx}].condition_prometheus_query_language[{sub_idx}] "
                        'must select monitored_resource="global" in PromQL query'
                    )
        if not checked_subcondition:
            errs.append(
                f"{address} conditions[{cond_idx}] must define a threshold, absent, or PromQL condition"
            )
    return errs


def _check_plan_contract(
    plan_doc: dict[str, Any],
    *,
    stage: str,
    airflow_digest: str | None,
    weather_digest: str | None,
    notification_channel: str | None,
    ci_pr_member: str | None,
    compute_service_agent_member: str | None,
    head_sha: str | None,
    ref: str | None,
) -> list[str]:
    errors: list[str] = []
    changes = [item for item in plan_doc.get("resource_changes", []) if isinstance(item, dict)]
    after_by_address: dict[str, dict[str, Any]] = {}
    for item in changes:
        address = str(item.get("address", ""))
        change = item.get("change")
        raw_after = change.get("after") if isinstance(change, dict) else None
        after_by_address[address] = raw_after if isinstance(raw_after, dict) else {}

    required_addresses = {
        "google_compute_instance.soak_airflow[0]",
        "google_compute_disk.soak_data[0]",
        "google_storage_bucket.soak_data[0]",
        "google_cloud_run_v2_job.weather[0]",
        "google_project_iam_custom_role.weather_job_runner[0]",
        "google_cloud_run_v2_job_iam_member.airflow_run_weather[0]",
        'google_logging_metric.soak["dq_failure"]',
        'google_logging_metric.soak["heartbeat"]',
        'google_logging_metric.soak["cost"]',
    }
    present_addresses = {str(item.get("address", "")) for item in changes}
    if stage in {"c2", "c2r", "d"} and required_addresses - present_addresses:
        errors.append(
            f"{stage} plan omits required M5 resources: {sorted(required_addresses - present_addresses)}"
        )
    if stage == "c2r" and "google_artifact_registry_repository_iam_member.airflow_ar_temp_writer[0]" not in present_addresses:
        errors.append(
            "c2r plan omits required google_artifact_registry_repository_iam_member.airflow_ar_temp_writer[0]"
        )

    for item in changes:
        address = str(item.get("address", ""))
        change = item.get("change") or {}
        actions = tuple(str(action).lower() for action in (change.get("actions") or []))
        expected = _expected_action(address, stage)
        write_only_noop = (
            item.get("type") == "google_secret_manager_secret_version"
            and actions == ("update",)
            and isinstance(change.get("before"), dict)
            and change.get("before") == change.get("after")
            and not (change.get("after_unknown") or {})
        )
        if expected is None:
            errors.append(f"stage {stage} has no permitted action map entry for {address}")
        elif actions not in expected and not write_only_noop:
            errors.append(f"stage {stage} action map rejects {address} actions={list(actions)} expected={sorted(expected)}")

    if stage == "c2r":
        for item in changes:
            address = str(item.get("address", ""))
            change = item.get("change") or {}
            actions = tuple(str(action).lower() for action in (change.get("actions") or []))
            after = change.get("after") if isinstance(change.get("after"), dict) else {}
            before = change.get("before") if isinstance(change.get("before"), dict) else {}
            if address == "google_cloud_run_v2_job.weather[0]" and before and after:
                b_img = _nested_list(
                    _nested_list(_nested_list(before.get("template"), "template"), "containers"),
                    "image",
                )
                a_img = _nested_list(
                    _nested_list(_nested_list(after.get("template"), "template"), "containers"),
                    "image",
                )
                if b_img is not None and a_img != b_img:
                    errors.append(f"{address} weather image cannot change in stage c2r")
            if address.startswith("google_monitoring_alert_policy.") and actions != ("no-op",):
                if after.get("enabled") is not False:
                    errors.append(f"{address} must set enabled=false in stage c2r")
                if notification_channel:
                    channels = after.get("notification_channels") or []
                    if channels != [notification_channel]:
                        errors.append(f"notification channel is not allowlisted for {address}")
                errors.extend(_validate_alert_policy_conditions(address, after))
        return errors

    if stage not in {"c2", "d"}:
        return errors

    vm_addr = "google_compute_instance.soak_airflow[0]"
    vm = after_by_address.get(vm_addr)
    if vm is None:
        errors.append(f"c2/d requires {vm_addr} in the plan")
    else:
        raw_metadata = vm.get("metadata")
        metadata: dict[str, Any] = raw_metadata if isinstance(raw_metadata, dict) else {}
        if vm.get("machine_type") != "e2-standard-2":
            errors.append(f"{vm_addr} machine_type must remain e2-standard-2")
        token = str(metadata.get("dataforge-soak-token") or "")
        if not token or vm.get("tags") != [f"dataforge-m5-{token}"]:
            errors.append(f"{vm_addr} tags must contain only the run-scoped M5 network tag")
        allowed_vm_metadata = {
            "block-project-ssh-keys",
            "dataforge-airflow-image",
            "dataforge-head-sha",
            "dataforge-soak-live-schedule",
            "dataforge-soak-start-date",
            "dataforge-soak-token",
            "dataforge-vm-mode",
            "dataforge-weather-cloud-enabled",
            "enable-oslogin",
            "serial-port-logging-enable",
            "soak-e-timestamp",
            "soak-r-timestamp",
            "startup-script",
        }
        unexpected_metadata = sorted(set(metadata) - allowed_vm_metadata)
        if unexpected_metadata:
            errors.append(f"{vm_addr} metadata contains unexpected keys: {unexpected_metadata}")
        if vm.get("can_ip_forward") is not False:
            errors.append(f"{vm_addr} can_ip_forward must remain false")
        shielded = vm.get("shielded_instance_config") or []
        if any(
            _nested_list(shielded, field) is not True
            for field in ("enable_secure_boot", "enable_vtpm", "enable_integrity_monitoring")
        ):
            errors.append(f"{vm_addr} requires Secure Boot, vTPM and integrity monitoring")
        if metadata.get("block-project-ssh-keys") != "TRUE":
            errors.append(f"{vm_addr} requires block-project-ssh-keys=TRUE")
        if metadata.get("enable-oslogin") != "TRUE":
            errors.append(f"{vm_addr} requires enable-oslogin=TRUE")
        if "ssh-keys" in metadata or "serial-port-enable" in metadata:
            errors.append(f"{vm_addr} must not set ssh-keys or enable the serial console in metadata")
        if vm.get("desired_status") not in (None, "TERMINATED"):
            errors.append(f"{vm_addr} desired_status must not start the VM")
        networks = vm.get("network_interface") or []
        if any(isinstance(nic, dict) and nic.get("access_config") for nic in networks):
            errors.append(f"{vm_addr} must remain private with no access_config")
        expected_sa = (after_by_address.get("google_service_account.airflow[0]") or {}).get("email")
        vm_sa = _nested_list(vm.get("service_account"), "email")
        if not expected_sa or vm_sa != expected_sa:
            errors.append(f"{vm_addr} must use the planned M5 Airflow service account")
        scheduling = vm.get("scheduling") or []
        if _nested_list(scheduling, "instance_termination_action") != "STOP":
            errors.append(f"{vm_addr} termination action must be STOP")
        run_duration = _nested_list(scheduling, "max_run_duration")
        seconds = _nested_list(run_duration, "seconds") if isinstance(run_duration, list) else None
        if seconds != 14400:
            errors.append(f"{vm_addr} requires the 14400-second STOP bound")
        if stage == "c2" and (vm.get("resource_policies") or []):
            errors.append(f"{vm_addr} must not attach a schedule in c2")
        if stage == "c2" and metadata.get("dataforge-weather-cloud-enabled") != "false":
            errors.append(f"{vm_addr} must keep the weather execution gate false in c2")
        if stage == "c2" and metadata.get("dataforge-soak-live-schedule") != "disabled":
            errors.append(f"{vm_addr} must keep DATAFORGE_SOAK_LIVE_SCHEDULE disabled in c2")
        if stage == "c2" and metadata.get("dataforge-vm-mode") != "runtime":
            errors.append(f"{vm_addr} must be runtime mode in c2")
        if stage == "d" and (
            metadata.get("dataforge-weather-cloud-enabled") != "true"
            or metadata.get("dataforge-soak-live-schedule") != "enabled"
        ):
            errors.append(f"{vm_addr} stage d must activate weather and scheduled live execution")
        if metadata.get("dataforge-vm-mode") == "runtime":
            data_disk = after_by_address.get("google_compute_disk.soak_data[0]") or {}
            disk_link = data_disk.get("self_link")
            attached_disks = vm.get("attached_disk") or []
            if (
                not isinstance(disk_link, str)
                or not any(
                    isinstance(disk, dict)
                    and disk.get("device_name") == "dataforge-soak-data"
                    and disk.get("source") == disk_link
                    for disk in attached_disks
                )
            ):
                errors.append(f"{vm_addr} must attach the planned persistent M5 data disk")
        r_timestamp = metadata.get("soak-r-timestamp")
        if not _aware_r_timestamp(r_timestamp):
            errors.append(f"{vm_addr} requires an absolute configured soak-r-timestamp")
        else:
            expected_vm_labels = _m5_common_labels(str(r_timestamp)[:10])
            vm_change = next(
                (i.get("change") or {} for i in changes if str(i.get("address", "")) == vm_addr),
                {},
            )
            vm_before = vm_change.get("before") if isinstance(vm_change.get("before"), dict) else None
            vm_actions = tuple(str(a).lower() for a in (vm_change.get("actions") or ()))
            errors.extend(
                _validate_google_label_maps(
                    vm_addr,
                    before=vm_before,
                    after=vm,
                    expected_labels=expected_vm_labels,
                    check_stage_d_diff=stage == "d" and vm_actions == ("update",) and vm_before is not None,
                    allow_unchanged_ttl=True,
                )
            )
            boot_disk = vm.get("boot_disk")
            if isinstance(boot_disk, list) and boot_disk:
                init_params_list = boot_disk[0].get("initialize_params") if isinstance(boot_disk[0], dict) else None
                init_labels = (
                    init_params_list[0].get("labels")
                    if isinstance(init_params_list, list) and init_params_list and isinstance(init_params_list[0], dict)
                    else None
                )
                if init_labels is not None and init_labels != expected_vm_labels:
                    errors.append(f"{vm_addr} boot_disk.initialize_params.labels must match the M5 contract and R date")
            if stage == "d" and vm_actions == ("update",) and vm_before is not None:
                allowed_vm_d_attrs = {
                    "metadata",
                    "metadata_fingerprint",
                    "resource_policies",
                    "labels",
                    "effective_labels",
                    "terraform_labels",
                    "label_fingerprint",
                    "boot_disk",
                }
                changed_vm_attrs = sorted(
                    key
                    for key in (set(vm_before) | set(vm))
                    if key not in allowed_vm_d_attrs and vm_before.get(key) != vm.get(key)
                )
                if changed_vm_attrs:
                    errors.append(
                        f"{vm_addr} stage d refreeze changes disallowed non-refreeze attributes: {changed_vm_attrs}"
                    )
                if vm_before.get("boot_disk") != vm.get("boot_disk"):
                    if not _vm_boot_disk_only_changed_ttl(
                        vm_before.get("boot_disk"), vm.get("boot_disk"), expected_vm_labels
                    ):
                        errors.append(
                            f"{vm_addr} stage d boot_disk update may change only initialize_params.labels.ttl"
                        )
        if airflow_digest and metadata.get("dataforge-airflow-image") != airflow_digest:
            errors.append(f"{vm_addr} Airflow image does not match --airflow-digest")
        if not airflow_digest:
            errors.append("c2/d requires --airflow-digest")
        if not head_sha:
            errors.append("c2/d requires --head-sha from the reviewed build receipt")
        elif re.fullmatch(r"[0-9a-f]{40}", head_sha) is None:
            errors.append("--head-sha must be a lowercase 40-character git SHA")
        elif metadata.get("dataforge-head-sha") != head_sha:
            errors.append(f"{vm_addr} head SHA does not match --head-sha")
        if metadata.get("dataforge-vm-mode") == "runtime":
            build_keys = [k for k, value in metadata.items() if k.startswith("dataforge-build-") and value is not None]
            if build_keys:
                errors.append(f"{vm_addr} retains build metadata keys: {sorted(build_keys)}")

        try:
            expected_sha = _planned_script_sha(_RUNTIME_SCRIPT_PATH, ref)
        except ValueError as exc:
            errors.append(str(exc))
        else:
            actual_script = metadata.get("startup-script")
            actual_sha = hashlib.sha256(actual_script.encode("utf-8")).hexdigest() if isinstance(actual_script, str) else ""
            if actual_sha != expected_sha:
                errors.append(f"{vm_addr} startup-script does not match git ref {ref}")

    for address, item in ((str(i.get("address", "")), i) for i in changes):
        change = item.get("change") or {}
        after: dict[str, Any] = {}
        after_value = change.get("after")
        if isinstance(after_value, dict):
            after.update(after_value)
        if _stage_d_ttl_label_resource(address):
            vm_metadata = (after_by_address.get(vm_addr) or {}).get("metadata") or {}
            r_timestamp = vm_metadata.get("soak-r-timestamp")
            ttl_date = str(r_timestamp)[:10] if _aware_r_timestamp(r_timestamp) else ""
            purpose = "ci-pr-scratch" if address.startswith("google_bigquery_dataset.ci_pr[") else "soak"
            is_d_update = stage == "d" and tuple(change.get("actions") or ()) == ("update",)
            before_value = change.get("before")
            before_attrs: dict[str, Any] = before_value if isinstance(before_value, dict) else {}
            errors.extend(
                _validate_google_label_maps(
                    address,
                    before=before_value if isinstance(before_value, dict) else None,
                    after=after,
                    expected_labels=_m5_common_labels(ttl_date, purpose=purpose),
                    check_stage_d_diff=is_d_update,
                    allow_unchanged_ttl=(address == "google_cloud_run_v2_job.weather[0]"),
                )
            )
            if is_d_update:
                allowed_label_attrs = {"labels", "effective_labels", "terraform_labels", "label_fingerprint"}
                if address == "google_cloud_run_v2_job.weather[0]":
                    allowed_label_attrs |= {"template"}
                    if before_attrs.get("template") != after.get("template") and (
                        not isinstance(r_timestamp, str)
                        or not _weather_template_only_changed_r_timestamp(
                            before_attrs.get("template"),
                            after.get("template"),
                            r_timestamp,
                        )
                    ):
                        errors.append(
                            f"{address} stage d template update may change only DATAFORGE_SOAK_R_TIMESTAMP"
                        )
                changed_attrs = sorted(
                    key
                    for key in set(before_attrs) | set(after)
                    if key not in allowed_label_attrs and before_attrs.get(key) != after.get(key)
                )
                if changed_attrs:
                    errors.append(f"{address} stage d label update changes non-label attributes: {changed_attrs}")
        if address == "google_compute_disk.soak_data[0]" and after.get("size") != 40:
            errors.append(f"{address} size must remain 40 GiB")
        if address == "google_storage_bucket.soak_data[0]" and after.get("force_destroy") is not False:
            errors.append(f"{address} force_destroy must remain false")
        if address == "google_cloud_run_v2_job.weather[0]":
            outer = after.get("template") or []
            job_template = outer[0] if outer and isinstance(outer[0], dict) else {}
            inner = _nested_list(outer, "template")
            task_template = inner[0] if isinstance(inner, list) and inner and isinstance(inner[0], dict) else {}
            containers = task_template.get("containers") or []
            container = containers[0] if containers and isinstance(containers[0], dict) else {}
            limits = _nested_list(containers, "resources", "limits")
            required_shape = (
                job_template.get("task_count") == 1
                and job_template.get("parallelism") == 1
                and task_template.get("max_retries") == 1
                and task_template.get("timeout") == "600s"
                and isinstance(limits, dict)
                and limits.get("cpu") == "1"
                and limits.get("memory") == "1Gi"
            )
            if not required_shape:
                errors.append(f"{address} violates the bounded one-task 1-vCPU/1-GiB/600s shape")
            airflow_sa = (after_by_address.get("google_service_account.airflow[0]") or {}).get("email")
            weather_sa = (after_by_address.get("google_service_account.weather[0]") or {}).get("email")
            if not weather_sa or task_template.get("service_account") != weather_sa or weather_sa == airflow_sa:
                errors.append(f"{address} must use its distinct planned M5 weather service account")
            if weather_digest and container.get("image") != weather_digest:
                errors.append(f"{address} image does not match --weather-digest")
            if not weather_digest:
                errors.append("c2/d requires --weather-digest")
            vm = after_by_address.get("google_compute_instance.soak_airflow[0]") or {}
            vm_metadata = vm.get("metadata") or {}
            token = str(vm_metadata.get("dataforge-soak-token") or "")
            bucket_name = (after_by_address.get("google_storage_bucket.soak_data[0]") or {}).get("name")
            job_env = {
                str(entry.get("name")): entry.get("value")
                for entry in (container.get("env") or [])
                if isinstance(entry, dict) and isinstance(entry.get("name"), str)
            }
            expected_env = {
                "DATAFORGE_SOAK_BUCKET": bucket_name,
                "DATAFORGE_SOAK_RAW_DATASET": "m_soak_raw",
                "DATAFORGE_SOAK_DQ_DATASET": "m_soak_dq",
                "DATAFORGE_SOAK_R_TIMESTAMP": vm_metadata.get("soak-r-timestamp"),
            }
            if len(job_env) != len(container.get("env") or []) or job_env != expected_env:
                errors.append(f"{address} env must use only the planned M5 bucket, datasets and R timestamp")
            if any(
                isinstance(entry, dict) and entry.get("value_source")
                for entry in (container.get("env") or [])
            ):
                errors.append(f"{address} env must use literal plan values, without secret/dynamic value sources")
            if not bucket_name or not token or bucket_name != f"{after.get('project')}-dataforge-m5-{token}":
                errors.append(f"{address} must target the run-scoped M5 bucket")
            if not _aware_r_timestamp(job_env.get("DATAFORGE_SOAK_R_TIMESTAMP")):
                errors.append(f"{address} requires the absolute configured R timestamp")
            for token_key in ("run_execution_token", "start_execution_token"):
                # Terraform state populates unset Cloud Run v2 token attributes as "" on in-place c2/d updates;
                # treat only None or "" (with known value) as unset so whitespace or non-empty tokens still fail.
                if after.get(token_key) not in (None, "") or (change.get("after_unknown") or {}).get(token_key):
                    errors.append(f"{address} must not set {token_key}")

        if address.startswith('google_logging_metric.soak['):
            metric_key_match = re.search(r'\["([a-z_]+)"\]$', address)
            metric_key = metric_key_match.group(1) if metric_key_match else ""
            vm = after_by_address.get("google_compute_instance.soak_airflow[0]") or {}
            vm_metadata = vm.get("metadata") or {}
            token = str(vm_metadata.get("dataforge-soak-token") or "")
            project = str(after.get("project") or "")
            event_filter = {
                "dq_failure": '(jsonPayload.event_type="DQ_GATE_FAILED" OR jsonPayload.event_type="SOAK_DEADLINE_MISSED")',
                "heartbeat": 'jsonPayload.event_type="SOAK_HEARTBEAT"',
                "cost": 'jsonPayload.event_type="SOAK_COST_EVENT"',
            }.get(metric_key)
            expected_filter = (
                f'logName="projects/{project}/logs/dataforge-m5-{token}"\n'
                f"AND {event_filter}\nAND jsonPayload.phase=\"m5\""
                if event_filter and project and token
                else ""
            )
            if (
                not expected_filter
                or after.get("name") != f"m5_{token}_{metric_key}"
                or _canonical_whitespace(str(after.get("filter") or ""))
                != _canonical_whitespace(expected_filter)
            ):
                errors.append(f"{address} name/filter must match the exact M5 {metric_key or 'unknown'} metric contract")
        if address == "google_project_iam_custom_role.weather_job_runner[0]":
            vm_metadata = (after_by_address.get("google_compute_instance.soak_airflow[0]") or {}).get("metadata") or {}
            token = str(vm_metadata.get("dataforge-soak-token") or "")
            if not token or after.get("role_id") != f"m5WeatherRun{token}":
                errors.append(f"{address} role_id must be the exact run-scoped M5 weather role id")
            if set(after.get("permissions") or []) != {
                "run.jobs.run",
                "run.executions.get",
            }:
                errors.append(
                    f"{address} permissions must equal run.jobs.run and run.executions.get"
                )
        if address == "google_project_iam_custom_role.schedule_start_stop[0]":
            if set(after.get("permissions") or []) != {"compute.instances.start", "compute.instances.stop"}:
                errors.append(f"{address} permissions must equal compute.instances.start and compute.instances.stop")

        if (str(item.get("type", "")).endswith("_iam_member") or address.startswith("google_project_iam_member.")) and tuple(
            str(action).lower() for action in (change.get("actions") or [])
        ) != ("delete",):
            role = str(after.get("role", ""))
            member = str(after.get("member", ""))
            airflow_email = (after_by_address.get("google_service_account.airflow[0]") or {}).get("email")
            weather_email = (after_by_address.get("google_service_account.weather[0]") or {}).get("email")
            if ".airflow_" in address:
                expected_member = f"serviceAccount:{airflow_email}" if airflow_email else ""
            elif ".weather_" in address:
                expected_member = f"serviceAccount:{weather_email}" if weather_email else ""
            elif ".ci_pr_" in address:
                expected_member = ci_pr_member or ""
                if not ci_pr_member:
                    errors.append("c2/d requires --ci-pr-member to validate the CI scratch IAM tuple")
            elif address == "google_compute_instance_iam_member.schedule_service_agent[0]":
                expected_member = compute_service_agent_member or ""
                if not compute_service_agent_member:
                    errors.append("c2/d requires --compute-service-agent-member to validate the schedule IAM tuple")
            else:
                expected_member = ""
            role_by_address: dict[str, str] = {
                "airflow_datasets": "roles/bigquery.dataEditor",
                "weather_datasets": "roles/bigquery.dataEditor",
                "ci_pr_datasets": "roles/bigquery.dataEditor",
                "airflow_bucket_object_creator": "roles/storage.objectCreator",
                "airflow_bucket_object_viewer": "roles/storage.objectViewer",
                "weather_bucket_object_creator": "roles/storage.objectCreator",
                "weather_bucket_object_viewer": "roles/storage.objectViewer",
                "airflow_ar_reader": "roles/artifactregistry.reader",
                "airflow_ar_temp_writer": "roles/artifactregistry.writer",
                "airflow_accessor": "roles/secretmanager.secretAccessor",
                "airflow_job_user": "roles/bigquery.jobUser",
                "weather_job_user": "roles/bigquery.jobUser",
                "airflow_log_writer": "roles/logging.logWriter",
                "weather_log_writer": "roles/logging.logWriter",
                "airflow_metric_writer": "roles/monitoring.metricWriter",
                "weather_metric_writer": "roles/monitoring.metricWriter",
            }
            suffix = address.split(".", 2)[-1].split("[", 1)[0]
            expected_role = role_by_address.get(suffix)
            if address == "google_cloud_run_v2_job_iam_member.airflow_run_weather[0]":
                role_unknown = (change.get("after_unknown") or {}).get("role") is True
                role_resource_address = "google_project_iam_custom_role.weather_job_runner[0]"
                role_resource = next(
                    (candidate for candidate in changes if candidate.get("address") == role_resource_address),
                    None,
                )
                role_resource_change = role_resource.get("change") or {} if isinstance(role_resource, dict) else {}
                role_resource_after = role_resource_change.get("after") or {}
                vm_metadata = (after_by_address.get(vm_addr) or {}).get("metadata") or {}
                expected_role_id = f"m5WeatherRun{vm_metadata.get('dataforge-soak-token', '')}"
                role_configuration = _configuration_resource(plan_doc, address)
                expressions = role_configuration.get("expressions") or {} if role_configuration else {}
                role_expression = expressions.get("role") or {}
                role_references = role_expression.get("references") or []
                exact_reference = f"{role_resource_address}.name"
                if role_unknown:
                    created_same_plan = (
                        tuple(role_resource_change.get("actions") or ()) == ("create",)
                        and role_resource_after.get("role_id") == expected_role_id
                        and set(role_resource_after.get("permissions") or [])
                        == {"run.jobs.run", "run.executions.get"}
                        and role_resource_after.get("project") == after.get("project")
                    )
                    if not created_same_plan or exact_reference not in role_references:
                        errors.append(
                            f"{address} may have an unknown role only when it references the exact same-plan M5 custom role"
                        )
                    expected_role = ""
                else:
                    expected_role = (after_by_address.get(role_resource_address) or {}).get("name")
            if address == "google_compute_instance_iam_member.schedule_service_agent[0]":
                expected_role = (after_by_address.get("google_project_iam_custom_role.schedule_start_stop[0]") or {}).get("name")
            if role != expected_role or member != expected_member:
                errors.append(f"IAM tuple is not allowlisted for {address}")

        if address.startswith("google_monitoring_alert_policy."):
            channels = after.get("notification_channels") or []
            if not notification_channel:
                errors.append("c2/d requires --notification-channel to validate alert routing")
            elif channels != [notification_channel]:
                errors.append(f"notification channel is not allowlisted for {address}")
            errors.extend(_validate_alert_policy_conditions(address, after))
            vm_metadata = (after_by_address.get(vm_addr) or {}).get("metadata") or {}
            r_timestamp = vm_metadata.get("soak-r-timestamp")
            if _aware_r_timestamp(r_timestamp) and "user_labels" in after:
                expected_alert_labels = _m5_common_labels(str(r_timestamp)[:10])
                if after.get("user_labels") != expected_alert_labels:
                    errors.append(f"{address} user_labels must match the M5 contract and configured R date")
                if stage == "d" and tuple(change.get("actions") or ()) == ("update",):
                    before_obj = change.get("before")
                    if isinstance(before_obj, dict) and isinstance(before_obj.get("user_labels"), dict):
                        diff_user_labels = {
                            key
                            for key in set(before_obj["user_labels"]) | set(after["user_labels"])
                            if before_obj["user_labels"].get(key) != after["user_labels"].get(key)
                        }
                        if not diff_user_labels <= {"ttl"}:
                            errors.append(f"{address} stage d user_labels may change only ttl")

    expected_metrics = {
        'google_logging_metric.soak["dq_failure"]',
        'google_logging_metric.soak["heartbeat"]',
        'google_logging_metric.soak["cost"]',
    }
    present_metrics = {
        str(item.get("address", ""))
        for item in changes
        if str(item.get("address", "")).startswith("google_logging_metric.soak[")
    }
    if expected_metrics - present_metrics:
        errors.append(f"c2/d requires all three M5 logging metrics: missing {sorted(expected_metrics - present_metrics)}")

    if stage == "d":
        errors.extend(
            _validate_stage_d_activation(
                plan_doc=plan_doc,
                changes=changes,
                after_by_address=after_by_address,
                notification_channel=notification_channel,
            )
        )

    return errors


def _target_project_info(plan_doc: dict[str, Any]) -> tuple[str | None, str | None]:
    """Return (project_id, number) from data.google_project.target in planned_values or prior_state."""
    for root in (
        (plan_doc.get("planned_values") or {}).get("root_module"),
        ((plan_doc.get("prior_state") or {}).get("values") or {}).get("root_module"),
    ):
        if not isinstance(root, dict):
            continue
        for res in root.get("resources") or ():
            if isinstance(res, dict) and res.get("address") == "data.google_project.target":
                vals = res.get("values") or {}
                if isinstance(vals, dict):
                    pid = vals.get("project_id")
                    num = vals.get("number")
                    return (
                        str(pid) if isinstance(pid, str) and pid else None,
                        str(num) if isinstance(num, (str, int)) and str(num) else None,
                    )
    return None, None


def _validate_stage_d_schedule_and_vm(
    *,
    plan_doc: dict[str, Any],
    changes: list[dict[str, Any]],
    after_by_address: dict[str, dict[str, Any]],
    token: str,
    t0_dt: Any,
    expected_e_dt: Any,
    expected_r_dt: Any,
    expected_start_date: Any,
) -> list[str]:
    """Validate stage d schedule policy window, crons, VM attachment, and future start date."""
    from datetime import date, timedelta, timezone

    errors: list[str] = []
    vm_addr = "google_compute_instance.soak_airflow[0]"
    vm = after_by_address.get(vm_addr) or {}
    vm_metadata = vm.get("metadata") or {}

    plan_ts = _parse_utc_timestamp(plan_doc.get("timestamp"))
    if plan_ts is None:
        errors.append("stage d requires an aware plan timestamp to validate future start date")
    else:
        plan_ict_date = plan_ts.astimezone(timezone(timedelta(hours=7))).date()
        if expected_start_date <= plan_ict_date:
            errors.append(
                f"{vm_addr} stage d start date {expected_start_date.isoformat()} must be strictly after plan ICT date {plan_ict_date.isoformat()}"
            )

    raw_start_date = vm_metadata.get("dataforge-soak-start-date")
    if raw_start_date != expected_start_date.isoformat():
        errors.append(
            f"{vm_addr} stage d metadata['dataforge-soak-start-date'] must equal {expected_start_date.isoformat()} (ICT date of T0+7h), got {raw_start_date!r}"
        )
    else:
        try:
            start_date_obj = date.fromisoformat(str(raw_start_date))
        except ValueError:
            errors.append(f"{vm_addr} invalid dataforge-soak-start-date: {raw_start_date!r}")
        else:
            if plan_ts is not None:
                plan_ict_date = plan_ts.astimezone(timezone(timedelta(hours=7))).date()
                if start_date_obj <= plan_ict_date:
                    errors.append(
                        f"{vm_addr} stage d dataforge-soak-start-date {start_date_obj.isoformat()} must be strictly after plan ICT date {plan_ict_date.isoformat()}"
                    )

    if _parse_utc_timestamp(vm_metadata.get("soak-e-timestamp")) != expected_e_dt:
        errors.append(
            f"{vm_addr} stage d metadata['soak-e-timestamp'] must equal T0+336h ({expected_e_dt.isoformat().replace('+00:00', 'Z')})"
        )
    if _parse_utc_timestamp(vm_metadata.get("soak-r-timestamp")) != expected_r_dt:
        errors.append(
            f"{vm_addr} stage d metadata['soak-r-timestamp'] must equal T0+504h ({expected_r_dt.isoformat().replace('+00:00', 'Z')})"
        )

    sched_addr = "google_compute_resource_policy.soak_window[0]"
    sched = after_by_address.get(sched_addr)
    if sched is None:
        return [*errors, f"stage d requires {sched_addr}"]
    if token and sched.get("name") != f"m5-{token}-window":
        errors.append(f"{sched_addr} name must equal m5-{token}-window")
    policy_list = sched.get("instance_schedule_policy") or []
    policy = policy_list[0] if isinstance(policy_list, list) and len(policy_list) == 1 and isinstance(policy_list[0], dict) else {}
    if _nested_list([policy], "vm_start_schedule", "schedule") != "15 8 * * *":
        errors.append(f"{sched_addr} vm_start_schedule must equal '15 8 * * *' (O3 08:15 ICT)")
    if _nested_list([policy], "vm_stop_schedule", "schedule") != "15 11 * * *":
        errors.append(f"{sched_addr} vm_stop_schedule must equal '15 11 * * *' (O3 11:15 ICT)")
    if policy.get("time_zone") != "Asia/Ho_Chi_Minh":
        errors.append(f"{sched_addr} time_zone must equal 'Asia/Ho_Chi_Minh'")
    if _parse_utc_timestamp(policy.get("start_time")) != t0_dt:
        errors.append(f"{sched_addr} start_time must equal T0 ({t0_dt.isoformat().replace('+00:00', 'Z')})")
    if _parse_utc_timestamp(policy.get("expiration_time")) != expected_e_dt:
        errors.append(f"{sched_addr} expiration_time must equal T0+336h ({expected_e_dt.isoformat().replace('+00:00', 'Z')})")

    vm_change = next((i.get("change") or {} for i in changes if str(i.get("address", "")) == vm_addr), {})
    vm_after_unknown = vm_change.get("after_unknown") or {}
    sched_self_link = sched.get("self_link")
    vm_policies = vm.get("resource_policies")
    if isinstance(sched_self_link, str) and sched_self_link:
        if vm_policies != [sched_self_link]:
            errors.append(f"{vm_addr} stage d must attach only {sched_addr}")
    else:
        vm_cfg = _configuration_resource(plan_doc, vm_addr) or {}
        refs = (((vm_cfg.get("expressions") or {}).get("resource_policies") or {}).get("references")) or []
        same_plan_attach = (
            vm_after_unknown.get("resource_policies") is True
            and "google_compute_resource_policy.soak_window[0].self_link" in refs
        )
        if not same_plan_attach:
            errors.append(f"{vm_addr} stage d must attach {sched_addr}")

    for item in changes:
        addr = str(item.get("address", ""))
        if addr != vm_addr and str(item.get("type", "")) == "google_compute_instance":
            other_after = (item.get("change") or {}).get("after") or {}
            if isinstance(other_after, dict) and (other_after.get("resource_policies") or []):
                errors.append(f"{addr} must not attach {sched_addr}; only {vm_addr} may attach it")

    return errors


def _validate_stage_d_alerts(
    *,
    after_by_address: dict[str, dict[str, Any]],
    token: str,
    notification_channel: str | None,
    t0_epoch: int,
    e_epoch: int,
) -> list[str]:
    """Validate all three M5 alert policies are enabled with global filters, channel, and deadman epochs."""
    errors: list[str] = []
    expected_alerts = (
        "google_monitoring_alert_policy.dq_p1[0]",
        "google_monitoring_alert_policy.deadman[0]",
        "google_monitoring_alert_policy.cost_warning[0]",
    )
    for alert_addr in expected_alerts:
        alert = after_by_address.get(alert_addr)
        if alert is None:
            errors.append(f"stage d requires {alert_addr}")
            continue
        if alert.get("enabled") is not True:
            errors.append(f"stage d requires {alert_addr} enabled=true")
        if notification_channel and (alert.get("notification_channels") or []) != [notification_channel]:
            errors.append(f"{alert_addr} notification_channels must equal allowlisted channel")
        conditions = alert.get("conditions") or []
        if alert_addr.endswith(".dq_p1[0]"):
            filters = [
                str(_nested_list([c], "condition_threshold", "filter") or "")
                for c in conditions
                if isinstance(c, dict)
            ]
            has_p1 = any(
                f"logging.googleapis.com/user/m5_{token}_dq_failure" in f
                and 'resource.type="global"' in f
                and 'metric.label.severity="P1"' in f
                and 'metric.label.event_type="DQ_GATE_FAILED"' in f
                for f in filters
            )
            has_deadline = any(
                f"logging.googleapis.com/user/m5_{token}_dq_failure" in f
                and 'resource.type="global"' in f
                and 'metric.label.event_type="SOAK_DEADLINE_MISSED"' in f
                for f in filters
            )
            if len(filters) != 2 or not (has_p1 and has_deadline):
                errors.append(f"{alert_addr} must carry both global-filtered P1 and SOAK_DEADLINE_MISSED conditions")
        elif alert_addr.endswith(".cost_warning[0]"):
            filt = str(_nested_list(conditions, "condition_threshold", "filter") or "")
            if f"logging.googleapis.com/user/m5_{token}_cost" not in filt or 'resource.type="global"' not in filt:
                errors.append(f"{alert_addr} must filter global metric m5_{token}_cost")
        elif alert_addr.endswith(".deadman[0]"):
            query = str(_nested_list(conditions, "condition_prometheus_query_language", "query") or "")
            if (
                f"logging_googleapis_com:user_m5_{token}_heartbeat" not in query
                or 'monitored_resource="global"' not in query
                or f"vector(time()) >= {t0_epoch}" not in query
                or f"vector(time()) < {e_epoch}" not in query
            ):
                errors.append(
                    f"{alert_addr} PromQL query must target global m5_{token}_heartbeat with [T0, E) epochs [{t0_epoch}, {e_epoch})"
                )
    return errors


def _validate_stage_d_budget(
    *,
    plan_doc: dict[str, Any],
    after_by_address: dict[str, dict[str, Any]],
    token: str,
    notification_channel: str | None,
    t0_dt: Any,
    expected_r_dt: Any,
) -> list[str]:
    """Validate google_billing_budget.soak_forecast[0] when present in stage d."""
    budget = after_by_address.get("google_billing_budget.soak_forecast[0]")
    if budget is None:
        return []
    addr = "google_billing_budget.soak_forecast[0]"
    errors: list[str] = []
    if token and budget.get("display_name") != f"m5-{token}-forecast":
        errors.append(f"{addr} display_name must equal m5-{token}-forecast")

    amount_list = budget.get("amount") or []
    specified = _nested_list(amount_list, "specified_amount")
    spec = specified[0] if isinstance(specified, list) and specified and isinstance(specified[0], dict) else {}
    if _nested_list(amount_list, "last_period_amount") is not None or spec.get("currency_code") != "USD" or spec.get("units") != "25" or spec.get("nanos") not in (None, 0):
        errors.append(f"{addr} amount must equal exact 25 USD (per budget.tf:33-36 and variables.tf:448,454)")

    rules = budget.get("threshold_rules") or []
    try:
        percents = sorted(float(r.get("threshold_percent")) for r in rules if isinstance(r, dict))
    except (TypeError, ValueError):
        percents = []
    if percents != [0.5, 0.9, 1.0]:
        errors.append(f"{addr} threshold_rules must equal [0.5, 0.9, 1.0] (per budget.tf:39-47)")

    upd = budget.get("all_updates_rule") or []
    upd0 = upd[0] if isinstance(upd, list) and upd and isinstance(upd[0], dict) else {}
    if upd0.get("disable_default_iam_recipients") is not True or (notification_channel and upd0.get("monitoring_notification_channels") != [notification_channel]):
        errors.append(f"{addr} all_updates_rule must route solely to the allowlisted C9 channel with default recipients disabled")

    flt = budget.get("budget_filter") or []
    flt0 = flt[0] if isinstance(flt, list) and flt and isinstance(flt[0], dict) else {}
    if flt0.get("credit_types_treatment") != "EXCLUDE_ALL_CREDITS":
        errors.append(f"{addr} budget_filter.credit_types_treatment must equal EXCLUDE_ALL_CREDITS")
    if flt0.get("labels") != {"phase": "m5"}:
        errors.append(f"{addr} budget_filter.labels must equal {{'phase': 'm5'}}")
    cp = flt0.get("custom_period") or []
    cp0 = cp[0] if isinstance(cp, list) and cp and isinstance(cp[0], dict) else {}
    expected_start = [{"year": t0_dt.year, "month": t0_dt.month, "day": t0_dt.day}]
    expected_end = [{"year": expected_r_dt.year, "month": expected_r_dt.month, "day": expected_r_dt.day}]
    if cp0.get("start_date") != expected_start or cp0.get("end_date") != expected_end:
        errors.append(f"{addr} budget_filter.custom_period must span [T0 date, R date]")

    _, target_proj_num = _target_project_info(plan_doc)
    if not target_proj_num or flt0.get("projects") != [f"projects/{target_proj_num}"]:
        errors.append(f"{addr} budget_filter.projects must match data.google_project.target project number (per budget.tf:12)")
    return errors


def _validate_stage_d_activation(
    *,
    plan_doc: dict[str, Any],
    changes: list[dict[str, Any]],
    after_by_address: dict[str, dict[str, Any]],
    notification_channel: str | None,
) -> list[str]:
    """Enforce stage d activation content invariants (O3 schedule, future T0=00:00Z, alerts, optional budget)."""
    from datetime import timedelta

    errors: list[str] = []
    vm_metadata = (after_by_address.get("google_compute_instance.soak_airflow[0]") or {}).get("metadata") or {}
    token = str(vm_metadata.get("dataforge-soak-token") or "")
    variables = plan_doc.get("variables") or {}
    t0_raw = (variables.get("t0_timestamp") or {}).get("value") if isinstance(variables, dict) else None
    if not isinstance(t0_raw, str) or re.fullmatch(r"\d{4}-\d{2}-\d{2}T00:00:00Z", t0_raw) is None:
        return [f"stage d requires variables.t0_timestamp at 00:00:00Z (O3 D0 midnight UTC), got {t0_raw!r}"]
    t0_dt = _parse_utc_timestamp(t0_raw)
    if t0_dt is None:
        return [f"stage d variables.t0_timestamp is invalid: {t0_raw!r}"]

    expected_e_dt = t0_dt + timedelta(hours=336)
    expected_r_dt = t0_dt + timedelta(hours=504)
    expected_start_date = (t0_dt + timedelta(hours=7)).date()
    t0_epoch = int(t0_dt.timestamp())
    e_epoch = int(expected_e_dt.timestamp())

    errors.extend(
        _validate_stage_d_schedule_and_vm(
            plan_doc=plan_doc,
            changes=changes,
            after_by_address=after_by_address,
            token=token,
            t0_dt=t0_dt,
            expected_e_dt=expected_e_dt,
            expected_r_dt=expected_r_dt,
            expected_start_date=expected_start_date,
        )
    )
    errors.extend(
        _validate_stage_d_alerts(
            after_by_address=after_by_address,
            token=token,
            notification_channel=notification_channel,
            t0_epoch=t0_epoch,
            e_epoch=e_epoch,
        )
    )
    errors.extend(
        _validate_stage_d_budget(
            plan_doc=plan_doc,
            after_by_address=after_by_address,
            token=token,
            notification_channel=notification_channel,
            t0_dt=t0_dt,
            expected_r_dt=expected_r_dt,
        )
    )
    return errors


def check_plan_safety(
    plan_doc: dict[str, Any],
    *,
    stage: str | None = None,
    airflow_digest: str | None = None,
    weather_digest: str | None = None,
    notification_channel: str | None = None,
    ci_pr_member: str | None = None,
    compute_service_agent_member: str | None = None,
    head_sha: str | None = None,
    ref: str | None = "HEAD",
    allow_data_disk_destroy: bool = False,
) -> list[str]:
    """Return invariant violations found in a Terraform plan JSON object."""
    violations: list[str] = []
    if stage == "closeout":
        return _validate_closeout_plan(
            plan_doc,
            allow_data_disk_destroy=allow_data_disk_destroy,
        )
    if stage is not None and stage not in _STAGE_ALLOWLISTS:
        return [f"unknown M5 stage {stage!r}; expected one of {sorted([*_STAGE_ALLOWLISTS, 'closeout'])}"]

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

        if stage in {"c1r", "c2r"}:
            if address != "google_compute_instance.soak_airflow[0]":
                c2r_allowed_non_vm = (
                    stage == "c2r"
                    and (
                        address == "google_artifact_registry_repository_iam_member.airflow_ar_temp_writer[0]"
                        or address.startswith("google_monitoring_alert_policy.")
                    )
                    and actions in (["create"], ["no-op"])
                )
                if actions != ["no-op"] and not is_write_only_secret_noop and not c2r_allowed_non_vm:
                    suffix = "soak_airflow[0]" if stage == "c1r" else "permitted c2r transitions"
                    violations.append(
                        f"stage {stage} allows no-op only outside {suffix}; rejected {address} with actions={actions}"
                    )
                continue
            if actions != ["update"]:
                violations.append(
                    f"stage {stage} requires update in-place on {address}; rejected actions={actions}"
                )
                continue
            c1r_vm_updates += 1
            if not isinstance(before, dict) or not isinstance(after, dict):
                violations.append(
                    f"stage {stage} requires before and after attribute maps on {address} to verify metadata-only diff"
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
                    f"stage {stage} forbids non-metadata attribute changes on {address}: {changed_attrs}"
                )
            if isinstance(after_unknown, dict):
                unknown_attrs = sorted(
                    k for k, v in after_unknown.items() if k not in allowed_changed and bool(v)
                )
                if unknown_attrs:
                    violations.append(
                        f"stage {stage} forbids unknown non-metadata attributes on {address}: {unknown_attrs}"
                    )
            allowed_meta_keys = _C2R_ALLOWED_METADATA_KEYS if stage == "c2r" else _C1R_ALLOWED_METADATA_KEYS
            before_meta = before.get("metadata") if isinstance(before.get("metadata"), dict) else None
            after_meta = after.get("metadata") if isinstance(after.get("metadata"), dict) else None
            if before_meta is None or after_meta is None:
                violations.append(
                    f"stage {stage} requires both before.metadata and after.metadata maps on {address}"
                )
            else:
                changed_meta_keys = sorted(
                    k
                    for k in (set(before_meta) | set(after_meta))
                    if before_meta.get(k) != after_meta.get(k) and k not in allowed_meta_keys
                )
                if changed_meta_keys:
                    violations.append(
                        f"stage {stage} forbids metadata changes on {address} outside allowed keys: {changed_meta_keys}"
                    )
                if isinstance(after_unknown, dict) and isinstance(after_unknown.get("metadata"), dict):
                    unknown_meta = sorted(
                        k
                        for k, v in after_unknown["metadata"].items()
                        if bool(v) and k not in allowed_meta_keys
                    )
                    if unknown_meta:
                        violations.append(
                            f"stage {stage} forbids unknown disallowed metadata keys on {address}: {unknown_meta}"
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
            if stage in {"c1", "c1r", "c2r"}:
                if vm_mode != "build":
                    violations.append(
                        f"{address} requires metadata['dataforge-vm-mode'] == 'build' in stage {stage}, got {vm_mode!r}"
                    )
                for runtime_key in (
                    "dataforge-airflow-image",
                    "dataforge-head-sha",
                    "dataforge-weather-cloud-enabled",
                    "dataforge-soak-live-schedule",
                ):
                    if runtime_key in meta_map and meta_map.get(runtime_key) is not None:
                        violations.append(
                            f"{address} must omit metadata[{runtime_key!r}] in stage {stage}"
                        )
                try:
                    expected_sha = _planned_script_sha(_BUILD_SCRIPT_PATH, ref)
                except ValueError as exc:
                    violations.append(str(exc))
                    expected_sha = ""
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
                    try:
                        expected_rt_sha = _planned_script_sha(_RUNTIME_SCRIPT_PATH, ref)
                    except ValueError as exc:
                        violations.append(str(exc))
                        expected_rt_sha = ""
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
            if stage in {"b", "c1", "c1r", "c2r", "c2"} and isinstance(after, dict):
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

        if stage in {"b", "c1", "c1r", "c2r", "c2"}:
            if res_type == "google_compute_resource_policy":
                violations.append(f"stage {stage} forbids schedule resource {address}")
            if res_type == "google_billing_budget":
                violations.append(f"stage {stage} forbids budget resource {address}")
            if res_type == "google_monitoring_alert_policy" and isinstance(after, dict):
                if after.get("enabled") is True or (stage == "c2r" and after.get("enabled") is not False):
                    violations.append(
                        f"stage {stage} requires alert policy {address} enabled=false"
                    )

    if stage in {"c1r", "c2r"} and c1r_vm_updates != 1:
        violations.append(
            f"stage {stage} requires exactly 1 update in-place of google_compute_instance.soak_airflow[0], got {c1r_vm_updates}"
        )

    if stage is not None:
        violations.extend(
            _check_plan_contract(
                plan_doc,
                stage=stage,
                airflow_digest=airflow_digest,
                weather_digest=weather_digest,
                notification_channel=notification_channel,
                ci_pr_member=ci_pr_member,
                compute_service_agent_member=compute_service_agent_member,
                head_sha=head_sha,
                ref=ref,
            )
        )
    return violations


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("plan_json", type=Path, help="Path to terraform show -json output")
    parser.add_argument(
        "--stage",
        choices=["b", "c1", "c1r", "c2r", "c2", "d", "closeout"],
        default=None,
        help="Optional staged envelope rules to enforce alongside R2/R3/B1 checks.",
    )
    parser.add_argument(
        "--allow-data-disk-destroy",
        action="store_true",
        help="Closeout stage only: acknowledge the separate owner approval and lifecycle review required to delete the 40 GiB data disk.",
    )
    parser.add_argument("--airflow-digest", help="Exact digest-pinned M5 Airflow image expected in c2/d")
    parser.add_argument("--weather-digest", help="Exact digest-pinned M5 weather image expected in c2/d")
    parser.add_argument("--notification-channel", help="Exact existing Monitoring channel allowed for M5 alerts")
    parser.add_argument("--ci-pr-member", help="Exact existing W9 service account allowed on the CI scratch dataset")
    parser.add_argument("--compute-service-agent-member", help="Exact existing Compute Engine service-agent member for the schedule binding")
    parser.add_argument("--head-sha", help="Exact 40-hex source commit recorded in runtime VM metadata")
    parser.add_argument("--ref", help="Git ref supplying the startup script whose hash is approved")
    args = parser.parse_args(argv)
    if args.stage in {"c1", "c1r", "c2r", "c2", "d"} and not args.ref:
        print("PLAN_SAFETY_FAIL: staged VM checks require --ref so startup-script bytes come from an immutable git ref", file=sys.stderr)
        return 1
    if args.stage in {"c2", "d"} and not args.head_sha:
        print("PLAN_SAFETY_FAIL: c2/d require --head-sha from the reviewed build receipt", file=sys.stderr)
        return 1
    doc = json.loads(args.plan_json.read_text(encoding="utf-8"))
    violations = check_plan_safety(
        doc,
        stage=args.stage,
        airflow_digest=args.airflow_digest,
        weather_digest=args.weather_digest,
        notification_channel=args.notification_channel,
        ci_pr_member=args.ci_pr_member,
        compute_service_agent_member=args.compute_service_agent_member,
        head_sha=args.head_sha,
        ref=args.ref,
        allow_data_disk_destroy=args.allow_data_disk_destroy,
    )
    if violations:
        for err in violations:
            print(f"PLAN_SAFETY_FAIL: {err}", file=sys.stderr)
        return 1
    print(f"PLAN_SAFETY_OK: {args.plan_json} (stage={args.stage or 'any'})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
