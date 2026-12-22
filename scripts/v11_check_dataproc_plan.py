#!/usr/bin/env python3
"""Fail-closed safety checker for the v1.1 ephemeral Dataproc Terraform plan.

Reads ``terraform show -json <plan>`` and rejects any plan that touches shared
soak/week7/week9/external resources, grants broad IAM, omits mandatory labels
or auto-delete TTL guardrails, exceeds the FinOps worker/machine caps, or
weakens the isolated staging bucket controls.
"""

from __future__ import annotations

import argparse
import json
import re
import sys
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

REQUIRED_LABELS: dict[str, str] = {
    "team": "dataforge",
    "phase": "v11",
    "purpose": "dataproc-skew-bench",
    "managed_by": "terraform",
}
REQUIRED_BUCKET_SUFFIX = "-df-v11-dataproc-bench"
REQUIRED_CLUSTER_PATTERN = re.compile(r"^dataforge-v11-[a-z0-9-]{1,30}$")
REQUIRED_SA_ACCOUNT_ID = "dataforge-v11-dataproc-sa"
REQUIRED_IMAGE_VERSION = "2.2-debian12"
ALLOWED_MACHINE_TYPES = frozenset({"n2-standard-4", "e2-standard-4"})
ALLOWED_RESOURCE_TYPES = frozenset(
    {
        "google_service_account",
        "google_storage_bucket",
        "google_storage_bucket_iam_member",
        "google_project_iam_member",
        "google_dataproc_cluster",
    }
)
ALLOWED_PROJECT_IAM_ROLES = frozenset({"roles/dataproc.worker"})
ALLOWED_BUCKET_IAM_ROLES = frozenset({"roles/storage.objectAdmin"})
FORBIDDEN_IAM_ROLES = frozenset(
    {
        "roles/owner",
        "roles/editor",
        "roles/storage.admin",
        "roles/resourcemanager.projectIamAdmin",
        "roles/iam.serviceAccountAdmin",
        "roles/iam.serviceAccountKeyAdmin",
        "roles/iam.securityAdmin",
        "roles/dataproc.editor",
        "roles/dataproc.admin",
        "roles/compute.admin",
    }
)
DESTRUCTIVE_ACTIONS = frozenset({"delete", "forget", "removed"})
ALLOWED_ACTIONS = frozenset({"create", "no-op"})
REQUIRED_REGION = "us-central1"
REQUIRED_BOOT_DISK_TYPE = "pd-standard"
MIN_BOOT_DISK_SIZE_GB = 50
MAX_BOOT_DISK_SIZE_GB = 200
MAX_IDLE_DELETE_TTL_SECONDS = 3600
MAX_AUTO_DELETE_TTL_SECONDS = 7200
MAX_PRIMARY_WORKERS = 4
MAX_SPOT_WORKERS = 4
MAX_TOTAL_WORKERS = 6

_FORBIDDEN_TOUCH_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("soak", re.compile(r"m5soak|m_soak_|dataforge-m5", re.IGNORECASE)),
    ("week7/week9", re.compile(r"w9_|week9|github-dataforge", re.IGNORECASE)),
    ("external pose", re.compile(r"(?<![a-z0-9])pose(?![a-z0-9])", re.IGNORECASE)),
    ("team=pose", re.compile(r'team\s*[=:]\s*"?pose\b', re.IGNORECASE)),
)
_TTL_SECONDS_RE = re.compile(r"^([0-9]{1,6})s$")


class PlanFormatError(ValueError):
    """Raised when the plan document is not a valid Terraform plan JSON object."""


@dataclass(frozen=True)
class CheckResult:
    """Result returned by :func:`evaluate_plan`."""

    errors: tuple[str, ...]
    resource_count: int

    @property
    def ok(self) -> bool:
        return not self.errors


def _blocks(value: Any) -> list[dict[str, Any]]:
    if isinstance(value, Mapping):
        return [dict(value)]
    if isinstance(value, Sequence) and not isinstance(value, (str, bytes, bytearray)):
        return [dict(item) for item in value if isinstance(item, Mapping)]
    return []


def _first_block(parent: Mapping[str, Any], key: str) -> dict[str, Any] | None:
    blocks = _blocks(parent.get(key))
    return blocks[0] if blocks else None


def _iter_strings(value: Any, path: str = "") -> list[tuple[str, str]]:
    found: list[tuple[str, str]] = []
    if isinstance(value, str):
        found.append((path, value))
    elif isinstance(value, Mapping):
        for key, item in value.items():
            key_path = f"{path}.{key}" if path else str(key)
            found.append((f"{key_path}#key", str(key)))
            found.extend(_iter_strings(item, key_path))
    elif isinstance(value, Sequence) and not isinstance(value, (str, bytes, bytearray)):
        for index, item in enumerate(value):
            found.extend(_iter_strings(item, f"{path}[{index}]"))
    return found


def _parse_ttl_seconds(value: Any) -> int | None:
    if not isinstance(value, str):
        return None
    match = _TTL_SECONDS_RE.fullmatch(value.strip())
    if match is None:
        return None
    return int(match.group(1))


def _parse_rfc3339(value: Any) -> datetime | None:
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        parsed = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        return None
    return parsed.astimezone(timezone.utc)


def _as_int(value: Any) -> int | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    return None


def _is_unknown_marker(value: Any) -> bool:
    if value is True:
        return True
    if isinstance(value, Mapping):
        return any(_is_unknown_marker(item) for item in value.values())
    if isinstance(value, Sequence) and not isinstance(value, (str, bytes, bytearray)):
        return any(_is_unknown_marker(item) for item in value)
    return False


def _find_config_resource(plan_doc: Mapping[str, Any], address: str) -> dict[str, Any] | None:
    configuration = plan_doc.get("configuration")
    if not isinstance(configuration, Mapping):
        return None
    root = configuration.get("root_module")
    if not isinstance(root, Mapping):
        return None
    resources = root.get("resources")
    if not isinstance(resources, Sequence) or isinstance(resources, (str, bytes)):
        return None
    for resource in resources:
        if isinstance(resource, Mapping) and resource.get("address") == address:
            return dict(resource)
    return None


def _find_references(node: Any, target_key: str) -> list[str] | None:
    if isinstance(node, Mapping):
        if target_key in node:
            candidate = node[target_key]
            if isinstance(candidate, Mapping) and isinstance(candidate.get("references"), list):
                return [str(ref) for ref in candidate["references"]]
        for key, item in node.items():
            if key == target_key:
                continue
            found = _find_references(item, target_key)
            if found is not None:
                return found
    elif isinstance(node, Sequence) and not isinstance(node, (str, bytes, bytearray)):
        for item in node:
            found = _find_references(item, target_key)
            if found is not None:
                return found
    return None


def _config_references_sa(plan_doc: Mapping[str, Any], address: str, attr: str) -> bool:
    resource = _find_config_resource(plan_doc, address)
    if resource is None:
        return False
    expressions = resource.get("expressions")
    refs = _find_references(expressions, attr)
    if not refs:
        return False
    return any(
        ref == "google_service_account.dataproc_worker.email"
        or ref == "google_service_account.dataproc_worker"
        or ref.startswith("google_service_account.dataproc_worker.")
        for ref in refs
    )


def _config_references_bucket(plan_doc: Mapping[str, Any], address: str, attr: str) -> bool:
    resource = _find_config_resource(plan_doc, address)
    if resource is None:
        return False
    expressions = resource.get("expressions")
    refs = _find_references(expressions, attr)
    if not refs:
        return False
    allowed_prefixes = (
        "google_storage_bucket.staging",
        "google_storage_bucket.bench_staging",
    )
    return any(
        ref == prefix or ref.startswith(prefix + ".")
        for ref in refs
        for prefix in allowed_prefixes
    )


def _nested_unknown(change: Mapping[str, Any], chain: Sequence[str]) -> bool:
    node: Any = change.get("after_unknown")
    for key in chain:
        if isinstance(node, Mapping):
            node = node.get(key)
        elif isinstance(node, Sequence) and not isinstance(node, (str, bytes, bytearray)) and node:
            node = node[0]
            if isinstance(node, Mapping):
                node = node.get(key)
            else:
                return False
        else:
            return False
    return _is_unknown_marker(node)


def _validate_labels(
    address: str,
    after: Mapping[str, Any],
    change: Mapping[str, Any] | None = None,
) -> list[str]:
    errors: list[str] = []
    labels = after.get("labels")
    if not isinstance(labels, Mapping):
        return [f"{address} must define mandatory labels {REQUIRED_LABELS}"]
    for key, expected in REQUIRED_LABELS.items():
        if labels.get(key) != expected:
            errors.append(
                f"{address} label {key!r} must equal {expected!r} (got {labels.get(key)!r})"
            )
    after_unknown = (change or {}).get("after_unknown")
    for map_attr in ("effective_labels", "terraform_labels"):
        if map_attr not in after:
            continue
        label_map = after.get(map_attr)
        if label_map is None and isinstance(after_unknown, Mapping) and (
            after_unknown.get(map_attr) is True
            or _is_unknown_marker(after_unknown.get(map_attr))
        ):
            # Provider-computed label maps may be unknown until apply; the
            # configured ``labels`` mapping above is still checked strictly.
            continue
        if not isinstance(label_map, Mapping):
            errors.append(f"{address} {map_attr} must be a label mapping")
            continue
        provisioned = label_map.get("goog-terraform-provisioned")
        if provisioned not in (None, "true"):
            errors.append(
                f"{address} {map_attr} has unexpected goog-terraform-provisioned={provisioned!r}"
            )
        for key, expected in REQUIRED_LABELS.items():
            if label_map.get(key) != expected:
                errors.append(
                    f"{address} {map_attr} label {key!r} must equal {expected!r} "
                    f"(got {label_map.get(key)!r})"
                )
    return errors


def _validate_iam_member(
    address: str,
    after: Mapping[str, Any],
    change: Mapping[str, Any],
    plan_doc: Mapping[str, Any],
    expected_project: str | None,
    *,
    expected_role: str,
    bucket_name: str | None = None,
    project_scoped: bool = False,
) -> list[str]:
    errors: list[str] = []
    role = after.get("role")
    if not isinstance(role, str) or role not in {expected_role}:
        errors.append(f"{address} role must be exactly {expected_role!r} (got {role!r})")
    if isinstance(role, str) and role in FORBIDDEN_IAM_ROLES:
        errors.append(f"{address} uses forbidden project-wide IAM role {role!r}")

    if bucket_name is not None:
        bucket = after.get("bucket")
        if bucket_name and bucket != bucket_name:
            errors.append(f"{address} must target only the isolated benchmark bucket {bucket_name!r}")

    project = after.get("project")
    if project_scoped:
        if not isinstance(project, str) or not project.strip():
            errors.append(f"{address} must define a non-empty project")
        elif expected_project and project != expected_project:
            errors.append(
                f"{address} project must equal the isolated benchmark project "
                f"{expected_project!r} (got {project!r})"
            )
    elif project is not None and expected_project and project != expected_project:
        errors.append(
            f"{address} project must equal the isolated benchmark project "
            f"{expected_project!r} (got {project!r})"
        )

    member = after.get("member")
    expected_prefix = f"serviceAccount:{REQUIRED_SA_ACCOUNT_ID}@"
    if isinstance(member, str) and member:
        if not member.startswith(expected_prefix):
            errors.append(
                f"{address} member must be the dedicated benchmark service account "
                f"(got {member!r})"
            )
        elif expected_project and member != (
            f"serviceAccount:{REQUIRED_SA_ACCOUNT_ID}@{expected_project}.iam.gserviceaccount.com"
        ):
            errors.append(
                f"{address} member must reference the planned service account in project "
                f"{expected_project!r}"
            )
    else:
        unknown = _nested_unknown(change, ("member",)) or _config_references_sa(
            plan_doc, address, "member"
        )
        if not unknown:
            errors.append(f"{address} has missing or unresolved member")
    if after.get("condition") not in (None, [], {}, ()):
        errors.append(f"{address} must not attach IAM conditions that broaden or hide the binding")
    return errors


def _validate_bucket(
    address: str,
    after: Mapping[str, Any],
    change: Mapping[str, Any],
    expected_project: str | None = None,
) -> tuple[list[str], str | None]:
    errors: list[str] = []
    project = after.get("project")
    if not isinstance(project, str) or not project.strip():
        errors.append(f"{address} must define a non-empty project")
    else:
        if expected_project and project != expected_project:
            errors.append(
                f"{address} project must equal the isolated benchmark project "
                f"{expected_project!r} (got {project!r})"
            )
    name = after.get("name")
    if not isinstance(name, str) or not name:
        errors.append(f"{address} must define an explicit isolated bucket name")
        name = None
    elif not name.endswith(REQUIRED_BUCKET_SUFFIX):
        errors.append(
            f"{address} bucket name must end with {REQUIRED_BUCKET_SUFFIX!r} (got {name!r})"
        )
    elif isinstance(project, str) and project.strip():
        expected_name = f"{project}{REQUIRED_BUCKET_SUFFIX}"
        if name != expected_name:
            errors.append(
                f"{address} bucket name must equal {expected_name!r} derived from its "
                f"project (got {name!r})"
            )

    if after.get("uniform_bucket_level_access") is not True:
        errors.append(f"{address} requires uniform_bucket_level_access = true")
    if after.get("force_destroy") is not True:
        errors.append(f"{address} requires force_destroy = true for zero orphaned data")
    pap = after.get("public_access_prevention")
    pap_unknown = _nested_unknown(change, ("public_access_prevention",))
    if pap != "enforced" and not (pap is None and pap_unknown):
        errors.append(
            f"{address} requires public_access_prevention = 'enforced' (got {pap!r})"
        )

    rules = _blocks(after.get("lifecycle_rule"))
    if not rules:
        errors.append(f"{address} missing 7-day lifecycle Delete rule")
    else:
        delete_rules: list[dict[str, Any]] = []
        for rule in rules:
            actions = _blocks(rule.get("action"))
            if any(str(action.get("type", "")).lower() == "delete" for action in actions):
                delete_rules.append(rule)
        if not delete_rules:
            errors.append(f"{address} has no lifecycle action type Delete")
        else:
            valid_age = False
            for rule in delete_rules:
                conditions = _blocks(rule.get("condition"))
                if not conditions:
                    errors.append(f"{address} Delete lifecycle rule is missing condition age")
                    continue
                for condition in conditions:
                    age = _as_int(condition.get("age"))
                    if age is None:
                        errors.append(f"{address} Delete lifecycle rule requires integer condition.age")
                    elif age > 7:
                        errors.append(
                            f"{address} Delete lifecycle condition age must be 7 days or less "
                            f"(got {age})"
                        )
                    elif age == 7:
                        valid_age = True
            if not valid_age:
                errors.append(f"{address} requires a 7-day Delete lifecycle rule")
    errors.extend(_validate_labels(address, after, change))
    return errors, name


def _planned_value(plan_doc: Mapping[str, Any], name: str) -> Any:
    """Read a known root output/variable value from a Terraform plan JSON doc."""
    candidates: list[Any] = []
    planned_values = plan_doc.get("planned_values")
    if isinstance(planned_values, Mapping):
        outputs = planned_values.get("outputs")
        if isinstance(outputs, Mapping) and isinstance(outputs.get(name), Mapping):
            value = outputs[name].get("value")
            if value is not None:
                candidates.append(value)
    output_changes = plan_doc.get("output_changes")
    if isinstance(output_changes, Mapping) and isinstance(output_changes.get(name), Mapping):
        value = output_changes[name].get("after")
        if value is not None:
            candidates.append(value)
    variables = plan_doc.get("variables")
    if isinstance(variables, Mapping) and isinstance(variables.get(name), Mapping):
        value = variables[name].get("value")
        if value is not None:
            candidates.append(value)
    if not candidates:
        return None
    first = candidates[0]
    for other in candidates[1:]:
        if other != first:
            return None
    return first


def _check_disk_config(
    address: str, block_name: str, block: Mapping[str, Any], errors: list[str]
) -> None:
    disk = _first_block(block, "disk_config")
    if disk is None:
        errors.append(
            f"{address} {block_name} missing disk_config "
            f"({REQUIRED_BOOT_DISK_TYPE!r} boot disk {MIN_BOOT_DISK_SIZE_GB}.."
            f"{MAX_BOOT_DISK_SIZE_GB} GiB required)"
        )
        return
    disk_type = disk.get("boot_disk_type")
    if disk_type != REQUIRED_BOOT_DISK_TYPE:
        errors.append(
            f"{address} {block_name}.disk_config.boot_disk_type must be "
            f"{REQUIRED_BOOT_DISK_TYPE!r} (got {disk_type!r})"
        )
    size_raw = disk.get("boot_disk_size_gb")
    size_gb = _as_int(size_raw)
    if (
        size_gb is None
        or size_gb < MIN_BOOT_DISK_SIZE_GB
        or size_gb > MAX_BOOT_DISK_SIZE_GB
    ):
        errors.append(
            f"{address} {block_name}.disk_config.boot_disk_size_gb must be between "
            f"{MIN_BOOT_DISK_SIZE_GB} and {MAX_BOOT_DISK_SIZE_GB} GiB (got {size_raw!r})"
        )


def _validate_cluster(
    address: str,
    after: Mapping[str, Any],
    change: Mapping[str, Any],
    plan_doc: Mapping[str, Any],
    expected_project: str | None,
    expected_sa_email: str | None,
    bucket_name: str | None = None,
) -> list[str]:
    errors: list[str] = []
    project = after.get("project")
    if not isinstance(project, str) or not project.strip():
        errors.append(f"{address} must define a non-empty project")
    elif expected_project and project != expected_project:
        errors.append(
            f"{address} project must equal the isolated benchmark project "
            f"{expected_project!r} (got {project!r})"
        )
    region = after.get("region")
    if region != REQUIRED_REGION:
        errors.append(f"{address} region must be {REQUIRED_REGION!r} (got {region!r})")
    name = after.get("name")
    if not isinstance(name, str) or REQUIRED_CLUSTER_PATTERN.fullmatch(name) is None:
        errors.append(
            f"{address} cluster name must match dataforge-v11-<suffix> (got {name!r})"
        )
    errors.extend(_validate_labels(address, after, change))

    cluster_config = _first_block(after, "cluster_config")
    if cluster_config is None:
        return [*errors, f"{address} missing cluster_config block"]

    staging_bucket = cluster_config.get("staging_bucket")
    if isinstance(staging_bucket, str) and staging_bucket:
        if bucket_name is None or staging_bucket != bucket_name:
            errors.append(
                f"{address} cluster_config.staging_bucket must equal the planned "
                f"isolated benchmark bucket {bucket_name!r} (got {staging_bucket!r})"
            )
    elif staging_bucket is None:
        staging_unknown = _nested_unknown(
            change, ("cluster_config", "staging_bucket")
        ) or _config_references_bucket(plan_doc, address, "staging_bucket")
        if not staging_unknown:
            errors.append(
                f"{address} cluster_config.staging_bucket must reference the planned "
                "isolated benchmark bucket"
            )
    else:
        errors.append(
            f"{address} cluster_config.staging_bucket must equal the planned "
            f"isolated benchmark bucket {bucket_name!r} (got {staging_bucket!r})"
        )

    gce = _first_block(cluster_config, "gce_cluster_config")
    if gce is None:
        errors.append(f"{address} missing cluster_config.gce_cluster_config")
    else:
        zone = gce.get("zone")
        if zone is not None and zone != "":
            if not isinstance(zone, str) or not zone.startswith(f"{REQUIRED_REGION}-"):
                errors.append(
                    f"{address} gce_cluster_config.zone must belong to "
                    f"{REQUIRED_REGION} (got {zone!r})"
                )
        metadata = gce.get("metadata")
        if not isinstance(metadata, Mapping):
            errors.append(f"{address} missing gce_cluster_config.metadata")
        else:
            if str(metadata.get("enable-oslogin", "")).upper() != "TRUE":
                errors.append(f"{address} requires metadata enable-oslogin = 'TRUE'")
            if str(metadata.get("block-project-ssh-keys", "")).upper() != "TRUE":
                errors.append(f"{address} requires metadata block-project-ssh-keys = 'TRUE'")
        shielded = _first_block(gce, "shielded_instance_config")
        if shielded is None:
            errors.append(f"{address} missing shielded_instance_config")
        else:
            for field in (
                "enable_secure_boot",
                "enable_vtpm",
                "enable_integrity_monitoring",
            ):
                if shielded.get(field) is not True:
                    errors.append(f"{address} shielded_instance_config requires {field} = true")

        cluster_sa = gce.get("service_account")
        if isinstance(cluster_sa, str) and cluster_sa:
            expected = expected_sa_email or (
                f"{REQUIRED_SA_ACCOUNT_ID}@{expected_project}.iam.gserviceaccount.com"
                if expected_project
                else None
            )
            if expected is not None and cluster_sa != expected:
                errors.append(
                    f"{address} gce_cluster_config.service_account must equal the planned "
                    f"dedicated service account {expected!r} (got {cluster_sa!r})"
                )
            elif expected is None and not cluster_sa.startswith(
                f"{REQUIRED_SA_ACCOUNT_ID}@"
            ):
                errors.append(
                    f"{address} gce_cluster_config.service_account must be the dedicated "
                    f"benchmark service account"
                )
        else:
            if not (
                _nested_unknown(
                    change, ("cluster_config", "gce_cluster_config", "service_account")
                )
                or _config_references_sa(plan_doc, address, "service_account")
            ):
                errors.append(
                    f"{address} gce_cluster_config.service_account must reference the planned "
                    "dedicated service account"
                )

    software = _first_block(cluster_config, "software_config")
    if software is None:
        errors.append(f"{address} missing cluster_config.software_config")
    else:
        image_version = software.get("image_version")
        if image_version != REQUIRED_IMAGE_VERSION:
            errors.append(
                f"{address} software_config.image_version must be {REQUIRED_IMAGE_VERSION!r} "
                f"(got {image_version!r})"
            )
        props = software.get("override_properties")
        if not isinstance(props, Mapping) or str(
            props.get("dataproc:dataproc.logging.stackdriver.enable", "")
        ).lower() != "true":
            errors.append(
                f"{address} requires dataproc:dataproc.logging.stackdriver.enable = 'true'"
            )

    master = _first_block(cluster_config, "master_config")
    if master is None:
        errors.append(f"{address} missing cluster_config.master_config")
    else:
        if _as_int(master.get("num_instances")) != 1:
            errors.append(
                f"{address} master_config.num_instances must equal 1 "
                f"(got {master.get('num_instances')!r})"
            )
        _check_machine_type(address, "master_config", master.get("machine_type"), errors)
        _check_disk_config(address, "master_config", master, errors)

    worker = _first_block(cluster_config, "worker_config")
    primary_workers = 0
    if worker is None:
        errors.append(f"{address} missing cluster_config.worker_config")
    else:
        primary_raw = worker.get("num_instances", 0)
        primary = _as_int(primary_raw)
        if primary is None or primary < 0:
            errors.append(
                f"{address} worker_config.num_instances must be a non-negative integer "
                f"(got {primary_raw!r})"
            )
        else:
            primary_workers = primary
            if primary > MAX_PRIMARY_WORKERS:
                errors.append(
                    f"{address} primary worker_count {primary} exceeds maximum "
                    f"{MAX_PRIMARY_WORKERS}"
                )
        _check_machine_type(address, "worker_config", worker.get("machine_type"), errors)
        _check_disk_config(address, "worker_config", worker, errors)

    secondary_blocks: list[dict[str, Any]] = []
    for block_key in ("preemptible_worker_config", "secondary_worker_config"):
        secondary_blocks.extend(_blocks(cluster_config.get(block_key)))
    secondary_workers = 0
    for secondary in secondary_blocks:
        secondary_raw = secondary.get("num_instances", 0)
        count = _as_int(secondary_raw)
        if count is None or count < 0:
            errors.append(
                f"{address} secondary worker num_instances must be a non-negative integer "
                f"(got {secondary_raw!r})"
            )
            continue
        secondary_workers += count
        if count > 0:
            preemptibility = str(secondary.get("preemptibility", "")).upper()
            if preemptibility != "SPOT":
                errors.append(
                    f"{address} secondary workers require preemptibility = 'SPOT' "
                    f"(got {secondary.get('preemptibility')!r})"
                )
        if "machine_type" in secondary and secondary.get("machine_type") is not None:
            _check_machine_type(
                address, "secondary_worker_config", secondary.get("machine_type"), errors
            )
        if count > 0 or _first_block(secondary, "disk_config") is not None:
            _check_disk_config(address, "secondary_worker_config", secondary, errors)
    if secondary_workers > MAX_SPOT_WORKERS:
        errors.append(
            f"{address} spot_worker_count {secondary_workers} exceeds maximum "
            f"{MAX_SPOT_WORKERS}"
        )
    total_workers = primary_workers + secondary_workers
    if total_workers < 1:
        errors.append(f"{address} must provision at least one worker")
    if total_workers > MAX_TOTAL_WORKERS:
        errors.append(
            f"{address} total worker count {total_workers} (primary + secondary) exceeds "
            f"hard FinOps cap {MAX_TOTAL_WORKERS}"
        )

    lifecycle = _first_block(cluster_config, "lifecycle_config")
    if lifecycle is None:
        errors.append(
            f"{address} missing cluster_config.lifecycle_config (idle_delete_ttl and "
            "auto_delete_ttl/auto_delete_time required)"
        )
    else:
        idle_raw = lifecycle.get("idle_delete_ttl")
        idle_seconds = _parse_ttl_seconds(idle_raw)
        idle_valid_seconds: int | None = None
        if idle_seconds is None:
            errors.append(
                f"{address} idle_delete_ttl is missing or invalid (got {idle_raw!r})"
            )
        elif idle_seconds <= 0 or idle_seconds > MAX_IDLE_DELETE_TTL_SECONDS:
            errors.append(
                f"{address} idle_delete_ttl must be <= {MAX_IDLE_DELETE_TTL_SECONDS}s "
                f"(got {idle_raw!r})"
            )
        else:
            idle_valid_seconds = idle_seconds

        # Always validate an explicit auto_delete_ttl budget when present; never
        # short-circuit past the auto_delete_time validation below.
        auto_ttl_raw = lifecycle.get("auto_delete_ttl")
        if auto_ttl_raw is not None:
            auto_seconds = _parse_ttl_seconds(auto_ttl_raw)
            if auto_seconds is None:
                errors.append(
                    f"{address} auto_delete_ttl is invalid (got {auto_ttl_raw!r})"
                )
            elif auto_seconds <= 0 or auto_seconds > MAX_AUTO_DELETE_TTL_SECONDS:
                errors.append(
                    f"{address} auto_delete_ttl must be <= {MAX_AUTO_DELETE_TTL_SECONDS}s "
                    f"(got {auto_ttl_raw!r})"
                )
            elif idle_valid_seconds is not None and auto_seconds < idle_valid_seconds:
                errors.append(
                    f"{address} auto_delete_ttl ({auto_seconds}s) must be >= "
                    f"idle_delete_ttl ({idle_valid_seconds}s)"
                )

        # Always validate auto_delete_time whenever it is a known string.
        auto_time_raw = lifecycle.get("auto_delete_time")
        auto_time = _parse_rfc3339(auto_time_raw)
        auto_time_unknown = _nested_unknown(
            change, ("cluster_config", "lifecycle_config", "auto_delete_time")
        ) or _nested_unknown(change, ("cluster_config", "lifecycle_config", "auto_delete_ttl"))
        if auto_time is not None:
            plan_ts = _parse_rfc3339(plan_doc.get("timestamp"))
            if plan_ts is None:
                errors.append(
                    f"{address} auto_delete_time cannot be bounded because plan timestamp "
                    "is missing"
                )
            else:
                delta_seconds = (auto_time - plan_ts).total_seconds()
                if delta_seconds <= 0 or delta_seconds > MAX_AUTO_DELETE_TTL_SECONDS:
                    errors.append(
                        f"{address} auto_delete_time exceeds the "
                        f"{MAX_AUTO_DELETE_TTL_SECONDS}s hard auto-delete budget "
                        f"(delta={delta_seconds:.0f}s)"
                    )
                elif idle_valid_seconds is not None and delta_seconds < idle_valid_seconds:
                    errors.append(
                        f"{address} auto_delete_time delta ({delta_seconds:.0f}s) must be >= "
                        f"idle_delete_ttl ({idle_valid_seconds}s)"
                    )
        elif auto_time_raw is not None:
            errors.append(
                f"{address} auto_delete_time is not a valid RFC3339 timestamp "
                f"(got {auto_time_raw!r})"
            )
        elif auto_time_unknown:
            # Provider v8.9.0 accepts the hard deadline as auto_delete_time;
            # the config derives it as timeadd(timestamp(), var.auto_delete_ttl),
            # so it is unknown at plan time. Bound the explicit budget instead.
            budget_raw = _planned_value(plan_doc, "auto_delete_ttl")
            budget_seconds = _parse_ttl_seconds(budget_raw)
            if (
                budget_seconds is None
                or budget_seconds <= 0
                or budget_seconds > MAX_AUTO_DELETE_TTL_SECONDS
            ):
                errors.append(
                    f"{address} auto_delete_time is unknown and the planned "
                    f"auto_delete_ttl budget is missing or exceeds "
                    f"{MAX_AUTO_DELETE_TTL_SECONDS}s (got {budget_raw!r})"
                )
            elif idle_valid_seconds is not None and budget_seconds < idle_valid_seconds:
                errors.append(
                    f"{address} planned auto_delete_ttl budget ({budget_seconds}s) must be "
                    f">= idle_delete_ttl ({idle_valid_seconds}s)"
                )
        else:
            errors.append(
                f"{address} missing auto_delete_time (and not marked unknown); "
                f"no authoritative <= {MAX_AUTO_DELETE_TTL_SECONDS}s auto-delete bound"
            )
    return errors


def _check_machine_type(
    address: str, block_name: str, machine_type: Any, errors: list[str]
) -> None:
    if not isinstance(machine_type, str) or machine_type not in ALLOWED_MACHINE_TYPES:
        errors.append(
            f"{address} {block_name}.machine_type must be one of "
            f"{sorted(ALLOWED_MACHINE_TYPES)} (got {machine_type!r})"
        )


def evaluate_plan(plan_doc: Mapping[str, Any]) -> CheckResult:
    """Validate a parsed ``terraform show -json`` plan document."""
    if not isinstance(plan_doc, Mapping):
        raise PlanFormatError("plan document must be a JSON object")
    raw_changes = plan_doc.get("resource_changes")
    if not isinstance(raw_changes, Sequence) or isinstance(raw_changes, (str, bytes)):
        raise PlanFormatError("plan JSON missing resource_changes array")
    changes: list[Mapping[str, Any]] = []
    non_mapping_errors: list[str] = []
    for index, item in enumerate(raw_changes):
        if isinstance(item, Mapping):
            changes.append(item)
        else:
            non_mapping_errors.append(
                f"resource_changes[{index}] must be a JSON object "
                f"(got {type(item).__name__})"
            )
    if not changes:
        return CheckResult((("plan contains zero managed resource changes; refusing fail-closed"),), 0)

    errors: list[str] = list(non_mapping_errors)
    variables = plan_doc.get("variables")
    if not isinstance(variables, Mapping) or not variables:
        errors.append("plan JSON must include a non-empty variables mapping")
    by_type: dict[str, list[tuple[str, dict[str, Any], dict[str, Any]]]] = {}

    for item in changes:
        address = str(item.get("address", "<unknown-address>"))
        resource_type = str(item.get("type", ""))
        change = item.get("change")
        if not isinstance(change, Mapping):
            errors.append(f"{address} is missing a change object")
            change = {}
        actions_raw = change.get("actions")
        actions = (
            [str(action).lower() for action in actions_raw]
            if isinstance(actions_raw, Sequence)
            and not isinstance(actions_raw, (str, bytes, bytearray))
            else []
        )
        if not actions:
            errors.append(f"{address} has no planned actions")
        elif any(action in DESTRUCTIVE_ACTIONS for action in actions):
            errors.append(f"{address} has destructive actions {actions}")
        elif any(action not in ALLOWED_ACTIONS for action in actions):
            errors.append(
                f"{address} has unexpected actions {actions}; only create/no-op are allowed"
            )
        if resource_type not in ALLOWED_RESOURCE_TYPES:
            errors.append(
                f"{address} has resource type {resource_type!r} outside the isolated v1.1 allowlist"
            )
        after = change.get("after")
        after_map = dict(after) if isinstance(after, Mapping) else {}
        by_type.setdefault(resource_type, []).append((address, after_map, dict(change)))

        # Scan address, type, before/after for any shared/external resource touch.
        scanned: list[tuple[str, str]] = [
            ("address", address),
            ("type", resource_type),
            ("name", str(item.get("name", ""))),
        ]
        scanned.extend(_iter_strings(change.get("after"), "after"))
        scanned.extend(_iter_strings(change.get("before"), "before"))
        for field_path, value in scanned:
            if not value:
                continue
            for label, pattern in _FORBIDDEN_TOUCH_PATTERNS:
                if pattern.search(value):
                    errors.append(
                        f"{address} touches forbidden shared/external resource marker "
                        f"{label!r} at {field_path}={value!r}"
                    )
                    break

    # Also scan planned_values and configuration for forbidden markers so a
    # forged plan cannot hide shared/external touches outside resource_changes.
    for section_name in ("planned_values", "configuration"):
        for field_path, value in _iter_strings(
            plan_doc.get(section_name), section_name
        ):
            if not value:
                continue
            for label, pattern in _FORBIDDEN_TOUCH_PATTERNS:
                if pattern.search(value):
                    errors.append(
                        f"plan {section_name} touches forbidden shared/external resource "
                        f"marker {label!r} at {field_path}={value!r}"
                    )
                    break

    service_accounts = by_type.get("google_service_account", [])
    if len(service_accounts) != 1:
        errors.append(
            f"plan must contain exactly one google_service_account (found {len(service_accounts)})"
        )
    expected_project: str | None = None
    expected_sa_email: str | None = None
    for address, after, _ in service_accounts:
        if after.get("account_id") != REQUIRED_SA_ACCOUNT_ID:
            errors.append(
                f"{address} account_id must be {REQUIRED_SA_ACCOUNT_ID!r} "
                f"(got {after.get('account_id')!r})"
            )
        project = after.get("project")
        if not isinstance(project, str) or not project.strip():
            errors.append(f"{address} must define a non-empty project")
        elif expected_project is None:
            expected_project = project
        elif project != expected_project:
            errors.append(f"{address} project does not match other planned resources")
        email = after.get("email")
        if isinstance(email, str) and email:
            expected_sa_email = email
            if not email.startswith(f"{REQUIRED_SA_ACCOUNT_ID}@"):
                errors.append(f"{address} email must belong to {REQUIRED_SA_ACCOUNT_ID!r}")

    buckets = by_type.get("google_storage_bucket", [])
    bucket_name: str | None = None
    if len(buckets) != 1:
        errors.append(
            f"plan must contain exactly one isolated google_storage_bucket (found {len(buckets)})"
        )
    for address, after, change in buckets:
        bucket_errors, parsed_name = _validate_bucket(
            address, after, change, expected_project
        )
        errors.extend(bucket_errors)
        if parsed_name:
            bucket_name = parsed_name
            if expected_project is None:
                prefix = parsed_name[: -len(REQUIRED_BUCKET_SUFFIX)]
                if prefix:
                    expected_project = prefix

    bucket_iam = by_type.get("google_storage_bucket_iam_member", [])
    if len(bucket_iam) != 1:
        errors.append(
            "plan must contain exactly one bucket-scoped "
            f"google_storage_bucket_iam_member (found {len(bucket_iam)})"
        )
    for address, after, change in bucket_iam:
        errors.extend(
            _validate_iam_member(
                address,
                after,
                change,
                plan_doc,
                expected_project,
                expected_role="roles/storage.objectAdmin",
                bucket_name=bucket_name,
            )
        )

    project_iam = by_type.get("google_project_iam_member", [])
    if len(project_iam) != 1:
        errors.append(
            f"plan must contain exactly one least-privilege google_project_iam_member "
            f"(found {len(project_iam)})"
        )
    for address, after, change in project_iam:
        errors.extend(
            _validate_iam_member(
                address,
                after,
                change,
                plan_doc,
                expected_project,
                expected_role="roles/dataproc.worker",
                project_scoped=True,
            )
        )

    clusters = by_type.get("google_dataproc_cluster", [])
    if len(clusters) != 1:
        errors.append(
            f"plan must contain exactly one ephemeral google_dataproc_cluster "
            f"(found {len(clusters)})"
        )
    for address, after, change in clusters:
        errors.extend(
            _validate_cluster(
                address,
                after,
                change,
                plan_doc,
                expected_project,
                expected_sa_email,
                bucket_name=bucket_name,
            )
        )

    # Scan any role attribute in any resource for forbidden broad IAM roles.
    for resource_type, entries in by_type.items():
        for address, after, _ in entries:
            role = after.get("role")
            if isinstance(role, str) and role in FORBIDDEN_IAM_ROLES:
                if not any("forbidden project-wide IAM role" in err for err in errors):
                    errors.append(
                        f"{address} uses forbidden broad IAM role {role!r} "
                        f"(resource type {resource_type})"
                    )

    return CheckResult(tuple(dict.fromkeys(errors)), len(changes))


def check_plan_safety(plan_doc: Mapping[str, Any]) -> list[str]:
    """Return a list of safety errors for a plan document (empty when safe)."""
    return list(evaluate_plan(plan_doc).errors)


def load_plan(path: str) -> dict[str, Any]:
    if path == "-":
        return json.load(sys.stdin)
    return json.loads(Path(path).read_text(encoding="utf-8"))


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Fail-closed safety checker for v1.1 Dataproc Terraform plan JSON."
    )
    parser.add_argument(
        "plan_json",
        nargs="?",
        help="Path to `terraform show -json <plan>` output (use '-' for stdin).",
    )
    parser.add_argument(
        "--plan-json",
        dest="plan_json_opt",
        help="Path to `terraform show -json <plan>` output.",
    )
    args = parser.parse_args(argv)
    plan_path = args.plan_json_opt or args.plan_json
    if not plan_path:
        parser.error("provide a plan JSON path or '-' for stdin")
    try:
        plan_doc = load_plan(plan_path)
    except (OSError, json.JSONDecodeError, UnicodeDecodeError) as exc:
        print(f"FAIL: unable to read plan JSON: {exc}", file=sys.stderr)
        return 1
    try:
        result = evaluate_plan(plan_doc)
    except PlanFormatError as exc:
        print(f"FAIL: {exc}", file=sys.stderr)
        return 1
    if result.errors:
        print("FAIL: v1.1 Dataproc plan rejected by fail-closed safety checker:")
        for error in result.errors:
            print(f" - {error}")
        return 1
    print(
        "PASS: v1.1 Dataproc plan satisfies isolated-resource, least-privilege IAM, "
        f"label, TTL, worker-cap and bucket guards ({result.resource_count} resources)."
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
