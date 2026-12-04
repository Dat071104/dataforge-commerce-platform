#!/usr/bin/env python3
"""Verify M5 Terraform plan JSON satisfies R1-R3 staging and anti-destruction guards."""

from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path
from typing import Any

_DIGEST_RE = re.compile(
    r"^us-central1-docker\.pkg\.dev/[a-z0-9-]+/dataforge-m5-[a-z0-9]{8}/[a-z0-9-]+@sha256:([0-9a-f]{64})$"
)

_PROTECTED_DESTROY_PREFIXES = (
    "google_compute_disk.soak_data",
    "google_bigquery_dataset.soak",
)

_STAGE_B_FORBIDDEN_TYPES = frozenset(
    {
        "google_compute_instance",
        "google_compute_disk",
        "google_compute_network",
        "google_compute_subnetwork",
        "google_compute_router",
        "google_compute_router_nat",
        "google_compute_firewall",
        "google_compute_resource_policy",
        "google_cloud_run_v2_job",
        "google_logging_metric",
        "google_monitoring_alert_policy",
        "google_monitoring_dashboard",
        "google_billing_budget",
    }
)


def is_placeholder_digest(image_ref: Any) -> bool:
    """Return True if an image reference is missing, invalid, or uses an all-same-hex digest."""
    if not isinstance(image_ref, str):
        return True
    match = _DIGEST_RE.fullmatch(image_ref.strip())
    if match is None:
        return True
    hex_part = match.group(1)
    return len(set(hex_part)) <= 1


def check_plan_safety(plan_doc: dict[str, Any], *, stage: str | None = None) -> list[str]:
    """Return a list of invariant violations found in a Terraform plan JSON object."""
    violations: list[str] = []
    changes = plan_doc.get("resource_changes", [])
    if not isinstance(changes, list):
        return ["plan JSON resource_changes is not a list"]

    for item in changes:
        if not isinstance(item, dict):
            continue
        address = str(item.get("address", ""))
        res_type = str(item.get("type", ""))
        change = item.get("change") or {}
        actions = list(change.get("actions") or [])
        after = change.get("after") or {}

        if "delete" in actions and any(
            address.startswith(prefix) for prefix in _PROTECTED_DESTROY_PREFIXES
        ):
            violations.append(
                f"protected data resource {address} cannot be deleted/replaced (actions={actions})"
            )

        if "no-op" in actions or actions == ["delete"]:
            continue

        if res_type == "google_compute_instance" and address.startswith(
            "google_compute_instance.soak_airflow"
        ):
            metadata = after.get("metadata") if isinstance(after, dict) else None
            img = metadata.get("dataforge-airflow-image") if isinstance(metadata, dict) else None
            if is_placeholder_digest(img):
                violations.append(
                    f"{address} carries missing or placeholder dataforge-airflow-image: {img!r}"
                )
            if stage in {"b", "c"} and isinstance(after, dict):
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

        if stage in {"b", "c"}:
            if res_type == "google_compute_resource_policy":
                violations.append(f"stage {stage} forbids schedule resource {address}")
            if res_type == "google_billing_budget":
                violations.append(f"stage {stage} forbids budget resource {address}")
            if res_type == "google_monitoring_alert_policy" and isinstance(after, dict):
                if after.get("enabled") is True:
                    violations.append(
                        f"stage {stage} requires alert policy {address} enabled=false"
                    )

        if stage == "b" and res_type in _STAGE_B_FORBIDDEN_TYPES:
            violations.append(f"stage b forbids non-foundation resource {address} ({res_type})")

    return violations


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("plan_json", type=Path, help="Path to terraform show -json output")
    parser.add_argument(
        "--stage",
        choices=["b", "c", "d"],
        default=None,
        help="Optional staged envelope rules to enforce alongside R2/R3 checks.",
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
