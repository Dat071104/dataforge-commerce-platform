"""Fail-closed M3 target boundary validator and cloud preflight checker."""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_TARGET_FILE = ROOT / "docs" / "cloud" / "target.json"
DEFAULT_MANIFEST_FILE = ROOT / "dbt" / "dataforge" / "target" / "manifest.json"

M3_TARGET_NAME = "m3_dev"
M3_DATASET = "m3_dev"
M3_MAX_BYTES_BILLED = 53687091200

PROTECTED_DATASETS = frozenset(
    {
        "dataforge_dq",
        "dbt_scd2_proof_history",
        "dbt_scd2_proof_input",
        "dbt_weather_mini3",
        "dbt_weather_mini3_full",
        "dbt_week7",
        "dbt_week7_full",
        "gold",
        "gold_weather_mini3",
        "gold_week7",
        "ops",
        "pii_safe",
        "restricted_pii",
        "silver",
        "staging",
        "weather_mini3",
    }
)
LEGACY_TARGETS = frozenset(
    {
        "offline",
        "prod_state",
        "dev",
        "full",
        "weather_dev",
        "w9_ci",
        "weather_prod",
        "weather_full",
        "scd2_proof",
    }
)
_SQL_QUALIFIED_DATASET_RE = re.compile(
    r"(?:create\s+(?:or\s+replace\s+)?(?:table|view)|insert\s+into|merge\s+into|"
    r"delete\s+from|update\s+|truncate\s+table)\s+"
    r"[`\"]?(?:[A-Za-z0-9_-]+)[`\"]?\."
    r"[`\"]?([A-Za-z_][A-Za-z0-9_]*)[`\"]?\.",
    re.IGNORECASE,
)


class BoundaryViolationError(RuntimeError):
    """Raised when a dbt manifest or cloud target violates M3 isolation."""


def validate_destination_dataset(dataset: str, *, allow_protected: bool = False) -> None:
    """Ensure an M3 write destination is strictly m3_dev and never a protected dataset."""
    normalized = dataset.strip()
    if not normalized:
        raise BoundaryViolationError("destination dataset must not be empty")
    if not allow_protected and normalized in PROTECTED_DATASETS:
        raise BoundaryViolationError(
            f"refusing to write to protected retained dataset: {normalized}"
        )
    if normalized != M3_DATASET:
        raise BoundaryViolationError(
            f"M3 destination dataset must be '{M3_DATASET}', got '{normalized}'"
        )


def validate_destination_bucket(bucket_name: str, target_bronze_bucket: str) -> None:
    """Ensure an M3 upload target is not a protected bronze/tfstate/cloudbuild bucket."""
    cleaned = bucket_name.strip()
    if not cleaned:
        raise BoundaryViolationError("destination bucket must not be empty")
    if cleaned == target_bronze_bucket:
        raise BoundaryViolationError(
            f"refusing to write to protected bronze bucket: {cleaned}"
        )
    if cleaned.endswith("_cloudbuild") or "-tfstate-" in cleaned or cleaned.endswith("-bronze"):
        raise BoundaryViolationError(
            f"refusing to write to protected bucket pattern: {cleaned}"
        )
    if not cleaned.startswith("dataforge-m3-"):
        raise BoundaryViolationError(
            f"M3 bucket must use isolated prefix 'dataforge-m3-*', got '{cleaned}'"
        )


def _node_enabled(node: dict[str, Any]) -> bool:
    config = node.get("config")
    if isinstance(config, dict) and "enabled" in config:
        return bool(config["enabled"])
    return True


def _assert_no_external_sql_writes(
    node_id: str, sql_text: str, expected_project: str | None = None
) -> None:
    pattern = re.compile(
        r"\b(?:create\s+(?:or\s+replace\s+)?(?:table|view|schema)|"
        r"insert\s+(?:into\s+)?|merge\s+(?:into\s+)?|delete\s+from\s+|"
        r"update\s+|truncate\s+table\s+|drop\s+(?:table|view|schema)\s+|"
        r"alter\s+(?:table|view|schema)\s+)\s*([`\w.\-]+)", re.I
    )
    for match in pattern.finditer(sql_text):
        parts = match.group(1).replace('`', '').split('.')
        target_schema = parts[-2] if len(parts) >= 2 else ''
        if (target_schema != M3_DATASET or len(parts) not in (2, 3)
                or (len(parts) == 3 and expected_project and parts[0] != expected_project)):
            raise BoundaryViolationError(
                f"compiled DDL/DML in {node_id} writes outside {M3_DATASET}: {target_schema}"
            )


def validate_manifest_boundary(
    manifest: dict[str, Any],
    *,
    expected_target_name: str,
    expected_project: str | None = None,
    dq_results_enabled: bool = False,
) -> dict[str, Any]:
    """Validate dbt manifest target isolation, schemas, hooks, and store_failures."""
    metadata = manifest.get("metadata")
    if not isinstance(metadata, dict):
        raise BoundaryViolationError("manifest missing metadata block")
    nodes = manifest.get("nodes")
    if not isinstance(nodes, dict):
        raise BoundaryViolationError("manifest missing nodes mapping")

    raw_target_name = metadata.get("target_name")
    if raw_target_name is not None and str(raw_target_name) != expected_target_name:
        raise BoundaryViolationError(
            f"manifest target_name '{raw_target_name}' != expected '{expected_target_name}'"
        )
    target_name = str(raw_target_name or expected_target_name)
    if expected_target_name == M3_TARGET_NAME:
        op_node = next(
            (n for n in nodes.values() if isinstance(n, dict) and n.get("resource_type") == "operation"),
            None,
        )
        if isinstance(op_node, dict) and str(op_node.get("schema") or "") != M3_DATASET:
            raise BoundaryViolationError(
                f"manifest default operation schema '{op_node.get('schema')}' != '{M3_DATASET}'"
            )

    enabled_nodes: list[str] = []
    enabled_m3_nodes: list[str] = []
    for node_id, node in nodes.items():
        if not isinstance(node, dict) or not _node_enabled(node):
            continue
        enabled_nodes.append(node_id)
        tags = set(node.get("tags") or [])
        if "m3" in tags:
            enabled_m3_nodes.append(node_id)

        if expected_target_name == M3_TARGET_NAME:
            if dq_results_enabled:
                raise BoundaryViolationError(
                    "DATAFORGE_DQ_RESULTS_ENABLED must be false when targeting m3_dev"
                )
            schema = str(node.get("schema") or "")
            if schema != M3_DATASET:
                raise BoundaryViolationError(
                    f"enabled node {node_id} has destination schema '{schema}' != '{M3_DATASET}'"
                )
            database = str(node.get("database") or "")
            if expected_project and database != expected_project:
                raise BoundaryViolationError(
                    f"enabled node {node_id} targets project '{database}' != '{expected_project}'"
                )
            config = node.get("config") or {}
            if isinstance(config, dict):
                for hook_key in ('pre-hook', 'post-hook', 'pre_hook', 'post_hook'):
                    for hook in config.get(hook_key) or []:
                        text = hook.get('sql', '') if isinstance(hook, dict) else str(hook)
                        # M3 has no approved model hooks. Reject opaque macro calls too.
                        if text.strip():
                            raise BoundaryViolationError(f'unapproved hook in {node_id}: {hook_key}')
                cfg_schema = config.get("schema")
                if cfg_schema is not None and str(cfg_schema) != M3_DATASET:
                    # Wait: in dbt, custom config.schema is transformed by generate_schema_name into node.schema.
                    # Reject explicit protected config.schema on M3 tests/models unless node.schema was forced to m3_dev;
                    # for store_failures tests, also enforce no external config.schema override.
                    if node.get("resource_type") == "test" and config.get("store_failures"):
                        raise BoundaryViolationError(
                            f"store_failures test {node_id} declares external config.schema '{cfg_schema}'"
                        )
            for sql_field in ("compiled_code", "raw_code"):
                sql_text = node.get(sql_field)
                if isinstance(sql_text, str) and sql_text:
                    _assert_no_external_sql_writes(node_id, sql_text, expected_project)
        elif expected_target_name in LEGACY_TARGETS:
            if enabled_m3_nodes:
                raise BoundaryViolationError(
                    f"legacy target '{expected_target_name}' must not enable M3 nodes: {enabled_m3_nodes}"
                )

    exposures = manifest.get("exposures") or {}
    if expected_target_name == M3_TARGET_NAME and isinstance(exposures, dict):
        for exp_id, exp in exposures.items():
            if isinstance(exp, dict) and _node_enabled(exp):
                for dep in exp.get("depends_on", {}).get("nodes", []):
                    dep_node = nodes.get(dep)
                    if isinstance(dep_node, dict) and not _node_enabled(dep_node):
                        raise BoundaryViolationError(
                            f"enabled exposure {exp_id} depends on disabled node {dep}"
                        )

    return {
        "status": "PASS",
        "target_name": target_name,
        "enabled_nodes": len(enabled_nodes),
        "enabled_m3_nodes": len(enabled_m3_nodes),
    }


def load_target_config(path: Path = DEFAULT_TARGET_FILE) -> dict[str, Any]:
    data = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(data, dict) or not data.get("project_id") or not data.get("region"):
        raise BoundaryViolationError("target.json is invalid")
    return data


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", type=Path, default=DEFAULT_MANIFEST_FILE)
    parser.add_argument("--target-file", type=Path, default=DEFAULT_TARGET_FILE)
    parser.add_argument("--expected-target", default=M3_TARGET_NAME)
    parser.add_argument("--expected-project")
    parser.add_argument("--output", type=Path)
    args = parser.parse_args(argv)

    try:
        target_cfg = load_target_config(args.target_file)
        expected_project = args.expected_project or str(target_cfg["project_id"])
        manifest = json.loads(args.manifest.read_text(encoding="utf-8"))
        dq_enabled = os.environ.get("DATAFORGE_DQ_RESULTS_ENABLED", "false").lower() == "true"
        result = validate_manifest_boundary(
            manifest,
            expected_target_name=args.expected_target,
            expected_project=expected_project if args.expected_target == M3_TARGET_NAME else None,
            dq_results_enabled=dq_enabled,
        )
    except (OSError, json.JSONDecodeError, BoundaryViolationError) as exc:
        print(f"M3_PREFLIGHT_STATUS=FAIL reason={exc}", file=sys.stderr)
        return 1

    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    print("M3_PREFLIGHT_STATUS=" + json.dumps(result, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
