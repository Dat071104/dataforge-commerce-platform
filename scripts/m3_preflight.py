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


def _assert_read_only_query(
    node_id: str, sql_text: str, *, template: bool = False
) -> None:
    """Only a single understood BigQuery SELECT/WITH query may reach dbt."""
    try:
        import sqlglot
        from sqlglot import exp
        from sqlglot.errors import ErrorLevel
        from sqlglot.tokens import TokenType
    except ImportError as exc:
        raise BoundaryViolationError('SQL allowlist requires locked repository Python/sqlglot') from exc
    try:
        templated = template and ('{{' in sql_text or '{%' in sql_text)
        if templated:
            from jinja2 import Environment, TemplateSyntaxError
            from jinja2 import nodes as jinja_nodes
            allowed_calls = {
                'config', 'ref', 'source', 'var', 'is_incremental',
                'm3_surrogate_key', 'm3_unknown_key', 'm3_inferred_key',
                'm3_dedupe_qualify', 'm3_scd2_intervals', 'm3_incremental_date_filter',
                'm3_assert_scalar',
                'test_not_null', 'test_unique', 'test_relationships',
                'test_accepted_values',
            }
            try:
                template_tree = Environment().parse(sql_text)
            except TemplateSyntaxError as exc:
                raise ValueError('unsupported query template') from exc
            for call in template_tree.find_all(jinja_nodes.Call):
                if not isinstance(call.node, jinja_nodes.Name) or call.node.name not in allowed_calls:
                    raise ValueError('unapproved query-template call')
            for item in template_tree.find_all((jinja_nodes.Import, jinja_nodes.FromImport,
                                                jinja_nodes.Include, jinja_nodes.Extends,
                                                jinja_nodes.Assign,
                                                jinja_nodes.Macro, jinja_nodes.CallBlock)):
                raise ValueError('unapproved query-template construct')
            for block in template_tree.find_all(jinja_nodes.AssignBlock):
                if not isinstance(block.target, jinja_nodes.Name) or block.target.name != 'validation_sql':
                    raise ValueError('unapproved query capture')
            sql_text = re.sub(r'\{%\s*set\s+validation_sql\s*%\}.*?\{%\s*endset\s*%\}', ' ', sql_text, flags=re.S)
            sql_text = re.sub(r'\{\{\s*m3_assert_scalar\(validation_sql\)\s*\}\}', ' ', sql_text)
            sql_text = re.sub(r'\{#.*?#\}|\{%.*?%\}', ' ', sql_text, flags=re.S)
            sql_text = re.sub(r'\{\{\s*config\b.*?\}\}', ' ', sql_text, flags=re.S)
            sql_text = re.sub(
                r'\{\{\s*test_(?:not_null|unique|relationships|accepted_values)'
                r'\(\*\*_dbt_generic_test_kwargs\)\s*\}\}',
                'select 1', sql_text,
            )
            sql_text = re.sub(r'\{\{.*?\}\}', '__m3_expression__', sql_text, flags=re.S)
        tokens = sqlglot.Dialect.get_or_raise('bigquery').tokenize(sql_text)
        if not tokens or tokens[0].token_type not in (TokenType.SELECT, TokenType.WITH):
            raise ValueError('statement must start with SELECT or WITH')
        for index, token in enumerate(tokens):
            if token.token_type == TokenType.SEMICOLON and index != len(tokens) - 1:
                raise ValueError('multiple statements')
            if token.token_type not in (TokenType.STRING, TokenType.IDENTIFIER):
                if token.text.upper() in {
                    'INSERT', 'UPDATE', 'DELETE', 'MERGE', 'TRUNCATE', 'CREATE', 'DROP',
                    'ALTER', 'EXPORT', 'LOAD', 'CALL', 'EXECUTE', 'BEGIN', 'DECLARE', 'SET',
                    'INTO', 'COMMIT', 'ROLLBACK', 'GRANT', 'REVOKE',
                }:
                    raise ValueError('write or scripting keyword')
        if templated:
            # Only compilation can expand dbt expressions; the next mandatory pass
            # parses the resulting complete query, before the write lifecycle.
            return
        statements = sqlglot.parse(sql_text, read='bigquery', error_level=ErrorLevel.RAISE)
        if len(statements) != 1 or not isinstance(statements[0], exp.Query):
            raise ValueError('not an understood read-only query')
        if any(isinstance(node, exp.Command) for node in statements[0].walk()):
            raise ValueError('unrecognized SQL command')
        for node in statements[0].walk():
            if not isinstance(node, exp.Select):
                continue
            has_from = node.args.get('from_') is not None
            if node.args.get('where') is not None and not has_from:
                raise ValueError('SELECT with WHERE requires a FROM clause')
            if (
                node.args.get('group') is not None
                or node.args.get('having') is not None
                or node.args.get('qualify') is not None
            ) and not has_from:
                raise ValueError('SELECT with GROUP BY/HAVING/QUALIFY requires a FROM clause')
    except (ValueError, sqlglot.errors.SqlglotError) as exc:
        raise BoundaryViolationError(
            f'SQL in {node_id} is outside m3_dev read-only SELECT/WITH allowlist: {exc}'
        ) from exc


def validate_manifest_boundary(
    manifest: dict[str, Any],
    *,
    expected_target_name: str,
    expected_project: str | None = None,
    dq_results_enabled: bool = False,
    require_compiled: bool = False,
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
                header = config.get('sql_header')
                if header is not None and (not isinstance(header, str) or header.strip()):
                    raise BoundaryViolationError(f'unapproved sql_header in {node_id}')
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
            if node.get('resource_type') == 'operation':
                known_operations = {
                    'operation.dataforge.dataforge-on-run-start-0': '{{ m3_assert_isolated_target() }}',
                    'operation.dataforge.dataforge-on-run-end-0': '{{ dq_write_run_results(results) }}',
                }
                if node_id not in known_operations or node.get('raw_code') != known_operations[node_id]:
                    raise BoundaryViolationError(f'unapproved operation in {node_id}')
                compiled_operation = node.get('compiled_code') or ''
                if re.sub(r'/\*.*?\*/|--[^\n]*', '', compiled_operation, flags=re.S).strip():
                    raise BoundaryViolationError(f'unapproved compiled operation in {node_id}')
                continue
            if node.get('resource_type') not in ('model', 'snapshot', 'seed', 'test'):
                raise BoundaryViolationError(f'unapproved resource type in {node_id}')
            if require_compiled and node.get('resource_type') != 'seed':
                if not isinstance(node.get('compiled_code'), str) or not node['compiled_code'].strip():
                    raise BoundaryViolationError(f'missing compiled read-only query in {node_id}')
            for sql_field in ("compiled_code", "raw_code"):
                sql_text = node.get(sql_field)
                if isinstance(sql_text, str) and sql_text:
                    _assert_read_only_query(
                        node_id, sql_text, template=sql_field == 'raw_code'
                    )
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
