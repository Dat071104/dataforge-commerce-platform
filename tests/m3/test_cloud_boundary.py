"""Unit tests for M3 isolated target, schema-routing, and manifest boundary checks."""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml
from jinja2 import Environment
from jinja2.nativetypes import NativeEnvironment

from scripts.m3_preflight import (
    LEGACY_TARGETS,
    M3_DATASET,
    M3_MAX_BYTES_BILLED,
    M3_TARGET_NAME,
    PROTECTED_DATASETS,
    BoundaryViolationError,
    validate_destination_bucket,
    validate_destination_dataset,
    validate_manifest_boundary,
)

ROOT = Path(__file__).resolve().parents[2]
DBT_ROOT = ROOT / "dbt" / "dataforge"


def _render_profile(path: Path, env_values: dict[str, str] | None = None) -> dict:
    values = env_values or {}
    # Mirror dbt-core's exact parse order: YAML first, then Jinja NativeEnvironment per scalar.
    raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    env = NativeEnvironment()
    env.globals["env_var"] = lambda name, default="": values.get(name, default)

    def _eval(node: object) -> object:
        if isinstance(node, dict):
            return {k: _eval(v) for k, v in node.items()}
        if isinstance(node, list):
            return [_eval(v) for v in node]
        if isinstance(node, str) and ("{{" in node or "{%" in node):
            return env.from_string(node).render()
        return node

    return _eval(raw)


def test_profiles_example_defines_isolated_m3_dev_target() -> None:
    profiles = _render_profile(DBT_ROOT / "profiles.example.yml")
    outputs = profiles["dataforge"]["outputs"]
    m3_dev = outputs["m3_dev"]
    assert m3_dev["type"] == "bigquery"
    assert m3_dev["method"] == "oauth"
    assert m3_dev["dataset"] == M3_DATASET
    assert m3_dev["threads"] == 2
    assert m3_dev["maximum_bytes_billed"] == M3_MAX_BYTES_BILLED
    assert m3_dev["job_execution_timeout_seconds"] == 900
    assert outputs["dev"]["dataset"] != M3_DATASET


def test_generate_schema_name_forces_m3_dev_and_preserves_legacy() -> None:
    macro = (DBT_ROOT / "macros" / "generate_schema_name.sql").read_text(encoding="utf-8")
    env = Environment()
    m3_mod = env.from_string(macro).make_module(
        {"target": SimpleNamespace(name="m3_dev", schema="m3_dev")}
    )
    for custom in (None, "pii_safe", "restricted_pii", "dataforge_dq", "marts", "staging"):
        assert str(m3_mod.generate_schema_name(custom, None)).strip() == "m3_dev"

    legacy_mod = env.from_string(macro).make_module(
        {"target": SimpleNamespace(schema="dbt_local")}
    )
    assert str(legacy_mod.generate_schema_name("pii_safe", None)).strip() == "pii_safe"
    assert str(legacy_mod.generate_schema_name("restricted_pii", None)).strip() == "restricted_pii"
    assert str(legacy_mod.generate_schema_name("dataforge_dq", None)).strip() == "dataforge_dq"
    assert str(legacy_mod.generate_schema_name("custom", None)).strip() == "dbt_local_custom"


def test_dq_write_results_fails_closed_for_m3_dev_when_enabled() -> None:
    macro_text = (DBT_ROOT / "macros" / "dq_write_results.sql").read_text(encoding="utf-8")

    class _Exc(RuntimeError):
        pass

    class _DbtReturn(Exception):
        def __init__(self, value: object = "") -> None:
            self.value = value

    def _raise_compiler_error(msg: str) -> None:
        raise _Exc(msg)

    def _dbt_return(value: object = "") -> None:
        raise _DbtReturn(value)

    def _render(dq_flag: str, target_name: str, target_schema: str) -> str:
        env = Environment(extensions=["jinja2.ext.do"])
        module = env.from_string(macro_text).make_module(
            {
                "env_var": lambda name, default="": dq_flag if name == "DATAFORGE_DQ_RESULTS_ENABLED" else default,
                "target": SimpleNamespace(name=target_name, schema=target_schema, type="bigquery"),
                "execute": True,
                "exceptions": SimpleNamespace(raise_compiler_error=_raise_compiler_error),
                "run_query": lambda sql: None,
                "return": _dbt_return,
            }
        )
        try:
            return str(module.dq_write_run_results([]))
        except _DbtReturn as ret:
            return str(ret.value)

    assert _render("false", "m3_dev", "m3_dev").strip() == ""
    with pytest.raises(_Exc, match="m3_dev"):
        _render("true", "m3_dev", "m3_dev")


def test_dbt_project_m3_folders_do_not_inherit_week7_tags_or_view() -> None:
    project = yaml.safe_load((DBT_ROOT / "dbt_project.yml").read_text(encoding="utf-8"))
    models_cfg = project["models"]["dataforge"]
    assert "+tags" not in models_cfg["staging"]
    assert "+materialized" not in models_cfg["staging"]
    assert "+tags" not in models_cfg["intermediate"]
    assert "+materialized" not in models_cfg["intermediate"]
    assert "+tags" not in models_cfg["marts"]
    assert "+materialized" not in models_cfg["marts"]
    assert models_cfg["marts"]["core"]["+materialized"] == "table"
    assert "week7" not in models_cfg["marts"]["core"]["+tags"]
    assert "week7" not in models_cfg["staging"]["commerce"]["+tags"]


def test_destination_guards_block_protected_datasets_and_buckets() -> None:
    validate_destination_dataset("m3_dev")
    for ds in PROTECTED_DATASETS:
        with pytest.raises(BoundaryViolationError):
            validate_destination_dataset(ds)

    validate_destination_bucket("dataforge-m3-abc12345", "example-project-bronze")
    for bad_bucket in (
        "example-project-bronze",
        "example-project-tfstate-20261115",
        "example-project_cloudbuild",
        "unrelated-bucket",
    ):
        with pytest.raises(BoundaryViolationError):
            validate_destination_bucket(bad_bucket, "example-project-bronze")


def test_manifest_boundary_validator_rejects_leaks_and_wrong_targets() -> None:
    valid_manifest = {
        "metadata": {"target_name": M3_TARGET_NAME},
        "nodes": {
            "model.dataforge.dim_product": {
                "resource_type": "model",
                "schema": "m3_dev",
                "database": "p1",
                "tags": ["m3"],
                "config": {"enabled": True},
                "compiled_code": "SELECT 1",
            }
        },
        "exposures": {},
    }
    res = validate_manifest_boundary(
        valid_manifest, expected_target_name="m3_dev", expected_project="p1"
    )
    assert res["status"] == "PASS"

    # Rejects DQ enabled
    with pytest.raises(BoundaryViolationError, match="DATAFORGE_DQ_RESULTS_ENABLED"):
        validate_manifest_boundary(
            valid_manifest, expected_target_name="m3_dev", dq_results_enabled=True
        )

    # Rejects special schema escape
    for bad_schema in ("pii_safe", "restricted_pii", "dataforge_dq", "dbt_week7"):
        escaped = {
            "metadata": {"target_name": M3_TARGET_NAME},
            "nodes": {
                "model.dataforge.leak": {
                    "resource_type": "model",
                    "schema": bad_schema,
                    "database": "p1",
                    "tags": ["m3"],
                    "config": {"enabled": True},
                }
            },
        }
        with pytest.raises(BoundaryViolationError, match="destination schema"):
            validate_manifest_boundary(escaped, expected_target_name="m3_dev")

    # Rejects store_failures outside m3_dev
    bad_test = {
        "metadata": {"target_name": M3_TARGET_NAME},
        "nodes": {
            "test.dataforge.t1": {
                "resource_type": "test",
                "schema": "m3_dev",
                "database": "p1",
                "tags": ["m3"],
                "config": {"enabled": True, "store_failures": True, "schema": "dataforge_dq"},
            }
        },
    }
    with pytest.raises(BoundaryViolationError, match="store_failures"):
        validate_manifest_boundary(bad_test, expected_target_name="m3_dev")

    # Rejects external SQL DML/DDL
    bad_sql = {
        "metadata": {"target_name": M3_TARGET_NAME},
        "nodes": {
            "model.dataforge.bad_ddl": {
                "resource_type": "model",
                "schema": "m3_dev",
                "database": "p1",
                "tags": ["m3"],
                "config": {"enabled": True},
                "compiled_code": "INSERT INTO `p1.dataforge_dq.dq_results` VALUES ('x')",
            }
        },
    }
    with pytest.raises(BoundaryViolationError, match="outside m3_dev"):
        validate_manifest_boundary(bad_sql, expected_target_name="m3_dev")

    # Rejects legacy target with M3 nodes enabled
    for legacy_target in ("dev", "weather_dev", "prod_state"):
        assert legacy_target in LEGACY_TARGETS
        bad_legacy = {
            "metadata": {"target_name": legacy_target},
            "nodes": {
                "model.dataforge.dim_product": {
                    "resource_type": "model",
                    "schema": "dbt_week7",
                    "tags": ["m3"],
                    "config": {"enabled": True},
                }
            },
        }
        with pytest.raises(BoundaryViolationError, match="must not enable M3 nodes"):
            validate_manifest_boundary(bad_legacy, expected_target_name=legacy_target)
