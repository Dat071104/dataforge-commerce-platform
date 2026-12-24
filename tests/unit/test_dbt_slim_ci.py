"""Unit tests for state-aware dbt Slim CI command planning, parsing, and fail-closed guards."""

from __future__ import annotations

import json
import types
from pathlib import Path
from typing import Any

import pytest

from scripts import dbt_slim_ci


def _make_state_dir(tmp_path: Path) -> Path:
    state_dir = tmp_path / "base_state"
    state_dir.mkdir(parents=True)
    (state_dir / "manifest.json").write_text('{"nodes": {}}', encoding="utf-8")
    return state_dir


def test_build_dbt_command_list_and_build_modes(tmp_path: Path) -> None:
    state_dir = _make_state_dir(tmp_path)
    project_dir = tmp_path / "dbt_project"
    profiles_dir = tmp_path / "profiles"

    list_cmd = dbt_slim_ci.build_dbt_command(
        dbt_bin="dbt",
        mode="list",
        project_dir=project_dir,
        target="lakehouse_offline",
        state_dir=state_dir,
        profiles_dir=profiles_dir,
    )
    assert list_cmd[:2] == ["dbt", "ls"]
    assert "--select" in list_cmd
    assert list_cmd[list_cmd.index("--select") + 1] == "state:modified+"
    assert "--state" in list_cmd
    assert "--defer" not in list_cmd
    assert "--output" in list_cmd
    assert "json" in list_cmd

    build_cmd = dbt_slim_ci.build_dbt_command(
        dbt_bin="dbt",
        mode="build",
        project_dir=project_dir,
        target="lakehouse",
        state_dir=state_dir,
        profiles_dir=profiles_dir,
        favor_state=True,
    )
    assert build_cmd[:2] == ["dbt", "build"]
    assert "--defer" in build_cmd
    assert "--favor-state" in build_cmd
    assert "--state" in build_cmd
    assert "--output" not in build_cmd


def test_parse_selected_nodes_ignores_warnings_and_extracts_json_lines() -> None:
    raw_stdout = "\n".join(
        [
            "11:46:34  Running with dbt=1.11.17",
            "11:46:37  [WARNING][PropertyMovedToConfigDeprecation]: Deprecated functionality",
            '{"name": "stg_lakehouse__dim_customer_scd2", "resource_type": "model", "unique_id": "model.dataforge.stg_lakehouse__dim_customer_scd2"}',
            '{"name": "dim_customer", "resource_type": "model", "unique_id": "model.dataforge.dim_customer"}',
            '{"name": "assert_lakehouse_dim_customer_scd2_integrity", "resource_type": "test", "unique_id": "test.dataforge.assert_lakehouse_dim_customer_scd2_integrity"}',
            "not json {broken",
        ]
    )

    nodes = dbt_slim_ci.parse_selected_nodes(raw_stdout)

    assert [node["unique_id"] for node in nodes] == [
        "model.dataforge.stg_lakehouse__dim_customer_scd2",
        "model.dataforge.dim_customer",
        "test.dataforge.assert_lakehouse_dim_customer_scd2_integrity",
    ]
    assert nodes[1]["resource_type"] == "model"
    assert nodes[2]["resource_type"] == "test"


def test_run_slim_ci_list_mode_invokes_dbt_and_parses_modified_selection(tmp_path: Path) -> None:
    state_dir = _make_state_dir(tmp_path)
    captured: dict[str, Any] = {}

    def fake_runner(cmd: list[str], **kwargs: Any) -> Any:
        captured["cmd"] = cmd
        captured["env"] = kwargs["env"]
        stdout = "\n".join(
            [
                json.dumps(
                    {
                        "unique_id": "model.dataforge.stg_lakehouse__dim_customer_scd2",
                        "name": "stg_lakehouse__dim_customer_scd2",
                        "resource_type": "model",
                    }
                ),
                json.dumps(
                    {
                        "unique_id": "model.dataforge.dim_customer",
                        "name": "dim_customer",
                        "resource_type": "model",
                    }
                ),
            ]
        )
        return types.SimpleNamespace(returncode=0, stdout=stdout, stderr="")

    receipt, rc = dbt_slim_ci.run_slim_ci(
        mode="list",
        target="lakehouse_offline",
        state_dir=state_dir,
        dbt_bin="dbt",
        max_bytes_billed=1073741824,
        runner=fake_runner,
    )

    assert rc == 0
    assert receipt["passed"] is True
    assert receipt["selected_count"] == 2
    assert receipt["selected_unique_ids"] == [
        "model.dataforge.stg_lakehouse__dim_customer_scd2",
        "model.dataforge.dim_customer",
    ]
    assert captured["env"]["DBT_DATAFORGE_MAX_BYTES_BILLED"] == "1073741824"


def test_run_slim_ci_build_dry_run_plans_defer_without_executing(tmp_path: Path) -> None:
    state_dir = _make_state_dir(tmp_path)
    called = False

    def fail_if_called(*_args: Any, **_kwargs: Any) -> Any:
        nonlocal called
        called = True
        raise AssertionError("dry-run must not invoke dbt subprocess")

    receipt, rc = dbt_slim_ci.run_slim_ci(
        mode="build",
        target="lakehouse",
        state_dir=state_dir,
        dbt_bin="dbt",
        max_bytes_billed=1073741824,
        dry_run=True,
        runner=fail_if_called,
    )

    assert rc == 0
    assert not called
    assert receipt["passed"] is True
    assert receipt["dry_run"] is True
    assert "--defer" in receipt["command"]
    assert "--state" in receipt["command"]


def test_run_slim_ci_fails_closed_on_missing_manifest_and_unsafe_live_build(
    tmp_path: Path,
) -> None:
    empty_state = tmp_path / "empty"
    empty_state.mkdir()

    with pytest.raises(ValueError, match="Baseline dbt manifest not found"):
        dbt_slim_ci.run_slim_ci(
            mode="list",
            target="lakehouse_offline",
            state_dir=empty_state,
        )

    valid_state = _make_state_dir(tmp_path)
    with pytest.raises(ValueError, match="requires a live BigQuery target"):
        dbt_slim_ci.run_slim_ci(
            mode="build",
            target="lakehouse_offline",
            state_dir=valid_state,
            base_env={"DBT_DATAFORGE_PROJECT_ID": "sample-project"},
        )

    with pytest.raises(ValueError, match="requires --project-id"):
        dbt_slim_ci.run_slim_ci(
            mode="build",
            target="lakehouse",
            state_dir=valid_state,
            base_env={},
        )

    with pytest.raises(ValueError, match="10 GiB cap"):
        dbt_slim_ci.validate_max_bytes_billed(100 * 1024**3)
