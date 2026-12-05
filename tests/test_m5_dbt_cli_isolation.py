"""Isolated mandatory dbt CLI parse tests for the Week 7 CI dbt_cli lane.

Kept separate from tests/test_m5_slo_observability.py so CI environments that
install only cloud/jobs/week7/requirements.lock + pytest (without sqlglot or
dev-only test dependencies) can collect and run `@pytest.mark.dbt_cli`.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest

ROOT = Path(__file__).resolve().parents[1]
DBT_ROOT = ROOT / "dbt" / "dataforge"


def _resolve_dbt_cli_or_fail_or_skip(
    *,
    search_candidates: list[Path] | None = None,
    which_fn: Any = None,
) -> str:
    exe_name = "dbt.exe" if sys.platform == "win32" else "dbt"
    sub_dir = "Scripts" if sys.platform == "win32" else "bin"
    candidates = (
        search_candidates
        if search_candidates is not None
        else [
            DBT_ROOT / ".venv" / sub_dir / exe_name,
            Path(sys.executable).parent / exe_name,
        ]
    )
    finder = which_fn or shutil.which
    dbt_bin = next((str(p) for p in candidates if p.is_file()), finder("dbt") or "")
    if not dbt_bin:
        if os.environ.get("REQUIRE_DBT_CLI_TESTS") == "1":
            pytest.fail(
                "REQUIRE_DBT_CLI_TESTS=1 but dbt CLI is missing from designated dbtenv / PATH"
            )
        pytest.skip(
            "dbt CLI not installed in this standard pytest environment; "
            "enforced by 'DataForge Week 7 CI / dbt parse and immutable image build' "
            "with REQUIRE_DBT_CLI_TESTS=1"
        )
    return dbt_bin


def test_r3_dbt_cli_requirement_fails_loudly_when_enforced_and_missing(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setenv("REQUIRE_DBT_CLI_TESTS", "1")
    with pytest.raises(pytest.fail.Exception, match="REQUIRE_DBT_CLI_TESTS=1"):
        _resolve_dbt_cli_or_fail_or_skip(
            search_candidates=[tmp_path / "nonexistent_dbt"],
            which_fn=lambda _cmd: None,
        )


@pytest.mark.dbt_cli
def test_f1_hostile_var_dbt_cli_parse_isolation(tmp_path: Path) -> None:
    """Mandatory dbt CLI hostile parse test run by Week 7 CI 'dbt parse and immutable image build'."""
    dbt_bin = _resolve_dbt_cli_or_fail_or_skip()

    profiles_dir = tmp_path / "profiles"
    profiles_dir.mkdir()
    shutil.copyfile(DBT_ROOT / "profiles.example.yml", profiles_dir / "profiles.yml")
    target_path = tmp_path / "dbt_target"
    run_env = {
        **os.environ,
        "DBT_PROFILES_DIR": str(profiles_dir),
        "DBT_TARGET_PATH": str(target_path),
        "DBT_DATAFORGE_PROJECT_ID": "demo-project",
    }
    proc = subprocess.run(
        [
            dbt_bin,
            "parse",
            "--project-dir",
            str(DBT_ROOT),
            "--profiles-dir",
            str(profiles_dir),
            "--target-path",
            str(target_path),
            "--target",
            "dev",
            "--vars",
            '{"m5_soak_enabled": true}',
        ],
        env=run_env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stdout + "\n" + proc.stderr
    manifest = json.loads((target_path / "manifest.json").read_text(encoding="utf-8"))
    for node_id, node in manifest.get("nodes", {}).items():
        if "m5_soak" in node.get("tags", []):
            assert node["config"]["enabled"] is False, f"{node_id} leaked onto target=dev!"
    for src_id, src in manifest.get("sources", {}).items():
        if src.get("source_name") == "soak_dq":
            assert src["config"]["enabled"] is False, f"{src_id} leaked onto target=dev!"
