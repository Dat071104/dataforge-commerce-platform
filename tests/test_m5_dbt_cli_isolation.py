"""Isolated mandatory dbt CLI parse tests for the Week 7 CI dbt_cli lane.

Kept separate from tests/test_m5_slo_observability.py so CI environments that
install only cloud/jobs/week7/requirements.lock + pytest (without sqlglot or
dev-only test dependencies) can collect and run `@pytest.mark.dbt_cli`.
"""

from __future__ import annotations

import json
import os
import re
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
    dbt_on_path = finder("dbt") or ""
    dbt_bin = dbt_on_path if dbt_on_path and Path(dbt_on_path).is_file() else next(
        (str(p) for p in candidates if p.is_file()), ""
    )
    if not dbt_bin:
        if os.environ.get("REQUIRE_DBT_CLI_TESTS") == "1":
            pytest.fail(
                "REQUIRE_DBT_CLI_TESTS=1 but dbt CLI is missing from designated dbtenv / PATH"
            )
        pytest.skip(
            "dbt CLI not installed in this standard pytest environment; "
            "enforced by 'DataForge Airflow & IaC CI / dbt parse and immutable image build' "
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


@pytest.mark.dbt_cli
def test_m5_soak_profile_debug_resolves_configuration_without_cloud_access(tmp_path: Path) -> None:
    """The shipped oauth profile parses fully before a deliberately offline connection failure."""
    dbt_bin = _resolve_dbt_cli_or_fail_or_skip()
    profile_dir = tmp_path / "profiles"
    profile_dir.mkdir()
    shutil.copyfile(DBT_ROOT / "profiles.soak.yml", profile_dir / "profiles.yml")
    target_path = tmp_path / "dbt_target"
    log_path = tmp_path / "dbt_logs"
    cloudsdk_dir = tmp_path / "empty_cloudsdk"
    cloudsdk_dir.mkdir()
    run_env = {
        **os.environ,
        "DBT_DATAFORGE_PROJECT_ID": "offline-soak-test-project",
        "DBT_DATAFORGE_LOCATION": "us-central1",
        "DBT_PROFILES_DIR": str(profile_dir),
        "DBT_TARGET_PATH": str(target_path),
        "DBT_LOG_PATH": str(log_path),
        "CLOUDSDK_CONFIG": str(cloudsdk_dir),
        "GCE_METADATA_HOST": "127.0.0.1",
    }
    run_env.pop("GOOGLE_APPLICATION_CREDENTIALS", None)
    proc = subprocess.run(
        [
            dbt_bin,
            "debug",
            "--project-dir",
            str(DBT_ROOT),
            "--profiles-dir",
            str(profile_dir),
            "--target",
            "soak",
        ],
        env=run_env,
        capture_output=True,
        text=True,
        check=False,
        timeout=60,
    )
    output = re.sub(r"\x1b\[[0-9;]*m", "", proc.stdout + "\n" + proc.stderr)
    assert "profiles.yml file [OK found and valid]" in output
    assert "dbt_project.yml file [OK found and valid]" in output
    assert "database: offline-soak-test-project" in output
    assert "schema: m_soak" in output
    assert "maximum_bytes_billed: 53687091200" in output
    assert "Could not find profile" not in output
    # The only expected failure is dbt's live BigQuery connection check; this test intentionally has no credentials.
    assert "Connection test: [ERROR]" in output
    assert proc.returncode != 0


def test_m5_soak_profile_is_shipped_in_airflow_image() -> None:
    dockerfile = (ROOT / "deploy" / "airflow_vm" / "m5_soak" / "Dockerfile.soak").read_text(
        encoding="utf-8"
    )
    profile = (DBT_ROOT / "profiles.soak.yml").read_text(encoding="utf-8")
    assert "dbt/dataforge/profiles.soak.yml /opt/dataforge/dbt/dataforge/profiles.yml" in dockerfile
    assert 'RUN test -s /opt/dataforge/dbt/dataforge/profiles.yml' in dockerfile
    assert "DATAFORGE_DBT_PROFILES_DIR" in dockerfile or "profiles.yml" in dockerfile
    assert "method: oauth" in profile
    assert "env_var('DBT_DATAFORGE_PROJECT_ID')" in profile
    assert "env_var('DBT_DATAFORGE_MAX_BYTES_BILLED', '53687091200') | int" in profile
    assert "53687091200" in profile
    assert "offline-soak-test-project" not in profile
    compose = (ROOT / "deploy" / "airflow_vm" / "m5_soak" / "compose.soak.yaml").read_text(encoding="utf-8")
    assert "DBT_DATAFORGE_PROJECT_ID: ${DATAFORGE_GCP_PROJECT_ID:-}" in compose
    assert "DBT_DATAFORGE_LOCATION:" in compose
