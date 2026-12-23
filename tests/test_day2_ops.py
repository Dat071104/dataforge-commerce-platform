"""Offline tests for the Day-2 operations runbook, CLI, and Makefile targets."""

from __future__ import annotations

import json
import os
import re
import subprocess
import sys
from datetime import date, timedelta
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml
from jinja2.nativetypes import NativeEnvironment

import scripts.day2_ops as day2_ops

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts" / "day2_ops.py"
RUNBOOK = ROOT / "docs" / "ops" / "day2_runbook.md"
MAKEFILE = ROOT / "Makefile"
ORIGINAL_TARGETS = ("install", "test", "lint", "up", "down", "demo")
NEW_TARGETS = ("contract-check", "backfill", "replay-late-facts", "incident-triage")

INLINE_LINK_RE = re.compile(r"!?\[[^\]]*\]\(([^)\s]+)\)")


def run_cli(*args: str, env: dict[str, str] | None = None) -> subprocess.CompletedProcess[str]:
    merged = os.environ.copy()
    merged.pop("DATAFORGE_ALLOW_LIVE_OPS", None)
    merged.pop("GCP_PROJECT_ID", None)
    merged["PYTHONDONTWRITEBYTECODE"] = "1"
    if env:
        merged.update(env)
    return subprocess.run(
        [sys.executable, str(SCRIPT), *args],
        cwd=ROOT,
        env=merged,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        check=False,
    )


def _case_exact_exists(path: Path) -> bool:
    if not path.is_absolute():
        return False
    current = Path(path.anchor)
    parts = path.parts[1:] if path.anchor else path.parts
    try:
        for part in parts:
            if part in ("", "."):
                continue
            if part not in os.listdir(current):
                return False
            current = current / part
    except OSError:
        return False
    return current.exists()


def test_makefile_declares_day2_targets_and_preserves_existing_targets() -> None:
    text = MAKEFILE.read_text(encoding="utf-8")
    targets = set(re.findall(r"^([A-Za-z0-9_.-]+):", text, re.M))
    for target in (*ORIGINAL_TARGETS, *NEW_TARGETS):
        assert target in targets, target
    phony_lines = re.findall(r"^\.PHONY:(.+)$", text, re.M)
    phony = {item for line in phony_lines for item in line.split()}
    for target in (*ORIGINAL_TARGETS, *NEW_TARGETS):
        assert target in phony, target
    for target in ORIGINAL_TARGETS:
        match = re.search(rf"^{re.escape(target)}:\n\t(.+)$", text, re.M)
        assert match, target
    for target in NEW_TARGETS:
        match = re.search(rf"^{re.escape(target)}:\n\t(.+)$", text, re.M)
        assert match, target
        assert "scripts/day2_ops.py" in match.group(1)
    assert "PYTHON ?= python" in text
    assert "DRY_RUN ?= 1" in text
    assert "MAX_BYTES_BILLED ?= 1073741824" in text
    assert "LOOKBACK_HOURS ?= 24" in text
    assert "DBT_TARGET ?= m3_dev" in text
    assert "PROFILES_DIR ?=" in text
    assert "DBT_BIN ?=" in text
    assert "$(if $(filter 1,$(SKIP_VERIFY)),--skip-verify,)" in text


def test_contract_check_passes_offline() -> None:
    proc = run_cli("contract-check")
    assert proc.returncode == 0, proc.stderr
    payload = json.loads(proc.stdout)
    expected = len(list((ROOT / "contracts").rglob("*.yaml")))
    assert payload["command"] == "contract-check"
    assert payload["status"] == "PASS"
    assert payload["contracts_checked"] == expected
    assert payload["errors"] == []
    assert payload["pii_guard"] in {"skipped_no_manifest", "pass"}


def test_backfill_three_days_is_one_chunk() -> None:
    proc = run_cli(
        "backfill",
        "--start",
        "2026-01-01",
        "--end",
        "2026-01-03",
        "--dry-run",
    )
    assert proc.returncode == 0, proc.stderr
    plan = json.loads(proc.stdout)
    assert plan["mode"] == "dry_run"
    assert plan["strategy"] == "insert_overwrite"
    assert plan["chunk_count"] == 1
    assert len(plan["chunks"]) == 1
    chunk = plan["chunks"][0]
    assert chunk["start"] == "2026-01-01"
    assert chunk["end"] == "2026-01-03"
    assert chunk["inclusive_days"] == 3
    assert chunk["strategy"] == "insert_overwrite"
    assert chunk["finops_flag"] == "--maximum_bytes_billed=1073741824"
    assert chunk["dbt_vars"] == {
        "late_arrival_backfill_dates": "2026-01-01,2026-01-02,2026-01-03"
    }
    assert "late_arrival_backfill_dates" in chunk["dbt_command"]
    assert "2026-01-01,2026-01-02,2026-01-03" in chunk["dbt_command"]
    assert "--maximum_bytes_billed=1073741824" in proc.stdout


def test_backfill_thirty_days_is_five_chunks() -> None:
    proc = run_cli(
        "backfill",
        "--start",
        "2026-01-01",
        "--end",
        "2026-01-30",
        "--dry-run",
    )
    assert proc.returncode == 0, proc.stderr
    plan = json.loads(proc.stdout)
    assert plan["chunk_count"] == 5
    assert [chunk["inclusive_days"] for chunk in plan["chunks"]] == [7, 7, 7, 7, 2]
    expected_windows = [
        ("2026-01-01", "2026-01-07"),
        ("2026-01-08", "2026-01-14"),
        ("2026-01-15", "2026-01-21"),
        ("2026-01-22", "2026-01-28"),
        ("2026-01-29", "2026-01-30"),
    ]
    assert [(chunk["start"], chunk["end"]) for chunk in plan["chunks"]] == expected_windows
    expected_vars = [
        "2026-01-01,2026-01-02,2026-01-03,2026-01-04,2026-01-05,2026-01-06,2026-01-07",
        "2026-01-08,2026-01-09,2026-01-10,2026-01-11,2026-01-12,2026-01-13,2026-01-14",
        "2026-01-15,2026-01-16,2026-01-17,2026-01-18,2026-01-19,2026-01-20,2026-01-21",
        "2026-01-22,2026-01-23,2026-01-24,2026-01-25,2026-01-26,2026-01-27,2026-01-28",
        "2026-01-29,2026-01-30",
    ]
    assert [
        chunk["dbt_vars"]["late_arrival_backfill_dates"] for chunk in plan["chunks"]
    ] == expected_vars
    for chunk, expected_dates in zip(plan["chunks"], expected_vars):
        assert expected_dates in chunk["dbt_command"]
        assert "backfill_start" not in chunk["dbt_command"]
        assert "backfill_end" not in chunk["dbt_command"]


@pytest.mark.parametrize(
    ("start", "end"),
    [
        ("2026-01-10", "2026-01-01"),
        ("2026-13-01", "2026-12-02"),
        ("not-a-date", "2026-01-01"),
    ],
)
def test_backfill_invalid_dates_rejected(start: str, end: str) -> None:
    proc = run_cli("backfill", "--start", start, "--end", end, "--dry-run")
    assert proc.returncode != 0
    assert "ERROR:" in proc.stderr


@pytest.mark.parametrize("bad_budget", ["0", "-1", "10737418241"])
def test_backfill_rejects_out_of_bounds_budget(bad_budget: str) -> None:
    proc = run_cli(
        "backfill",
        "--start",
        "2026-01-01",
        "--end",
        "2026-01-03",
        "--max-bytes-billed",
        bad_budget,
        "--dry-run",
    )
    assert proc.returncode != 0


@pytest.mark.parametrize("chunk_days", ["0", "15"])
def test_backfill_rejects_invalid_chunk_days(chunk_days: str) -> None:
    proc = run_cli(
        "backfill",
        "--start",
        "2026-01-01",
        "--end",
        "2026-01-03",
        "--chunk-days",
        chunk_days,
        "--dry-run",
    )
    assert proc.returncode != 0


def test_backfill_live_mode_without_authorization_is_refused() -> None:
    proc = run_cli("backfill", "--start", "2026-01-01", "--end", "2026-01-03")
    assert proc.returncode != 0
    assert "live mode refused" in proc.stderr


def test_replay_late_facts_deduplicates_and_sorts_dates() -> None:
    proc = run_cli(
        "replay-late-facts",
        "--dates",
        "2026-01-03,2026-01-01,2026-01-03",
        "--dry-run",
    )
    assert proc.returncode == 0, proc.stderr
    plan = json.loads(proc.stdout)
    assert plan["mode"] == "dry_run"
    assert plan["model"] == "fct_order_lifecycle_daily"
    assert plan["strategy"] == "insert_overwrite"
    assert plan["dates"] == ["2026-01-01", "2026-01-03"]
    assert plan["date_count"] == 2
    assert plan["duplicates_removed"] == 1
    assert plan["dbt_vars"]["late_arrival_backfill_dates"] == "2026-01-01,2026-01-03"
    assert "verify_financial_controls.py" in " ".join(plan["post_replay_check"])
    assert "--maximum_bytes_billed=1073741824" in proc.stdout


@pytest.mark.parametrize(
    "bad_dates",
    ["", "2026-02-30", "2026-1-1", "2026-01-01,,2026-01-02", "tomorrow"],
)
def test_replay_late_facts_rejects_bad_dates(bad_dates: str) -> None:
    proc = run_cli("replay-late-facts", "--dates", bad_dates, "--dry-run")
    assert proc.returncode != 0


def test_replay_late_facts_rejects_more_than_31_dates() -> None:
    start = date(2026, 1, 1)
    dates = ",".join((start + timedelta(days=offset)).isoformat() for offset in range(32))
    proc = run_cli("replay-late-facts", "--dates", dates, "--dry-run")
    assert proc.returncode != 0
    assert "31" in proc.stderr


def test_replay_late_facts_rejects_budget_over_cap() -> None:
    proc = run_cli(
        "replay-late-facts",
        "--dates",
        "2026-01-01",
        "--max-bytes-billed",
        "10737418241",
        "--dry-run",
    )
    assert proc.returncode != 0


def test_replay_late_facts_live_mode_without_authorization_is_refused() -> None:
    proc = run_cli("replay-late-facts", "--dates", "2026-01-01")
    assert proc.returncode != 0
    assert "live mode refused" in proc.stderr


def test_incident_triage_dry_run_has_three_steps_and_no_hardcoded_project() -> None:
    proc = run_cli("incident-triage", "--lookback-hours", "24", "--dry-run")
    assert proc.returncode == 0, proc.stderr
    plan = json.loads(proc.stdout)
    assert plan["mode"] == "dry_run"
    assert plan["read_only"] is True
    assert plan["mutates_cloud_state"] is False
    assert [step["step"] for step in plan["steps"]] == [1, 2, 3]
    output = proc.stdout
    for expected in (
        "dataforge-m5-airflow-<run_token>",
        "m5-weather-<run_token>",
        "INFORMATION_SCHEMA.JOBS_BY_PROJECT",
        "m_soak_dq.dq_results",
        "m_soak_dq.run_metadata",
        "m5-<run_token>-dq-p1",
        "m5-<run_token>-deadman",
        "--maximum_bytes_billed",
        "<GCP_PROJECT_ID>",
    ):
        assert expected in output, expected
    assert "projects/" not in output
    assert "m5soak01" not in output
    source = SCRIPT.read_text(encoding="utf-8")
    assert "dataforge-p7-lab" not in source
    assert "955038620072" not in source
    assert "m5soak01" not in source


def test_day2_runbook_is_concise_and_links_resolve() -> None:
    assert RUNBOOK.is_file()
    text = RUNBOOK.read_text(encoding="utf-8")
    lines = text.splitlines()
    assert len(lines) < 90
    for target in NEW_TARGETS:
        assert f"make {target}" in text, target
    for expected in (
        "Expand-and-Contract",
        "--maximum_bytes_billed",
        "arrival_lag_days > 14",
        "fct_late_arrival_exceptions",
        "fct_order_lifecycle_daily",
        "verify_financial_controls.py",
        "late_arrival_backfill_dates",
        "m5-<run_token>-dq-p1",
        "m5-<run_token>-deadman",
        "dataforge-m5-airflow-<run_token>",
        "m5-weather-<run_token>",
        "INFORMATION_SCHEMA.JOBS_BY_PROJECT",
        "m_soak_dq.dq_results",
        "m_soak_dq.run_metadata",
    ):
        assert expected in text, expected
    assert "F14" not in text
    assert "m5soak01" not in text
    broken: list[str] = []
    checked = 0
    for match in INLINE_LINK_RE.finditer(text):
        target = match.group(1).strip()
        if not target or target.startswith("#"):
            continue
        if re.match(r"^[A-Za-z][A-Za-z0-9+.-]*:", target):
            continue
        checked += 1
        path_part = target.split("#", 1)[0]
        dest = (RUNBOOK.parent / path_part).resolve()
        if not _case_exact_exists(dest):
            broken.append(target)
    assert checked > 0
    assert broken == []


def _fake_run_factory(
    calls: list[tuple[list[str], dict[str, object]]],
    returncodes: list[int],
) -> object:
    remaining = list(returncodes)

    def fake_run(cmd: list[str], **kwargs: object) -> SimpleNamespace:
        calls.append((list(cmd), dict(kwargs)))
        rc = remaining.pop(0) if remaining else 0
        return SimpleNamespace(
            returncode=rc,
            stdout="ok" if rc == 0 else "",
            stderr="" if rc == 0 else f"dbt failed rc={rc}",
        )

    return fake_run


def test_backfill_live_executes_every_chunk_with_finops_env(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    calls: list[tuple[list[str], dict[str, object]]] = []
    monkeypatch.setenv("DATAFORGE_ALLOW_LIVE_OPS", "1")
    monkeypatch.setenv("GCP_PROJECT_ID", "demo-project")
    monkeypatch.delenv("DATAFORGE_GCP_PROJECT", raising=False)
    monkeypatch.setattr(
        day2_ops.subprocess, "run", _fake_run_factory(calls, [0, 0, 0])
    )

    rc = day2_ops.main(
        [
            "backfill",
            "--start",
            "2026-01-01",
            "--end",
            "2026-01-15",
            "--chunk-days",
            "7",
            "--max-bytes-billed",
            "1073741824",
            "--dbt-bin",
            "dbt-fake",
            "--profiles-dir",
            "profiles",
            "--target",
            "m3_dev",
        ]
    )

    assert rc == 0
    plan = json.loads(capsys.readouterr().out)
    assert plan["mode"] == "live"
    assert plan["status"] == "SUCCESS"
    assert plan["returncodes"] == [0, 0, 0]
    assert [entry["chunk"] for entry in plan["executed_chunks"]] == [1, 2, 3]
    assert len(calls) == 3
    expected_vars = [
        "2026-01-01,2026-01-02,2026-01-03,2026-01-04,2026-01-05,2026-01-06,2026-01-07",
        "2026-01-08,2026-01-09,2026-01-10,2026-01-11,2026-01-12,2026-01-13,2026-01-14",
        "2026-01-15",
    ]
    for (cmd, kwargs), expected_dates in zip(calls, expected_vars):
        assert cmd[:2] == ["dbt-fake", "run"]
        assert cmd[cmd.index("--select") + 1] == "fct_order_lifecycle_daily"
        assert cmd[cmd.index("--target") + 1] == "m3_dev"
        assert cmd[cmd.index("--profiles-dir") + 1] == "profiles"
        assert json.loads(cmd[cmd.index("--vars") + 1]) == {
            "late_arrival_backfill_dates": expected_dates
        }
        assert kwargs["timeout"] == day2_ops.DEFAULT_SUBPROCESS_TIMEOUT_S
        env = kwargs["env"]
        assert isinstance(env, dict)
        assert env["DBT_DATAFORGE_PROJECT_ID"] == "demo-project"
        assert env["DATAFORGE_M3_ENTRY_PROJECT"] == "demo-project"
        assert env["DBT_DATAFORGE_MAX_BYTES_BILLED"] == "1073741824"
    for executed, (cmd, _kwargs) in zip(plan["executed_chunks"], calls):
        assert executed["dbt_command"] == cmd


def test_backfill_live_stops_on_first_nonzero_chunk(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    calls: list[tuple[list[str], dict[str, object]]] = []
    monkeypatch.setenv("DATAFORGE_ALLOW_LIVE_OPS", "1")
    monkeypatch.setenv("GCP_PROJECT_ID", "demo-project")
    monkeypatch.delenv("DATAFORGE_GCP_PROJECT", raising=False)
    monkeypatch.setattr(
        day2_ops.subprocess, "run", _fake_run_factory(calls, [0, 3, 0])
    )

    rc = day2_ops.main(
        [
            "backfill",
            "--start",
            "2026-01-01",
            "--end",
            "2026-01-15",
            "--chunk-days",
            "7",
            "--max-bytes-billed",
            "1073741824",
            "--dbt-bin",
            "dbt-fake",
        ]
    )

    assert rc == 1
    plan = json.loads(capsys.readouterr().out)
    assert plan["mode"] == "live"
    assert plan["status"] == "FAILED"
    assert "chunk 2" in plan["error"]
    assert [entry["chunk"] for entry in plan["executed_chunks"]] == [1, 2]
    assert [entry["returncode"] for entry in plan["executed_chunks"]] == [0, 3]
    assert plan["returncodes"] == [0, 3]
    assert len(calls) == 2
    for executed, (cmd, _kwargs) in zip(plan["executed_chunks"], calls):
        assert executed["dbt_command"] == cmd


def test_backfill_live_accepts_dataforge_gcp_project_alias(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    calls: list[tuple[list[str], dict[str, object]]] = []
    monkeypatch.setenv("DATAFORGE_ALLOW_LIVE_OPS", "1")
    monkeypatch.delenv("GCP_PROJECT_ID", raising=False)
    monkeypatch.setenv("DATAFORGE_GCP_PROJECT", "alias-project")
    monkeypatch.setattr(
        day2_ops.subprocess, "run", _fake_run_factory(calls, [0])
    )

    rc = day2_ops.main(
        [
            "backfill",
            "--start",
            "2026-01-01",
            "--end",
            "2026-01-03",
            "--dbt-bin",
            "dbt-fake",
        ]
    )

    assert rc == 0
    plan = json.loads(capsys.readouterr().out)
    assert plan["status"] == "SUCCESS"
    assert calls[0][1]["env"]["DBT_DATAFORGE_PROJECT_ID"] == "alias-project"


def test_live_ops_refuses_missing_project_even_with_allow_flag(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("DATAFORGE_ALLOW_LIVE_OPS", "1")
    monkeypatch.delenv("GCP_PROJECT_ID", raising=False)
    monkeypatch.delenv("DATAFORGE_GCP_PROJECT", raising=False)
    rc = day2_ops.main(["backfill", "--start", "2026-01-01", "--end", "2026-01-03"])
    assert rc == 2
    assert "live mode refused" in capsys.readouterr().err


def test_replay_late_facts_live_runs_dbt_then_verify_financial_controls(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    calls: list[tuple[list[str], dict[str, object]]] = []
    monkeypatch.setenv("DATAFORGE_ALLOW_LIVE_OPS", "1")
    monkeypatch.setenv("GCP_PROJECT_ID", "demo-project")
    monkeypatch.delenv("DATAFORGE_GCP_PROJECT", raising=False)
    monkeypatch.setattr(
        day2_ops.subprocess, "run", _fake_run_factory(calls, [0, 0])
    )

    rc = day2_ops.main(
        [
            "replay-late-facts",
            "--dates",
            "2026-01-02,2026-01-01,2026-01-02",
            "--max-bytes-billed",
            "1073741824",
            "--dbt-bin",
            "dbt-fake",
            "--profiles-dir",
            "profiles",
            "--target",
            "m3_dev",
        ]
    )

    assert rc == 0
    plan = json.loads(capsys.readouterr().out)
    assert plan["mode"] == "live"
    assert plan["status"] == "SUCCESS"
    assert plan["dbt_returncode"] == 0
    assert plan["verify_returncode"] == 0
    assert len(calls) == 2
    dbt_cmd, dbt_kwargs = calls[0]
    assert dbt_cmd[:2] == ["dbt-fake", "run"]
    assert dbt_cmd[dbt_cmd.index("--target") + 1] == "m3_dev"
    assert dbt_cmd[dbt_cmd.index("--profiles-dir") + 1] == "profiles"
    assert json.loads(dbt_cmd[dbt_cmd.index("--vars") + 1]) == {
        "late_arrival_backfill_dates": "2026-01-01,2026-01-02"
    }
    assert dbt_kwargs["env"]["DBT_DATAFORGE_PROJECT_ID"] == "demo-project"
    assert dbt_kwargs["env"]["DBT_DATAFORGE_MAX_BYTES_BILLED"] == "1073741824"
    verify_cmd, verify_kwargs = calls[1]
    assert verify_cmd == [sys.executable, "scripts/verify_financial_controls.py"]
    assert verify_kwargs["cwd"] == ROOT
    assert verify_kwargs["env"]["DATAFORGE_M3_ENTRY_PROJECT"] == "demo-project"


def test_replay_late_facts_live_skip_verify_and_dbt_failure_fail_closed(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("DATAFORGE_ALLOW_LIVE_OPS", "1")
    monkeypatch.setenv("GCP_PROJECT_ID", "demo-project")
    monkeypatch.delenv("DATAFORGE_GCP_PROJECT", raising=False)
    skip_calls: list[tuple[list[str], dict[str, object]]] = []
    monkeypatch.setattr(
        day2_ops.subprocess, "run", _fake_run_factory(skip_calls, [0])
    )
    rc = day2_ops.main(
        [
            "replay-late-facts",
            "--dates",
            "2026-01-01",
            "--dbt-bin",
            "dbt-fake",
            "--skip-verify",
        ]
    )
    assert rc == 0
    skipped = json.loads(capsys.readouterr().out)
    assert skipped["status"] == "SUCCESS"
    assert skipped["verify_skipped"] is True
    assert skipped["verify_returncode"] is None
    assert len(skip_calls) == 1

    failed_calls: list[tuple[list[str], dict[str, object]]] = []
    monkeypatch.setattr(
        day2_ops.subprocess, "run", _fake_run_factory(failed_calls, [2])
    )
    rc_failed = day2_ops.main(
        [
            "replay-late-facts",
            "--dates",
            "2026-01-01",
            "--dbt-bin",
            "dbt-fake",
        ]
    )
    assert rc_failed == 1
    failed = json.loads(capsys.readouterr().out)
    assert failed["status"] == "FAILED"
    assert failed["dbt_returncode"] == 2
    assert "dbt run failed" in failed["error"]
    assert len(failed_calls) == 1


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


def test_profiles_render_max_bytes_billed_from_finops_env_with_safe_default() -> None:
    example = ROOT / "dbt" / "dataforge" / "profiles.example.yml"
    soak = ROOT / "dbt" / "dataforge" / "profiles.soak.yml"

    configured = _render_profile(
        example,
        {
            "DATAFORGE_M3_ENTRY_PROJECT": "demo-project",
            "DBT_DATAFORGE_MAX_BYTES_BILLED": "1073741824",
        },
    )
    outputs = configured["dataforge"]["outputs"]
    assert outputs["m3_dev"]["maximum_bytes_billed"] == 1073741824
    assert isinstance(outputs["m3_dev"]["maximum_bytes_billed"], int)
    assert outputs["soak"]["maximum_bytes_billed"] == 1073741824
    assert isinstance(outputs["soak"]["maximum_bytes_billed"], int)

    defaulted = _render_profile(example)
    default_outputs = defaulted["dataforge"]["outputs"]
    assert default_outputs["m3_dev"]["maximum_bytes_billed"] == 53687091200
    assert isinstance(default_outputs["m3_dev"]["maximum_bytes_billed"], int)
    assert default_outputs["soak"]["maximum_bytes_billed"] == 53687091200
    assert isinstance(default_outputs["soak"]["maximum_bytes_billed"], int)

    soak_configured = _render_profile(
        soak, {"DBT_DATAFORGE_MAX_BYTES_BILLED": "1073741824"}
    )
    assert (
        soak_configured["dataforge"]["outputs"]["soak"]["maximum_bytes_billed"]
        == 1073741824
    )
    soak_default = _render_profile(soak)
    assert (
        soak_default["dataforge"]["outputs"]["soak"]["maximum_bytes_billed"]
        == 53687091200
    )


def test_backfill_live_timeout_fails_closed_and_stops_remaining_chunks(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    calls: list[tuple[list[str], dict[str, object]]] = []

    def fake_timeout(cmd: list[str], **kwargs: object) -> SimpleNamespace:
        calls.append((list(cmd), dict(kwargs)))
        raise subprocess.TimeoutExpired(cmd, day2_ops.DEFAULT_SUBPROCESS_TIMEOUT_S)

    monkeypatch.setenv("DATAFORGE_ALLOW_LIVE_OPS", "1")
    monkeypatch.setenv("GCP_PROJECT_ID", "demo-project")
    monkeypatch.delenv("DATAFORGE_GCP_PROJECT", raising=False)
    monkeypatch.setattr(day2_ops.subprocess, "run", fake_timeout)

    rc = day2_ops.main(
        [
            "backfill",
            "--start",
            "2026-01-01",
            "--end",
            "2026-01-15",
            "--chunk-days",
            "7",
            "--dbt-bin",
            "dbt-fake",
        ]
    )

    assert rc == 1
    plan = json.loads(capsys.readouterr().out)
    assert plan["status"] == "FAILED"
    assert "timed out" in plan["error"]
    assert len(calls) == 1
    assert calls[0][1]["timeout"] == day2_ops.DEFAULT_SUBPROCESS_TIMEOUT_S
    assert len(plan["executed_chunks"]) == 1
    entry = plan["executed_chunks"][0]
    assert entry["returncode"] == 124
    assert entry["timed_out"] is True
    assert entry["dbt_command"] == calls[0][0]
    assert plan["returncodes"] == [124]


def test_replay_live_timeout_fails_closed_for_dbt_and_verify(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("DATAFORGE_ALLOW_LIVE_OPS", "1")
    monkeypatch.setenv("GCP_PROJECT_ID", "demo-project")
    monkeypatch.delenv("DATAFORGE_GCP_PROJECT", raising=False)

    def fake_dbt_timeout(cmd: list[str], **kwargs: object) -> SimpleNamespace:
        assert kwargs["timeout"] == day2_ops.DEFAULT_SUBPROCESS_TIMEOUT_S
        raise subprocess.TimeoutExpired(cmd, day2_ops.DEFAULT_SUBPROCESS_TIMEOUT_S)

    monkeypatch.setattr(day2_ops.subprocess, "run", fake_dbt_timeout)
    rc_dbt = day2_ops.main(
        ["replay-late-facts", "--dates", "2026-01-01", "--dbt-bin", "dbt-fake"]
    )
    assert rc_dbt == 1
    dbt_plan = json.loads(capsys.readouterr().out)
    assert dbt_plan["status"] == "FAILED"
    assert dbt_plan["dbt_returncode"] == 124
    assert "timed out" in dbt_plan["error"]

    calls: list[list[str]] = []

    def fake_verify_timeout(cmd: list[str], **kwargs: object) -> SimpleNamespace:
        assert kwargs["timeout"] == day2_ops.DEFAULT_SUBPROCESS_TIMEOUT_S
        calls.append(list(cmd))
        if "dbt-fake" in cmd:
            return SimpleNamespace(returncode=0, stdout="", stderr="")
        raise subprocess.TimeoutExpired(cmd, day2_ops.DEFAULT_SUBPROCESS_TIMEOUT_S)

    monkeypatch.setattr(day2_ops.subprocess, "run", fake_verify_timeout)
    rc_verify = day2_ops.main(
        ["replay-late-facts", "--dates", "2026-01-01", "--dbt-bin", "dbt-fake"]
    )
    assert rc_verify == 1
    verify_plan = json.loads(capsys.readouterr().out)
    assert verify_plan["status"] == "FAILED"
    assert verify_plan["dbt_returncode"] == 0
    assert verify_plan["verify_returncode"] == 124
    assert "timed out" in verify_plan["error"]
    assert len(calls) == 2
