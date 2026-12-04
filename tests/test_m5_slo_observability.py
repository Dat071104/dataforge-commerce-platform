"""Offline tests for M5.2 B-R4/B-R5 SLO contract, dbt soak schemas, and rendered chart."""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import xml.etree.ElementTree as ET
from datetime import date, timedelta
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml
from jinja2 import Environment

from dataforge.soak.platform import compute_slo_deadline
from dataforge.soak.slo_report import (
    evaluate_run_completeness,
    evaluate_soak_scorecard,
    render_slo_chart_svg,
    write_illustrative_slo_chart,
)

ROOT = Path(__file__).resolve().parents[1]
DBT_ROOT = ROOT / "dbt" / "dataforge"


def test_b_r4_slo_doc_and_b_r5_contract_files_present() -> None:
    slo_doc = (ROOT / "docs" / "ops" / "slo.md").read_text(encoding="utf-8")
    for phrase in (
        "10:00:00 Asia/Ho_Chi_Minh",
        "13 / 14",
        "MISSING_METADATA",
        "BAD_LATE_RECOVERY",
        "OFF_SLO_DIAGNOSTIC",
    ):
        assert phrase in slo_doc

    contract = yaml.safe_load((ROOT / "contracts" / "m5_run_metadata.v1.yaml").read_text(encoding="utf-8"))
    assert contract["kind"] == "DataContract"
    prop_names = {p["name"] for p in contract["schema"][0]["properties"]}
    assert {
        "run_id",
        "logical_date",
        "run_classification",
        "slo_qualifying",
        "is_late_recovery",
        "enforced_safety_verdict",
        "shadow_dq_verdict",
        "slo_deadline_utc",
    }.issubset(prop_names)


def test_b_r5_dbt_soak_routing_and_mart_ops_slo_daily_sql() -> None:
    macro = (DBT_ROOT / "macros" / "generate_schema_name.sql").read_text(encoding="utf-8")
    env = Environment()
    soak_mod = env.from_string(macro).make_module(
        {
            "target": SimpleNamespace(name="soak_offline", schema="m_soak"),
            "exceptions": SimpleNamespace(
                raise_compiler_error=lambda msg: (_ for _ in ()).throw(RuntimeError(msg))
            ),
        }
    )
    assert str(soak_mod.generate_schema_name("raw", None)).strip() == "m_soak_raw"
    assert str(soak_mod.generate_schema_name("core", None)).strip() == "m_soak_core"
    assert str(soak_mod.generate_schema_name("marts", None)).strip() == "m_soak_marts"
    assert str(soak_mod.generate_schema_name("dq", None)).strip() == "m_soak_dq"
    assert str(soak_mod.generate_schema_name("m_soak_marts", None)).strip() == "m_soak_marts"
    with pytest.raises(RuntimeError, match="m_soak_\\*"):
        soak_mod.generate_schema_name("gold", None)

    profiles = yaml.safe_load((DBT_ROOT / "profiles.example.yml").read_text(encoding="utf-8"))
    outputs = profiles["dataforge"]["outputs"]
    assert outputs["soak"]["dataset"] == "m_soak"
    assert outputs["soak_offline"]["dataset"] == "m_soak"

    model_sql = (DBT_ROOT / "models" / "soak" / "mart_ops_slo_daily.sql").read_text(encoding="utf-8")
    assert "GENERATE_DATE_ARRAY" in model_sql
    assert "INTERVAL 13 DAY" in model_sql
    assert "BAD_LATE_RECOVERY" in model_sql
    assert "MISSING_METADATA" in model_sql


def test_b_r5_scorecard_14_day_denominator_and_rendered_svg(tmp_path: Path) -> None:
    t0 = date(2026, 12, 5)
    _, d0_dl = compute_slo_deadline(t0)
    _, d1_dl = compute_slo_deadline(t0 + timedelta(days=1))
    _, d2_dl = compute_slo_deadline(t0 + timedelta(days=2))

    # D0 GOOD (shadow WARN), D1 late recovery + recovery rerun (stays BAD), D2 drill only -> D2 missing!
    rows = [
        {
            "run_id": "r-d0",
            "logical_date": t0.isoformat(),
            "run_classification": "SCHEDULED",
            "slo_qualifying": True,
            "is_late_recovery": False,
            "published_at": (d0_dl - timedelta(minutes=15)).isoformat(),
            "slo_deadline_utc": d0_dl.isoformat(),
            "enforced_safety_verdict": "PASS",
            "shadow_dq_verdict": "WARN",
            "status": "SUCCESS",
        },
        {
            "run_id": "r-d1",
            "logical_date": (t0 + timedelta(days=1)).isoformat(),
            "run_classification": "SCHEDULED",
            "slo_qualifying": True,
            "is_late_recovery": True,
            "published_at": (d1_dl + timedelta(minutes=30)).isoformat(),
            "slo_deadline_utc": d1_dl.isoformat(),
            "enforced_safety_verdict": "PASS",
            "shadow_dq_verdict": "PASS",
            "status": "SUCCESS",
        },
        {
            "run_id": "r-d1-rec",
            "logical_date": (t0 + timedelta(days=1)).isoformat(),
            "run_classification": "RECOVERY",
            "slo_qualifying": False,
            "is_late_recovery": True,
            "published_at": (d1_dl + timedelta(minutes=45)).isoformat(),
            "slo_deadline_utc": d1_dl.isoformat(),
            "enforced_safety_verdict": "PASS",
            "shadow_dq_verdict": "PASS",
            "status": "SUCCESS",
        },
        {
            "run_id": "r-d2-drill",
            "logical_date": (t0 + timedelta(days=2)).isoformat(),
            "run_classification": "DRILL",
            "slo_qualifying": False,
            "is_late_recovery": False,
            "published_at": None,
            "slo_deadline_utc": d2_dl.isoformat(),
            "enforced_safety_verdict": "FAIL",
            "shadow_dq_verdict": "PASS",
            "status": "FAILED",
        },
    ]

    scorecard = evaluate_soak_scorecard(t0, rows)
    assert len(scorecard.days) == 14
    assert scorecard.good_days == 1
    assert scorecard.bad_days == 13
    assert scorecard.rollout_frozen is True
    assert scorecard.days[0].scheduled_day_status == "GOOD"
    assert scorecard.days[0].shadow_dq_verdict == "WARN"
    assert scorecard.days[1].scheduled_day_status == "BAD_LATE_RECOVERY"
    assert scorecard.days[1].late_recovery_count == 2
    assert scorecard.days[2].scheduled_day_status == "MISSING_METADATA"
    assert scorecard.days[2].drill_runs_count == 1

    rendered_path = write_illustrative_slo_chart(tmp_path / "slo_chart_RENDERED.svg", t0)
    rendered_text = rendered_path.read_text(encoding="utf-8")
    assert "ILLUSTRATIVE DRY-RUN (RENDERED" in rendered_text
    assert "LIVE SOAK TELEMETRY" not in rendered_text
    ET.fromstring(rendered_text)

    repo_chart = ROOT / "docs" / "evidence" / "m5" / "slo_chart_RENDERED.svg"
    assert repo_chart.is_file()
    ET.fromstring(repo_chart.read_text(encoding="utf-8"))
    assert "RENDERED" in repo_chart.name
    assert render_slo_chart_svg(scorecard).startswith("<svg")


def test_f1_hostile_var_and_non_soak_target_isolation(tmp_path: Path) -> None:
    dbt_project_text = (DBT_ROOT / "dbt_project.yml").read_text(encoding="utf-8")
    sources_text = (DBT_ROOT / "models" / "soak" / "sources.yml").read_text(encoding="utf-8")
    assert "m5_soak_enabled" not in dbt_project_text
    assert "m5_soak_enabled" not in sources_text

    # Hostile Jinja probe: enabled m5_soak node on dev/prod/m3_dev MUST raise compiler error
    schema_macro = (DBT_ROOT / "macros" / "generate_schema_name.sql").read_text(encoding="utf-8")
    guard_macro = (DBT_ROOT / "macros" / "m3_target_guard.sql").read_text(encoding="utf-8")
    env = Environment()
    soak_node = SimpleNamespace(
        unique_id="model.dataforge.mart_ops_slo_daily",
        tags=["m5_soak"],
        schema="dbt_week7_marts",
        database="demo-proj",
        resource_type="model",
        config=SimpleNamespace(enabled=True),
    )
    for non_soak in ("dev", "prod", "ci_verify", "m3_dev"):
        schema_mod = env.from_string(schema_macro).make_module(
            {
                "target": SimpleNamespace(name=non_soak, schema="dbt_week7"),
                "exceptions": SimpleNamespace(
                    raise_compiler_error=lambda msg: (_ for _ in ()).throw(RuntimeError(msg))
                ),
            }
        )
        with pytest.raises(RuntimeError, match="m5_soak node cannot route on non-soak target"):
            schema_mod.generate_schema_name("marts", soak_node)

        guard_mod = env.from_string(guard_macro).make_module(
            {
                "target": SimpleNamespace(
                    name=non_soak,
                    schema=("m3_dev" if non_soak == "m3_dev" else "dbt_week7"),
                    database="demo-proj",
                ),
                "env_var": lambda key, default="": "demo-proj"
                if key == "DBT_DATAFORGE_PROJECT_ID"
                else default,
                "execute": True,
                "graph": SimpleNamespace(nodes={"mart": soak_node}),
                "exceptions": SimpleNamespace(
                    raise_compiler_error=lambda msg: (_ for _ in ()).throw(RuntimeError(msg))
                ),
            }
        )
        with pytest.raises(
            RuntimeError, match="m5_soak resource .* cannot run on|m3_dev isolation"
        ):
            guard_mod.m3_assert_isolated_target()

    # Real `dbt parse` with hostile --vars '{"m5_soak_enabled": true}' on target=dev
    exe_name = "dbt.exe" if sys.platform == "win32" else "dbt"
    sub_dir = "Scripts" if sys.platform == "win32" else "bin"
    candidates = [
        DBT_ROOT / ".venv" / sub_dir / exe_name,
        Path(sys.executable).parent / exe_name,
    ]
    dbt_bin = next((str(p) for p in candidates if p.is_file()), shutil.which("dbt") or "")
    assert dbt_bin, "dbt CLI must be installed in dbt/dataforge/.venv or PATH"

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


def test_f2_soak_fail_closed_when_dq_results_enabled_true() -> None:
    guard_macro = (DBT_ROOT / "macros" / "m3_target_guard.sql").read_text(encoding="utf-8")
    dq_macro = (DBT_ROOT / "macros" / "dq_write_results.sql").read_text(encoding="utf-8")
    env = Environment(extensions=["jinja2.ext.do"])

    for soak_target in ("soak", "soak_offline"):
        sql_calls: list[str] = []

        def _fake_run_query(sql: str) -> None:
            sql_calls.append(sql)

        guard_mod = env.from_string(guard_macro).make_module(
            {
                "target": SimpleNamespace(
                    name=soak_target, schema="m_soak", database="demo-project", type="bigquery"
                ),
                "env_var": lambda key, default="": "true"
                if key == "DATAFORGE_DQ_RESULTS_ENABLED"
                else ("demo-project" if key == "DBT_DATAFORGE_PROJECT_ID" else default),
                "execute": True,
                "graph": SimpleNamespace(nodes={}),
                "exceptions": SimpleNamespace(
                    raise_compiler_error=lambda msg: (_ for _ in ()).throw(RuntimeError(msg))
                ),
            }
        )
        with pytest.raises(RuntimeError, match="DATAFORGE_DQ_RESULTS_ENABLED must be false on soak"):
            guard_mod.m3_assert_isolated_target()

        dq_mod = env.from_string(dq_macro).make_module(
            {
                "target": SimpleNamespace(
                    name=soak_target, schema="m_soak", database="demo-project", type="bigquery"
                ),
                "env_var": lambda key, default="": "true"
                if key == "DATAFORGE_DQ_RESULTS_ENABLED"
                else default,
                "execute": True,
                "invocation_id": "inv-test",
                "run_query": _fake_run_query,
                "log": lambda *a, **kw: None,
                "exceptions": SimpleNamespace(
                    raise_compiler_error=lambda msg: (_ for _ in ()).throw(RuntimeError(msg))
                ),
            }
        )
        with pytest.raises(RuntimeError, match="retained dataforge_dq writes forbidden"):
            dq_mod.dq_write_run_results([])
        assert sql_calls == [], f"no SQL should execute against dataforge_dq on {soak_target}"


def test_f4_f5_f9_shared_edge_case_slo_parity_and_14_row_unit_test_expectations() -> None:
    t0 = date(2026, 12, 5)
    # 5 edge-case days tested identically against Python evaluator + SQL model invariants
    _, dl0 = compute_slo_deadline(t0)
    _, dl1 = compute_slo_deadline(t0 + timedelta(days=1))
    _, dl2 = compute_slo_deadline(t0 + timedelta(days=2))
    _, dl3 = compute_slo_deadline(t0 + timedelta(days=3))
    _, dl4 = compute_slo_deadline(t0 + timedelta(days=4))
    _, dl5 = compute_slo_deadline(t0 + timedelta(days=5))

    rows = [
        # D0: exact 10:00:00 ICT boundary + null stored deadline -> GOOD with deadline_mismatch=True
        {
            "run_id": "r0",
            "logical_date": t0.isoformat(),
            "run_classification": "SCHEDULED",
            "slo_qualifying": True,
            "is_late_recovery": False,
            "published_at": dl0.isoformat(),
            "slo_deadline_utc": None,
            "completeness_ok": True,
            "enforced_safety_verdict": "PASS",
            "shadow_dq_verdict": "PASS",
            "status": "SUCCESS",
        },
        # D1: shifted stored deadline (11:00 ICT) + 10:30 publish + stale is_late_recovery=False
        {
            "run_id": "r1",
            "logical_date": (t0 + timedelta(days=1)).isoformat(),
            "run_classification": "SCHEDULED",
            "slo_qualifying": True,
            "is_late_recovery": False,
            "published_at": (dl1 + timedelta(minutes=30)).isoformat(),
            "slo_deadline_utc": (dl1 + timedelta(hours=1)).isoformat(),
            "completeness_ok": True,
            "enforced_safety_verdict": "PASS",
            "shadow_dq_verdict": "PASS",
            "status": "SUCCESS",
        },
        # D2: shifted stored deadline (11:00 ICT) + early 09:50 publish -> rejected as inconsistent
        {
            "run_id": "r2",
            "logical_date": (t0 + timedelta(days=2)).isoformat(),
            "run_classification": "SCHEDULED",
            "slo_qualifying": True,
            "is_late_recovery": False,
            "published_at": (dl2 - timedelta(minutes=10)).isoformat(),
            "slo_deadline_utc": (dl2 + timedelta(hours=1)).isoformat(),
            "completeness_ok": True,
            "enforced_safety_verdict": "PASS",
            "shadow_dq_verdict": "PASS",
            "status": "SUCCESS",
        },
        # D3: published at 10:00:01 ICT -> BAD_LATE_RECOVERY
        {
            "run_id": "r3",
            "logical_date": (t0 + timedelta(days=3)).isoformat(),
            "run_classification": "SCHEDULED",
            "slo_qualifying": True,
            "is_late_recovery": False,
            "published_at": (dl3 + timedelta(seconds=1)).isoformat(),
            "slo_deadline_utc": dl3.isoformat(),
            "completeness_ok": True,
            "enforced_safety_verdict": "PASS",
            "shadow_dq_verdict": "PASS",
            "status": "SUCCESS",
        },
        # D4: actual weather_rows=0 makes completeness False even if status=SUCCESS -> BAD_GATE_OR_TIMEOUT
        {
            "run_id": "r4",
            "logical_date": (t0 + timedelta(days=4)).isoformat(),
            "run_classification": "SCHEDULED",
            "slo_qualifying": True,
            "is_late_recovery": False,
            "published_at": (dl4 - timedelta(minutes=10)).isoformat(),
            "slo_deadline_utc": dl4.isoformat(),
            "expected_controls": {"commerce_orders": 120, "weather_rows": 3},
            "actual_controls": {"commerce_orders": 120, "weather_rows": 0},
            "enforced_safety_verdict": "PASS",
            "shadow_dq_verdict": "PASS",
            "status": "SUCCESS",
        },
        # D5: completeness_ok explicitly False -> BAD_GATE_OR_TIMEOUT
        {
            "run_id": "r5",
            "logical_date": (t0 + timedelta(days=5)).isoformat(),
            "run_classification": "SCHEDULED",
            "slo_qualifying": True,
            "is_late_recovery": False,
            "published_at": (dl5 - timedelta(minutes=10)).isoformat(),
            "slo_deadline_utc": dl5.isoformat(),
            "completeness_ok": False,
            "enforced_safety_verdict": "PASS",
            "shadow_dq_verdict": "PASS",
            "status": "SUCCESS",
        },
    ]
    assert evaluate_run_completeness({"weather_rows": 3}, {"weather_rows": 0}) is False
    assert evaluate_run_completeness({"weather_rows": 3}, {"weather_rows": 3}) is True

    scorecard = evaluate_soak_scorecard(t0, rows)
    assert scorecard.days[0].scheduled_day_status == "GOOD"
    assert scorecard.days[0].deadline_mismatch is True
    assert scorecard.days[1].scheduled_day_status == "BAD_LATE_RECOVERY"
    assert scorecard.days[1].deadline_mismatch is True
    assert scorecard.days[2].scheduled_day_status == "BAD_GATE_OR_TIMEOUT"
    assert scorecard.days[2].deadline_mismatch is True
    assert scorecard.days[3].scheduled_day_status == "BAD_LATE_RECOVERY"
    assert scorecard.days[3].deadline_mismatch is False
    assert scorecard.days[4].scheduled_day_status == "BAD_GATE_OR_TIMEOUT"
    assert scorecard.days[4].completeness_ok is False
    assert scorecard.days[5].scheduled_day_status == "BAD_GATE_OR_TIMEOUT"
    assert scorecard.days[6].scheduled_day_status == "MISSING_METADATA"

    model_sql = (DBT_ROOT / "models" / "soak" / "mart_ops_slo_daily.sql").read_text(encoding="utf-8")
    for required_sql in (
        "authoritative_slo_deadline_utc",
        "TIME(10, 0, 0)",
        "COALESCE(sp.completeness_ok, FALSE) AS completeness_ok",
        "inconsistent_stored_deadline",
        "deadline_mismatch",
        "sp.published_at > s.authoritative_slo_deadline_utc",
    ):
        assert required_sql in model_sql

    unit_doc = yaml.safe_load(
        (DBT_ROOT / "models" / "soak" / "_m5_soak_unit_tests.yml").read_text(encoding="utf-8")
    )
    expect_rows = unit_doc["unit_tests"][0]["expect"]["rows"]
    assert len(expect_rows) == 14
    assert [r["cumulative_bad_days"] for r in expect_rows] == list(range(14))
    assert expect_rows[0]["scheduled_day_status"] == "GOOD"
    assert expect_rows[1]["scheduled_day_status"] == "BAD_LATE_RECOVERY"
    assert all(r["scheduled_day_status"] == "MISSING_METADATA" for r in expect_rows[2:])
