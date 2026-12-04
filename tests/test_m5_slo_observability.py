"""Offline tests for M5.2 B-R4/B-R5 SLO contract, dbt soak schemas, and rendered chart."""

from __future__ import annotations

import xml.etree.ElementTree as ET
from datetime import date, timedelta
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml
from jinja2 import Environment

from dataforge.soak.platform import compute_slo_deadline
from dataforge.soak.slo_report import (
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
