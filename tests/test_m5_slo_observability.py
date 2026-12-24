"""Offline tests for M5.2 B-R4/B-R5 SLO contract, dbt soak schemas, and rendered chart."""

from __future__ import annotations

import json
import re
import sqlite3
import xml.etree.ElementTree as ET
from collections.abc import Mapping
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
import sqlglot
import yaml
from jinja2 import Environment
from sqlglot import exp as sql_exp

from dataforge.soak.platform import compute_slo_deadline
from dataforge.soak.slo_report import (
    CONTROL_OBJECT_PATTERN,
    INT64_MAX,
    evaluate_run_completeness,
    evaluate_soak_scorecard,
    render_slo_chart_svg,
    write_illustrative_slo_chart,
)

ROOT = Path(__file__).resolve().parents[1]
DBT_ROOT = ROOT / "dbt" / "dataforge"


def _render_profile(path: Path, env_values: dict[str, str] | None = None) -> dict:
    values = env_values or {}
    env = Environment()
    env.globals["env_var"] = lambda name, default="": values.get(name, default)
    return yaml.safe_load(env.from_string(path.read_text(encoding="utf-8")).render())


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

    profiles = _render_profile(DBT_ROOT / "profiles.example.yml")
    outputs = profiles["dataforge"]["outputs"]
    assert outputs["soak"]["dataset"] == "m_soak"
    assert outputs["soak_offline"]["dataset"] == "m_soak"

    model_sql = (DBT_ROOT / "models" / "soak" / "mart_ops_slo_daily.sql").read_text(encoding="utf-8")
    assert "alias=" not in model_sql
    assert "GENERATE_DATE_ARRAY" in model_sql
    assert "INTERVAL 13 DAY" in model_sql
    assert "BAD_LATE_RECOVERY" in model_sql
    assert "MISSING_METADATA" in model_sql

    cw_sql = (DBT_ROOT / "models" / "soak" / "mart_soak_commerce_weather_daily.sql").read_text(
        encoding="utf-8"
    )
    assert "alias='cand_mart_soak_commerce_weather_daily'" in cw_sql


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
            "completeness_ok": True,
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
            "completeness_ok": True,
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
            "completeness_ok": True,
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

    for row in rows:
        row["expected_controls_json"] = '{"commerce_orders":120,"weather_rows":3}'
        row["actual_controls_json"] = '{"commerce_orders":120,"weather_rows":3}'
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
    assert "ILLUSTRATIVE DRY-RUN (RENDERED \u2014 NOT LIVE DATA)" in rendered_text
    assert "\u00e2\u20ac" not in rendered_text
    assert "LIVE SOAK TELEMETRY" not in rendered_text
    ET.fromstring(rendered_text)

    repo_chart = ROOT / "docs" / "evidence" / "m5" / "slo_chart_RENDERED.svg"
    assert repo_chart.is_file()
    repo_text = repo_chart.read_text(encoding="utf-8")
    assert "\u00e2\u20ac" not in repo_text
    assert repo_text == write_illustrative_slo_chart(
        tmp_path / "slo_chart_VERIFY.svg", date(2026, 12, 5)
    ).read_text(encoding="utf-8")
    ET.fromstring(repo_text)
    assert "RENDERED" in repo_chart.name
    assert render_slo_chart_svg(scorecard).startswith("<svg")


def test_f1_hostile_var_and_non_soak_target_isolation() -> None:
    dbt_project_text = (DBT_ROOT / "dbt_project.yml").read_text(encoding="utf-8")
    sources_text = (DBT_ROOT / "models" / "soak" / "sources.yml").read_text(encoding="utf-8")
    assert "m5_soak_enabled" not in dbt_project_text
    assert "m5_soak_enabled" not in sources_text

    # Hostile Jinja probe: enabled m5_soak node on dev/prod/ci_verify/m3_dev MUST raise compiler error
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


def _render_sqlite_parity_query(t0: date) -> tuple[str, list[str]]:
    raw_sql = (DBT_ROOT / "models" / "soak" / "mart_ops_slo_daily.sql").read_text(
        encoding="utf-8"
    )
    rendered = Environment().from_string(raw_sql).render(
        config=lambda **kw: "",
        source=lambda *args: "run_metadata",
        var=lambda *args: t0.isoformat(),
    )
    query = sqlglot.parse_one(rendered, read="bigquery")
    spine_sql = " UNION ALL ".join(
        f"SELECT '{(t0 + timedelta(days=i)).isoformat()}' AS soak_date, "
        f"'{(t0 + timedelta(days=i)).isoformat()} 02:00:00.000000' AS authoritative_window_start_utc, "
        f"'{(t0 + timedelta(days=i)).isoformat()} 03:00:00.000000' AS authoritative_slo_deadline_utc"
        for i in range(14)
    )
    query.args["with_"].expressions[0].set("this", sqlglot.parse_one(spine_sql, read="sqlite"))
    columns = [expr.name for expr in query.args["with_"].expressions[1].this.expressions]
    # SQLite CAST clamps overflow, unlike BigQuery SAFE_CAST. Preserve the
    # production predicate, replacing only this bounded primitive explicitly.
    assert all(
        node.args["to"].is_type(sql_exp.DataType.Type.BIGINT)
        for node in query.find_all(sql_exp.TryCast)
    )
    query = query.transform(
        lambda node: sql_exp.Anonymous(this="bounded_int64", expressions=[node.this.copy()])
        if isinstance(node, sql_exp.TryCast)
        else node
    )
    return query.sql(dialect="sqlite"), columns


def _sqlite_parity_connection() -> sqlite3.Connection:
    db = sqlite3.connect(":memory:")
    db.row_factory = sqlite3.Row

    def regexp(pattern: str, value: object) -> bool:
        # Keep the independently implemented SQL grammar tied to the one rule.
        assert pattern == CONTROL_OBJECT_PATTERN
        return isinstance(value, str) and re.fullmatch(pattern, value) is not None

    def bounded_int64(value: object) -> int | None:
        # CASE has already excluded non-integer JSON tokens. This is not a
        # general-purpose emulation of all BigQuery casting semantics.
        return value if type(value) is int and 0 <= value <= INT64_MAX else None

    db.create_function("regexp", 2, regexp)
    db.create_function("bounded_int64", 1, bounded_int64)
    assert db.execute("SELECT bounded_int64(?)", (str(INT64_MAX + 1),)).fetchone()[0] is None
    return db


def _normalize_sql_value(value: object) -> object:
    if isinstance(value, str) and len(value) > 10 and value[4] == "-" and value[10] in ("T", " "):
        try:
            return (
                datetime.fromisoformat(value.replace("Z", "+00:00"))
                .astimezone(timezone.utc)
                .strftime("%Y-%m-%d %H:%M:%S.%f")
            )
        except ValueError:
            pass
    return value


def test_f4_f5_f9_shared_edge_case_slo_parity_and_14_row_unit_test_expectations() -> None:
    t0 = date(2026, 12, 5)
    valid_exp_json = json.dumps({"commerce_orders": 120, "weather_rows": 3})
    valid_act_json = json.dumps({"commerce_orders": 120, "weather_rows": 3})
    zero_weather_act_json = json.dumps({"commerce_orders": 120, "weather_rows": 0})
    deadlines = [compute_slo_deadline(t0 + timedelta(days=i))[1] for i in range(14)]

    # ONE shared fixture table testing NULL completeness, contradictory controls (flag=True), normal, shifted/null deadlines, boundary & late cases against BOTH SQL and Python.
    shared_fixture = [
        # D0: Normal row at exact 10:00:00 ICT + null stored deadline -> GOOD in BOTH
        (
            "GOOD",
            True,
            {
                "run_id": "r0",
                "dag_run_id": "scheduled__d0",
                "logical_date": t0.isoformat(),
                "business_date": (t0 - timedelta(days=1)).isoformat(),
                "run_classification": "SCHEDULED",
                "slo_qualifying": True,
                "is_late_recovery": False,
                "published_at": deadlines[0].isoformat(),
                "slo_deadline_utc": None,
                "completeness_ok": True,
                "expected_controls_json": valid_exp_json,
                "actual_controls_json": valid_act_json,
                "enforced_safety_verdict": "PASS",
                "shadow_dq_verdict": "PASS",
                "publication_version": "v0",
                "status": "SUCCESS",
                "billed_bytes": 100,
                "estimated_cost_usd": 0.01,
            },
        ),
        # D1: Normal on-time row -> GOOD in BOTH
        (
            "GOOD",
            False,
            {
                "run_id": "r1",
                "dag_run_id": "scheduled__d1",
                "logical_date": (t0 + timedelta(days=1)).isoformat(),
                "business_date": t0.isoformat(),
                "run_classification": "SCHEDULED",
                "slo_qualifying": True,
                "is_late_recovery": False,
                "published_at": (deadlines[1] - timedelta(minutes=20)).isoformat(),
                "slo_deadline_utc": deadlines[1].isoformat(),
                "completeness_ok": True,
                "expected_controls_json": valid_exp_json,
                "actual_controls_json": valid_act_json,
                "enforced_safety_verdict": "PASS",
                "shadow_dq_verdict": "PASS",
                "publication_version": "v1",
                "status": "SUCCESS",
                "billed_bytes": 100,
                "estimated_cost_usd": 0.01,
            },
        ),
        # D2: NULL completeness_ok with matching controls -> BAD in BOTH (R1/F5 rule)
        (
            "BAD_GATE_OR_TIMEOUT",
            False,
            {
                "run_id": "r2",
                "dag_run_id": "scheduled__d2",
                "logical_date": (t0 + timedelta(days=2)).isoformat(),
                "business_date": (t0 + timedelta(days=1)).isoformat(),
                "run_classification": "SCHEDULED",
                "slo_qualifying": True,
                "is_late_recovery": False,
                "published_at": (deadlines[2] - timedelta(minutes=15)).isoformat(),
                "slo_deadline_utc": deadlines[2].isoformat(),
                "completeness_ok": None,
                "expected_controls_json": valid_exp_json,
                "actual_controls_json": valid_act_json,
                "enforced_safety_verdict": "PASS",
                "shadow_dq_verdict": "PASS",
                "publication_version": "v2",
                "status": "SUCCESS",
                "billed_bytes": 100,
                "estimated_cost_usd": 0.01,
            },
        ),
        # D3: completeness_ok=True BUT contradictory zero-weather controls -> BAD in BOTH (R1/F5 rule)
        (
            "BAD_GATE_OR_TIMEOUT",
            False,
            {
                "run_id": "r3",
                "dag_run_id": "scheduled__d3",
                "logical_date": (t0 + timedelta(days=3)).isoformat(),
                "business_date": (t0 + timedelta(days=2)).isoformat(),
                "run_classification": "SCHEDULED",
                "slo_qualifying": True,
                "is_late_recovery": False,
                "published_at": (deadlines[3] - timedelta(minutes=15)).isoformat(),
                "slo_deadline_utc": deadlines[3].isoformat(),
                "completeness_ok": True,
                "expected_controls_json": valid_exp_json,
                "actual_controls_json": zero_weather_act_json,
                "enforced_safety_verdict": "PASS",
                "shadow_dq_verdict": "PASS",
                "publication_version": "v3",
                "status": "SUCCESS",
                "billed_bytes": 100,
                "estimated_cost_usd": 0.01,
            },
        ),
        # D4: completeness_ok=True BUT missing actual controls while expected present -> BAD in BOTH
        (
            "BAD_GATE_OR_TIMEOUT",
            False,
            {
                "run_id": "r4",
                "dag_run_id": "scheduled__d4",
                "logical_date": (t0 + timedelta(days=4)).isoformat(),
                "business_date": (t0 + timedelta(days=3)).isoformat(),
                "run_classification": "SCHEDULED",
                "slo_qualifying": True,
                "is_late_recovery": False,
                "published_at": (deadlines[4] - timedelta(minutes=15)).isoformat(),
                "slo_deadline_utc": deadlines[4].isoformat(),
                "completeness_ok": True,
                "expected_controls_json": valid_exp_json,
                "actual_controls_json": None,
                "enforced_safety_verdict": "PASS",
                "shadow_dq_verdict": "PASS",
                "publication_version": "v4",
                "status": "SUCCESS",
                "billed_bytes": 100,
                "estimated_cost_usd": 0.01,
            },
        ),
        # D5: completeness_ok=False explicitly -> BAD_GATE_OR_TIMEOUT in BOTH
        (
            "BAD_GATE_OR_TIMEOUT",
            False,
            {
                "run_id": "r5",
                "dag_run_id": "scheduled__d5",
                "logical_date": (t0 + timedelta(days=5)).isoformat(),
                "business_date": (t0 + timedelta(days=4)).isoformat(),
                "run_classification": "SCHEDULED",
                "slo_qualifying": True,
                "is_late_recovery": False,
                "published_at": (deadlines[5] - timedelta(minutes=10)).isoformat(),
                "slo_deadline_utc": deadlines[5].isoformat(),
                "completeness_ok": False,
                "expected_controls_json": valid_exp_json,
                "actual_controls_json": valid_act_json,
                "enforced_safety_verdict": "PASS",
                "shadow_dq_verdict": "PASS",
                "publication_version": "v5",
                "status": "SUCCESS",
                "billed_bytes": 100,
                "estimated_cost_usd": 0.01,
            },
        ),
        # D6: Shifted stored deadline (11:00 ICT) + 10:30 publish + stale is_late_recovery=False -> BAD_LATE_RECOVERY
        (
            "BAD_LATE_RECOVERY",
            True,
            {
                "run_id": "r6",
                "dag_run_id": "scheduled__d6",
                "logical_date": (t0 + timedelta(days=6)).isoformat(),
                "business_date": (t0 + timedelta(days=5)).isoformat(),
                "run_classification": "SCHEDULED",
                "slo_qualifying": True,
                "is_late_recovery": False,
                "published_at": (deadlines[6] + timedelta(minutes=30)).isoformat(),
                "slo_deadline_utc": (deadlines[6] + timedelta(hours=1)).isoformat(),
                "completeness_ok": True,
                "expected_controls_json": valid_exp_json,
                "actual_controls_json": valid_act_json,
                "enforced_safety_verdict": "PASS",
                "shadow_dq_verdict": "PASS",
                "publication_version": "v6",
                "status": "SUCCESS",
                "billed_bytes": 100,
                "estimated_cost_usd": 0.01,
            },
        ),
        # D7: Shifted stored deadline (11:00 ICT) + early 09:50 publish -> rejected as inconsistent stored deadline
        (
            "BAD_GATE_OR_TIMEOUT",
            True,
            {
                "run_id": "r7",
                "dag_run_id": "scheduled__d7",
                "logical_date": (t0 + timedelta(days=7)).isoformat(),
                "business_date": (t0 + timedelta(days=6)).isoformat(),
                "run_classification": "SCHEDULED",
                "slo_qualifying": True,
                "is_late_recovery": False,
                "published_at": (deadlines[7] - timedelta(minutes=10)).isoformat(),
                "slo_deadline_utc": (deadlines[7] + timedelta(hours=1)).isoformat(),
                "completeness_ok": True,
                "expected_controls_json": valid_exp_json,
                "actual_controls_json": valid_act_json,
                "enforced_safety_verdict": "PASS",
                "shadow_dq_verdict": "PASS",
                "publication_version": "v7",
                "status": "SUCCESS",
                "billed_bytes": 100,
                "estimated_cost_usd": 0.01,
            },
        ),
        # D8: 10:00:01 ICT -> BAD_LATE_RECOVERY
        (
            "BAD_LATE_RECOVERY",
            False,
            {
                "run_id": "r8",
                "dag_run_id": "scheduled__d8",
                "logical_date": (t0 + timedelta(days=8)).isoformat(),
                "business_date": (t0 + timedelta(days=7)).isoformat(),
                "run_classification": "SCHEDULED",
                "slo_qualifying": True,
                "is_late_recovery": False,
                "published_at": (deadlines[8] + timedelta(seconds=1)).isoformat(),
                "slo_deadline_utc": deadlines[8].isoformat(),
                "completeness_ok": True,
                "expected_controls_json": valid_exp_json,
                "actual_controls_json": valid_act_json,
                "enforced_safety_verdict": "PASS",
                "shadow_dq_verdict": "PASS",
                "publication_version": "v8",
                "status": "SUCCESS",
                "billed_bytes": 100,
                "estimated_cost_usd": 0.01,
            },
        ),
    ]

    # Extend the SAME persisted-row fixture for F5, retaining all original
    # expected business values. Missing/invalid counters can never be GOOD.
    edge_payloads = [
        (json.dumps({"commerce_orders": 120, "weather_rows": None}), valid_act_json),
        ("{}", "{}"),
        (json.dumps({"commerce_orders": 120, "weather_rows": 3, "extra": 1}), valid_act_json),
        (valid_exp_json, json.dumps({"commerce_orders": 120, "weather_rows": INT64_MAX + 1})),
        ("{not json}", valid_act_json),
    ]
    for expected_json, actual_json in edge_payloads:
        idx = len(shared_fixture)
        day = t0 + timedelta(days=idx)
        shared_fixture.append(("BAD_GATE_OR_TIMEOUT", False, {
            **shared_fixture[0][2],
            "run_id": f"invalid-control-{idx}",
            "logical_date": day.isoformat(),
            "published_at": (deadlines[idx] - timedelta(minutes=10)).isoformat(),
            "slo_deadline_utc": deadlines[idx].isoformat(),
            "expected_controls_json": expected_json,
            "actual_controls_json": actual_json,
        }))
    assert len(shared_fixture) == 14

    # Direct Python helper checks for null flag & decoded contradictory controls
    complete = {"commerce_orders": 120, "weather_rows": 3}
    assert evaluate_run_completeness(complete, complete, explicit_flag=None) is False
    assert evaluate_run_completeness(complete, {**complete, "weather_rows": 0}, explicit_flag=True) is False
    assert evaluate_run_completeness(complete, complete, explicit_flag=True) is True

    raw_rows = [row for _, _, row in shared_fixture]
    py_scorecard = evaluate_soak_scorecard(t0, raw_rows)

    sql_query, columns = _render_sqlite_parity_query(t0)
    db = _sqlite_parity_connection()
    db.execute(f"CREATE TABLE run_metadata ({', '.join(columns)})")
    for row in raw_rows:
        db.execute(
            f"INSERT INTO run_metadata VALUES ({', '.join('?' for _ in columns)})",
            [_normalize_sql_value(row.get(col)) for col in columns],
        )
    sql_rows = [dict(r) for r in db.execute(sql_query)]
    assert len(sql_rows) == 14

    # Every day D0..D13 MUST match identically between transpiled production SQL and Python!
    for day_idx in range(14):
        py_day = py_scorecard.days[day_idx]
        sql_day = sql_rows[day_idx]
        assert bool(sql_day["is_good_slo_day"]) == py_day.is_good_slo_day, f"day {day_idx}"
        assert sql_day["scheduled_day_status"] == py_day.scheduled_day_status, f"day {day_idx}"
        assert bool(sql_day["deadline_mismatch"]) == py_day.deadline_mismatch, f"day {day_idx}"
        if day_idx < len(shared_fixture):
            expected_status, expected_mismatch, _ = shared_fixture[day_idx]
            assert py_day.scheduled_day_status == expected_status
            assert py_day.deadline_mismatch is expected_mismatch
        else:
            assert py_day.scheduled_day_status == "MISSING_METADATA"

    # Verify decoded contradictory controls in Python also match serialized contradiction
    py_decoded_contradiction = evaluate_soak_scorecard(
        t0,
        [
            {
                **shared_fixture[0][2],
                "slo_deadline_utc": deadlines[0].isoformat(),
                "expected_controls_json": None,
                "actual_controls_json": None,
                "expected_controls": {"commerce_orders": 120, "weather_rows": 3},
                "actual_controls": {"commerce_orders": 120, "weather_rows": 0},
                "completeness_ok": True,
            }
        ],
    )
    assert py_decoded_contradiction.days[0].scheduled_day_status == "BAD_GATE_OR_TIMEOUT"

    # Execute actual 14-row _m5_soak_unit_tests.yml fixture against both transpiled SQL and Python
    unit_doc = yaml.safe_load(
        (DBT_ROOT / "models" / "soak" / "_m5_soak_unit_tests.yml").read_text(encoding="utf-8")
    )
    unit_given = unit_doc["unit_tests"][0]["given"][0]["rows"]
    expect_rows = unit_doc["unit_tests"][0]["expect"]["rows"]
    assert len(expect_rows) == 14
    db_unit = _sqlite_parity_connection()
    db_unit.execute(f"CREATE TABLE run_metadata ({', '.join(columns)})")
    for row in unit_given:
        db_unit.execute(
            f"INSERT INTO run_metadata VALUES ({', '.join('?' for _ in columns)})",
            [_normalize_sql_value(row.get(col)) for col in columns],
        )
    sql_unit_rows = [dict(r) for r in db_unit.execute(sql_query)]
    assert len(sql_unit_rows) == 14
    py_unit = evaluate_soak_scorecard(t0, unit_given)
    for i, (exp, sql_r) in enumerate(zip(expect_rows, sql_unit_rows)):
        assert bool(sql_r["is_good_slo_day"]) is exp["is_good_slo_day"], f"SQL row {i}"
        assert sql_r["scheduled_day_status"] == exp["scheduled_day_status"], f"SQL row {i}"
        assert sql_r["shadow_dq_verdict"] == exp["shadow_dq_verdict"], f"SQL row {i}"
        assert sql_r["late_recovery_count"] == exp["late_recovery_count"], f"SQL row {i}"
        assert sql_r["drill_runs_count"] == exp["drill_runs_count"], f"SQL row {i}"
        assert sql_r["cumulative_bad_days"] == exp["cumulative_bad_days"], f"SQL row {i}"
        assert py_unit.days[i].is_good_slo_day is exp["is_good_slo_day"], f"Py row {i}"
        assert py_unit.days[i].scheduled_day_status == exp["scheduled_day_status"], f"Py row {i}"
        assert py_unit.days[i].shadow_dq_verdict == exp["shadow_dq_verdict"], f"Py row {i}"
        assert py_unit.days[i].late_recovery_count == exp["late_recovery_count"], f"Py row {i}"
        assert py_unit.days[i].drill_runs_count == exp["drill_runs_count"], f"Py row {i}"
    assert [r["cumulative_bad_days"] for r in expect_rows] == list(range(14))
    assert expect_rows[0]["scheduled_day_status"] == "GOOD"
    assert expect_rows[1]["scheduled_day_status"] == "BAD_LATE_RECOVERY"
    assert all(r["scheduled_day_status"] == "MISSING_METADATA" for r in expect_rows[2:])


@pytest.mark.parametrize(
    ("actual_json", "published_at", "expected_status"),
    [
        # Exceeds both INT64 and Python's JSON integer-token limit: fail before parsing.
        ('{"commerce_orders":120,"weather_rows":' + ('9' * 5000) + '}', "02:50:00Z", "BAD_GATE_OR_TIMEOUT"),
        # 15-digit upper bound passes; 16 digits fails closed in both SQL regex and Python.
        ('{"commerce_orders":120,"weather_rows":999999999999999}', "02:50:00Z", "GOOD"),
        ('{"commerce_orders":120,"weather_rows":1000000000000000}', "02:50:00Z", "BAD_GATE_OR_TIMEOUT"),
        ('{"commerce_orders":120,"weather_rows":3.0}', "02:50:00Z", "BAD_GATE_OR_TIMEOUT"),
        ('{"commerce_orders":120,"weather_rows":true}', "02:50:00Z", "BAD_GATE_OR_TIMEOUT"),
        ('{"commerce_orders":120,"weather_rows":"3"}', "02:50:00Z", "BAD_GATE_OR_TIMEOUT"),
        ('{"commerce_orders":120,"weather_rows":3,"weather_rows":0}', "02:50:00Z", "BAD_GATE_OR_TIMEOUT"),
        (' { "weather_rows":3, "commerce_orders":120 } ', "02:50:00Z", "GOOD"),
        # Lower bound >= 09:00:00 ICT (02:00:00Z); pre-window timestamps fail closed.
        ('{"commerce_orders":120,"weather_rows":3}', "2026-12-04T23:59:59Z", "BAD_GATE_OR_TIMEOUT"),
        ('{"commerce_orders":120,"weather_rows":3}', "2026-12-05T01:59:59.999999Z", "BAD_GATE_OR_TIMEOUT"),
        ('{"commerce_orders":120,"weather_rows":3}', "02:00:00Z", "GOOD"),
        ('{"commerce_orders":120,"weather_rows":3}', "03:00:00.000001Z", "BAD_LATE_RECOVERY"),
    ],
)
def test_f5_bounded_json_and_microsecond_semantics(
    actual_json: str, published_at: str, expected_status: str
) -> None:
    """Same fixture through both consumers; invalid JSON tokens never reach extraction."""
    t0 = date(2026, 12, 5)
    resolved_pub = published_at if "T" in published_at else f"2026-12-05T{published_at}"
    row = {
        "run_id": "bounded-json", "logical_date": t0.isoformat(),
        "run_classification": "SCHEDULED", "status": "SUCCESS",
        "slo_qualifying": True, "is_late_recovery": False, "completeness_ok": True,
        "published_at": resolved_pub,
        "slo_deadline_utc": "2026-12-05T03:00:00Z",
        "expected_controls_json": '{"commerce_orders":120,"weather_rows":3}',
        "actual_controls_json": actual_json, "enforced_safety_verdict": "PASS",
    }
    py_day = evaluate_soak_scorecard(t0, [row]).days[0]
    query, columns = _render_sqlite_parity_query(t0)
    db = _sqlite_parity_connection()
    db.execute(f"CREATE TABLE run_metadata ({', '.join(columns)})")
    db.execute(
        f"INSERT INTO run_metadata VALUES ({', '.join('?' for _ in columns)})",
        [_normalize_sql_value(row.get(col)) for col in columns],
    )
    sql_rows = db.execute(query).fetchall()
    assert len(sql_rows) == 14
    assert sql_rows[0]["scheduled_day_status"] == py_day.scheduled_day_status == expected_status


def test_n3_n4_primary_ordering_and_strict_bool_parity() -> None:
    """Same instant in different TZ spellings ties identically; strict bool checks fail closed."""
    t0 = date(2026, 12, 5)
    base_row = {
        "dag_run_id": "scheduled__2026-12-05T02:00:00",
        "logical_date": t0.isoformat(),
        "business_date": (t0 - timedelta(days=1)).isoformat(),
        "run_classification": "SCHEDULED",
        "slo_qualifying": True,
        "is_late_recovery": False,
        "published_at": "2026-12-05T02:45:00Z",
        "completeness_ok": True,
        "expected_controls_json": '{"commerce_orders":120,"weather_rows":3}',
        "actual_controls_json": '{"commerce_orders":120,"weather_rows":3}',
        "enforced_safety_verdict": "PASS",
        "shadow_dq_verdict": "PASS",
    }
    tie_rows = [
        {
            **base_row,
            "run_id": "attempt_earlier",
            "slo_deadline_utc": "2026-12-05T10:00:00+07:00",
            "ended_at": "2026-12-05T02:20:00Z",
            "status": "FAILED",
        },
        {
            **base_row,
            "run_id": "attempt_latest",
            "slo_deadline_utc": "2026-12-05T03:00:00Z",
            "ended_at": "2026-12-05T02:45:00Z",
            "status": "SUCCESS",
        },
        {
            **base_row,
            "run_id": "attempt_null_deadline",
            "slo_deadline_utc": None,
            "ended_at": "2026-12-05T02:59:00Z",
            "status": "FAILED",
        },
    ]
    py_day = evaluate_soak_scorecard(t0, tie_rows).days[0]
    query, columns = _render_sqlite_parity_query(t0)
    db = _sqlite_parity_connection()
    db.execute(f"CREATE TABLE run_metadata ({', '.join(columns)})")
    for row in tie_rows:
        db.execute(
            f"INSERT INTO run_metadata VALUES ({', '.join('?' for _ in columns)})",
            [_normalize_sql_value(row.get(col)) for col in columns],
        )
    sql_day = db.execute(query).fetchone()
    assert sql_day["scheduled_run_id"] == "attempt_latest"
    assert py_day.scheduled_day_status == sql_day["scheduled_day_status"] == "GOOD"

    # Strict bool enforcement in Python: string "false" is never treated as qualifying or non-late.
    str_qualifying = evaluate_soak_scorecard(
        t0,
        [{**tie_rows[1], "slo_qualifying": "false"}],
    ).days[0]
    assert str_qualifying.scheduled_day_status == "BAD_GATE_OR_TIMEOUT"
    assert str_qualifying.is_good_slo_day is False

    str_late = evaluate_soak_scorecard(
        t0,
        [{**tie_rows[1], "is_late_recovery": "false"}],
    ).days[0]
    assert str_late.scheduled_day_status == "BAD_LATE_RECOVERY"
    assert str_late.late_recovery_count == 1
    assert str_late.is_good_slo_day is False

    # None preserves SQL COALESCE(NULL, FALSE) parity.
    none_late = evaluate_soak_scorecard(
        t0,
        [{**tie_rows[1], "is_late_recovery": None}],
    ).days[0]
    assert none_late.scheduled_day_status == "GOOD"
    assert none_late.late_recovery_count == 0


def _find_unit_test_row_key_mismatches(doc: Mapping[str, Any], source_label: str) -> list[str]:
    """Return key-order (expect) or key-set (given) mismatches for dict-format dbt unit-test rows."""
    errors: list[str] = []
    for ut in doc.get("unit_tests") or []:
        test_name = ut.get("name", "<unnamed>")
        row_sets: list[tuple[str, Any, bool]] = [
            (f"given[{g.get('input')}]", g.get("rows"), False)
            for g in ut.get("given", [])
            if g.get("format", "dict") == "dict"
        ]
        exp = ut.get("expect", {})
        if exp.get("format", "dict") == "dict":
            row_sets.append(("expect", exp.get("rows"), True))
        for section, rows, check_order in row_sets:
            if not isinstance(rows, list) or not rows:
                continue
            expected_order = list(rows[0].keys())
            expected_keys = set(expected_order)
            for idx, row in enumerate(rows[1:], start=1):
                row_order = list(row.keys())
                row_keys = set(row_order)
                if row_keys != expected_keys:
                    errors.append(
                        f"{source_label} :: {test_name} {section} row {idx} key mismatch: "
                        f"missing={sorted(expected_keys - row_keys)}, "
                        f"extra={sorted(row_keys - expected_keys)}"
                    )
                elif check_order and row_order != expected_order:
                    errors.append(
                        f"{source_label} :: {test_name} {section} row {idx} key order mismatch: "
                        f"expected={expected_order}, actual={row_order}"
                    )
    return errors


def test_all_dbt_unit_tests_have_consistent_row_key_sets() -> None:
    """Dict-format expect rows must match key order (positional UNION ALL); given rows must match key set."""
    unit_test_files: list[Path] = []
    mismatches: list[str] = []
    for yml_path in sorted((DBT_ROOT / "models").rglob("*.yml")):
        doc = yaml.safe_load(yml_path.read_text(encoding="utf-8"))
        if not isinstance(doc, dict) or not doc.get("unit_tests"):
            continue
        unit_test_files.append(yml_path)
        mismatches.extend(
            _find_unit_test_row_key_mismatches(doc, str(yml_path.relative_to(ROOT)))
        )
    assert mismatches == [], "\n".join(mismatches)
    assert (DBT_ROOT / "models" / "soak" / "_m5_soak_unit_tests.yml") in unit_test_files
    # Negative control 1: mismatched expect key set fails.
    bad_set_doc = {
        "unit_tests": [
            {
                "name": "bad_expect_set",
                "given": [{"input": "ref('x')", "rows": [{"a": 1}, {"a": 2}]}],
                "expect": {"rows": [{"c": 1, "d": 2}, {"c": 3}]},
            }
        ]
    }
    assert len(_find_unit_test_row_key_mismatches(bad_set_doc, "synthetic.yml")) == 1
    # Negative control 2: same keys in different order in expect fails (get_expected_sql is positional).
    bad_order_doc = {
        "unit_tests": [
            {
                "name": "bad_expect_order",
                "given": [{"input": "ref('x')", "rows": [{"a": 1, "b": 2}, {"b": 4, "a": 3}]}],
                "expect": {"rows": [{"c": 1, "d": 2}, {"d": 4, "c": 3}]},
            }
        ]
    }
    order_errs = _find_unit_test_row_key_mismatches(bad_order_doc, "synthetic.yml")
    assert len(order_errs) == 1 and "expect row 1 key order mismatch" in order_errs[0]
    # Note: given row key order was intentionally allowed above because get_fixture_sql updates default_row by column name.
