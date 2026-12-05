"""Positive and negative fixture tests for all M5.3 (C-R1..C-R4) reliability actions."""
from __future__ import annotations

import datetime as datetime_mod
import json
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import pandas as pd
import pytest
import yaml
from jinja2 import Environment

from dataforge.dq import gate as gate_module
from dataforge.dq.data_diff import (
    CHECK_ID as DATA_DIFF_CHECK_ID,
)
from dataforge.dq.data_diff import (
    build_tolerant_mart_diff_sql,
    compare_weather_mart_rows,
    evaluate_counts,
)
from dataforge.dq.gate import run_landing_gate
from dataforge.dq.idempotency import (
    IDEMPOTENCY_CHECK_ID,
    MemoryIdempotencyStore,
    canonical_landing_payload_sha256,
    record_landed_request_ids,
)
from dataforge.dq.notifications import (
    MemoryAlertStateStore,
    MemoryDigestSink,
    NotificationRouter,
    SlackWebhookNotifier,
)
from dataforge.dq.observability import (
    CloudLoggingEventSink,
    DQEvent,
    deliver_alerts,
    dq_events_from_results,
    evaluate_slo_freshness_event,
)
from dataforge.dq.overrides import (
    DEFAULT_OVERRIDES_PATH,
    NON_OVERRIDABLE_CHECK_IDS,
    CheckOverride,
    OverrideValidationError,
    apply_check_override,
    build_override_map,
    export_dbt_overrides_payload,
    load_check_overrides,
    parse_override_entry,
    reject_global_rollback,
)
from dataforge.dq.overrides import (
    main as overrides_cli_main,
)
from dataforge.dq.results import BigQueryResultSink, MemoryResultSink, make_result
from dataforge.dq.wap import initialize_published, write_audit_publish
from scripts import w9_pr_lifecycle, week9_fault_inject
from scripts.week9_pii_guard import scan_manifest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "deploy" / "dataops_toolbox"))
from deploy.dataops_toolbox import week9_live_faults  # noqa: E402
from tests.week9.faults.cases import mutate_landing_frame  # noqa: E402

CAPTURE = ROOT / "tests" / "week9" / "faults" / "weather_7date_slice.parquet"
ICT = ZoneInfo("Asia/Ho_Chi_Minh")
NOW_FIXED = datetime(2026, 12, 5, 3, 0, tzinfo=timezone.utc)  # 10:00 ICT


@pytest.fixture
def clean_frame() -> pd.DataFrame:
    return pd.read_parquet(CAPTURE)


# ---------------------------------------------------------------------------
# C-R1: A2 per-check override (must run first)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("check_id", ["M5-A2-OVERRIDE-001"], ids=lambda v: v)
def test_a2_checked_in_override_file_is_valid_and_empty_by_default(check_id: str) -> None:
    del check_id
    assert load_check_overrides(DEFAULT_OVERRIDES_PATH) == {}


@pytest.mark.parametrize("check_id", ["M5-A2-OVERRIDE-001"], ids=lambda v: v)
def test_a2_per_check_override_downgrades_one_check_and_audits_in_dq_results(
    check_id: str,
    clean_frame: pd.DataFrame,
) -> None:
    del check_id
    frame = mutate_landing_frame("F04", clean_frame)  # province_id = SG (P1 fail)
    sink = MemoryResultSink()
    override = CheckOverride(
        check_id="G1.LANDING.PROVINCE_DOMAIN",
        action="downgrade_p2",
        reason="Temporary vendor province code rollout under review",
        owner="data-eng-oncall",
        issue="RFC-001#A2",
        reviewed_at=NOW_FIXED - timedelta(hours=1),
        expires_at=NOW_FIXED + timedelta(days=5),
    )

    report = run_landing_gate(
        frame,
        dataset="w9_drill",
        observation_date=date(2026, 12, 5),
        enforce="block",
        result_sink=sink,
        overrides=[override],
        now_utc=NOW_FIXED,
    )

    assert report.blocked is False
    domain_row = next(r for r in report.results if r.check_id == "G1.LANDING.PROVINCE_DOMAIN")
    assert domain_row.severity == "P2"
    assert domain_row.status == "WARN"
    observed = json.loads(domain_row.observed)
    assert observed["override_applied"] is True
    assert observed["original_severity"] == "P1"
    assert observed["effective_severity"] == "P2"
    assert observed["override_owner"] == "data-eng-oncall"
    assert observed["override_issue"] == "RFC-001#A2"
    assert observed["publish_action"] == "PUBLISH_WITH_WARNING"

    # A per-check override on PROVINCE_DOMAIN must NOT suppress an unrelated P1 check (e.g. F01).
    f01_frame = mutate_landing_frame("F01", clean_frame)
    f01_report = run_landing_gate(
        f01_frame,
        dataset="w9_drill",
        observation_date=date(2026, 12, 5),
        enforce="block",
        result_sink=MemoryResultSink(),
        overrides=[override],
        now_utc=NOW_FIXED,
    )
    assert f01_report.blocked is True


@pytest.mark.parametrize("check_id", ["M5-A2-OVERRIDE-NEGATIVE"], ids=lambda v: v)
def test_a2_rejects_expired_over_7d_missing_owner_and_global_rollback(
    check_id: str,
    tmp_path: Path,
    clean_frame: pd.DataFrame,
) -> None:
    del check_id
    base = {
        "check_id": "G1.LANDING.PROVINCE_DOMAIN",
        "action": "downgrade_p2",
        "reason": "Temporary vendor issue",
        "owner": "oncall",
        "issue": "#99",
        "reviewed_at": "2026-12-05T00:00:00Z",
        "expires_at": "2026-12-11T00:00:00Z",
    }
    assert parse_override_entry(base, now=NOW_FIXED).owner == "oncall"

    with pytest.raises(OverrideValidationError, match="7-day"):
        parse_override_entry({**base, "expires_at": "2026-12-13T00:00:00Z"}, now=NOW_FIXED)

    with pytest.raises(OverrideValidationError, match="expired"):
        parse_override_entry({**base, "expires_at": "2026-12-05T02:00:00Z"}, now=NOW_FIXED)

    with pytest.raises(OverrideValidationError, match="owner"):
        parse_override_entry({**base, "owner": "  "}, now=NOW_FIXED)

    with pytest.raises(OverrideValidationError, match="issue"):
        parse_override_entry({**base, "issue": ""}, now=NOW_FIXED)

    for global_target in ("*", "ALL", "DQ_ENFORCE=warn", "G1.*"):
        with pytest.raises(OverrideValidationError, match="global switches"):
            reject_global_rollback(global_target)
        with pytest.raises(OverrideValidationError):
            parse_override_entry({**base, "check_id": global_target}, now=NOW_FIXED)

    with pytest.raises(OverrideValidationError, match="duplicate"):
        build_override_map([base, base], now=NOW_FIXED)

    # F1: Safety/schema/grain/row-count/isolation check IDs are NEVER overridable (load OR gate time).
    for protected_id in (
        "G1.LANDING.SCHEMA",
        "G1.LANDING.GRAIN_UNIQUE",
        "G1.LANDING.PROVINCE_ID_NOT_NULL",
        "G1.LANDING.ROWS_PER_DATE",
        "G1.LANDING.IDEMPOTENCY_REPLAY",
        "CI.PII.PUBLIC_MART_GUARD",
        "CI.CONTRACT_BREAKING",
        "SAFETY_EMPTY_SOURCE",
        "SAFETY_DUPLICATE_PK",
    ):
        assert protected_id in NON_OVERRIDABLE_CHECK_IDS
        with pytest.raises(OverrideValidationError, match="non-overridable"):
            parse_override_entry({**base, "check_id": protected_id}, now=NOW_FIXED)

    # F1 probe reproduction: schema-drifted batch missing source_sha256 + override on SCHEMA must stay blocked.
    bad_schema_frame = clean_frame.drop(columns=["source_sha256"])
    schema_ov = CheckOverride(
        check_id="G1.LANDING.SCHEMA",
        action="downgrade_p2",
        reason="attempt bypass",
        owner="oncall",
        issue="#101",
        reviewed_at=NOW_FIXED - timedelta(hours=1),
        expires_at=NOW_FIXED + timedelta(days=5),
    )
    with pytest.raises(OverrideValidationError, match="non-overridable"):
        run_landing_gate(
            bad_schema_frame,
            dataset="w9_drill",
            observation_date=date(2026, 12, 5),
            enforce="block",
            result_sink=MemoryResultSink(),
            overrides=[schema_ov],
            now_utc=NOW_FIXED,
        )
    schema_res = make_result(
        run_id="r-f1",
        check_id="G1.LANDING.SCHEMA",
        layer="G1",
        severity="P1",
        status="FAIL",
        observed={"missing": "source_sha256"},
        threshold={},
        failing_rows=1,
        contract_version="1.0.0",
    )
    with pytest.raises(OverrideValidationError, match="non-overridable"):
        apply_check_override(schema_res, {"G1.LANDING.SCHEMA": schema_ov}, now=NOW_FIXED)

    # Empty batch or unblocked-forged GateReport with failed non-overridable check must still BLOCK in WAP.
    wap_root = tmp_path / "f1_sub" / "w9_drill"
    before_hash = initialize_published(wap_root, clean_frame)
    forged_report = SimpleNamespace(
        run_id="forged-run",
        layer="G1",
        dataset="w9_drill",
        observation_date="2026-12-05",
        enforce="block",
        blocked=False,
        results=(schema_res,),
    )
    pub = write_audit_publish(wap_root, "f1-schema-probe", bad_schema_frame, forged_report, result_sink=MemoryResultSink())  # type: ignore[arg-type]
    assert pub["action"] == "BLOCK"
    assert pub["gold_sha256_after"] == before_hash

    empty_report = run_landing_gate(
        clean_frame.iloc[0:0],
        dataset="w9_drill",
        observation_date=date(2026, 12, 5),
        enforce="block",
        result_sink=MemoryResultSink(),
    )
    assert empty_report.blocked is True
    assert empty_report.results[0].check_id == "SAFETY_EMPTY_SOURCE"

    # F2: dbt macro rejects raw var('dq_check_overrides'), validates expiry/7d/denylist vs run_started_at,
    # records override_reason, and keeps truthful severity/status in dq_results.
    macro_text = (ROOT / "dbt" / "dataforge" / "macros" / "dq_write_results.sql").read_text(
        encoding="utf-8"
    )
    a2_macro = (ROOT / "dbt" / "dataforge" / "macros" / "dq_a2_override.sql").read_text(
        encoding="utf-8"
    )
    assert "dq_check_overrides" in macro_text
    assert "dq_a2_override_observed" in macro_text
    assert "DATAFORGE_REVIEWED_OVERRIDES_JSON" in macro_text
    assert "override_applied" in a2_macro
    assert "override_reason" in a2_macro
    assert "override_expires_at" in a2_macro

    jinja_env = Environment()
    a2_mod = jinja_env.from_string(a2_macro).make_module(
        {
            "exceptions": SimpleNamespace(
                raise_compiler_error=lambda msg: (_ for _ in ()).throw(RuntimeError(msg))
            ),
            "modules": SimpleNamespace(datetime=datetime_mod),
            "run_started_at": NOW_FIXED,
        }
    )
    # Expired entry in dbt macro MUST raise compiler error.
    with pytest.raises(RuntimeError, match="expired"):
        a2_mod.dq_a2_override_observed(
            "fail",
            2,
            "dbt_ci_pr_77",
            "2026-12-05",
            {
                "source": "quality/gx/check_overrides.yml",
                "check_id": "G2.WEATHER.RAIN_PRECIP_CONSISTENCY",
                "action": "downgrade_p2",
                "owner": "oncall",
                "issue": "#99",
                "reason": "stale override",
                "reviewed_at": "2026-12-01T00:00:00Z",
                "expires_at": "2026-12-04T00:00:00Z",
            },
            "G2.WEATHER.RAIN_PRECIP_CONSISTENCY",
            "P1",
            NOW_FIXED,
        )
    # Raw entry without reviewed YAML provenance MUST raise compiler error.
    with pytest.raises(RuntimeError, match="quality/gx/check_overrides.yml"):
        a2_mod.dq_a2_override_observed(
            "fail",
            2,
            "dbt_ci_pr_77",
            "2026-12-05",
            {
                "owner": "oncall",
                "issue": "#99",
                "reason": "cli var",
                "reviewed_at": "2026-12-05T00:00:00Z",
                "expires_at": "2026-12-06T00:00:00Z",
            },
            "G2.WEATHER.RAIN_PRECIP_CONSISTENCY",
            "P1",
            NOW_FIXED,
        )
    # Denylisted check_id MUST raise compiler error.
    with pytest.raises(RuntimeError, match="non-overridable"):
        a2_mod.dq_a2_override_observed(
            "fail",
            1,
            "dbt_ci_pr_77",
            "2026-12-05",
            {
                "source": "quality/gx/check_overrides.yml",
                "check_id": "G1.LANDING.SCHEMA",
                "action": "downgrade_p2",
                "owner": "oncall",
                "issue": "#99",
                "reason": "bypass",
                "reviewed_at": "2026-12-05T00:00:00Z",
                "expires_at": "2026-12-06T00:00:00Z",
            },
            "G1.LANDING.SCHEMA",
            "P1",
            NOW_FIXED,
        )
    # Valid reviewed entry records override_reason + keeps truthful FALSE applied when test ran as fail/P1.
    ov_yaml = tmp_path / "valid_overrides.yml"
    ov_yaml.write_text(
        yaml.safe_dump({"version": 1, "overrides": [{**base, "check_id": "G2.WEATHER.RAIN_PRECIP_CONSISTENCY"}]}),
        encoding="utf-8",
    )
    exported = export_dbt_overrides_payload(ov_yaml, now=NOW_FIXED)
    assert overrides_cli_main(["--path", str(DEFAULT_OVERRIDES_PATH), "--emit-dbt-json"]) == 0
    rendered_obs = str(
        a2_mod.dq_a2_override_observed(
            "fail",
            2,
            "dbt_ci_pr_77",
            "2026-12-05",
            exported["G2.WEATHER.RAIN_PRECIP_CONSISTENCY"],
            "G2.WEATHER.RAIN_PRECIP_CONSISTENCY",
            "P1",
            NOW_FIXED,
        )
    )
    assert "Temporary vendor issue" in rendered_obs
    assert "FALSE AS override_applied" in rendered_obs
    assert "'P1' AS effective_severity" in rendered_obs


# ---------------------------------------------------------------------------
# C-R1: A1 freshness aligned to 10:00 ICT SLO
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("check_id", ["M5-A1-FRESHNESS-1000ICT"], ids=lambda v: v)
def test_a1_freshness_aligns_with_1000_ict_slo_positive_and_negative(check_id: str) -> None:
    del check_id
    sources = yaml.safe_load((ROOT / "dbt" / "dataforge" / "models" / "sources.yml").read_text(encoding="utf-8"))
    weather_src = next(s for s in sources["sources"] if s["name"] == "weather_mini3")
    freshness_cfg = weather_src["tables"][0]["config"]["freshness"]
    assert freshness_cfg["warn_after"] == {"count": 24, "period": "hour"}
    assert freshness_cfg["error_after"] == {"count": 26, "period": "hour"}

    run_d = date(2026, 12, 5)
    # Landed at 09:45 ICT, evaluated at 10:05 ICT -> PASS
    landed_on_time = datetime(2026, 12, 5, 9, 45, tzinfo=ICT).astimezone(timezone.utc)
    eval_after_slo = datetime(2026, 12, 5, 10, 5, tzinfo=ICT).astimezone(timezone.utc)
    pass_event = evaluate_slo_freshness_event(
        landed_on_time, dataset="w9_drill", run_date=run_d, run_id="r1", now_utc=eval_after_slo
    )
    assert pass_event.check_id == "G2.SOURCE.FRESHNESS"
    assert pass_event.status == "PASS"
    assert pass_event.threshold["slo_deadline_ict"] == "10:00 Asia/Ho_Chi_Minh"

    # Negative: yesterday's landing evaluated at 10:05 ICT -> P1 FAIL breaching 10:00 ICT SLO
    stale_landing = datetime(2026, 12, 4, 9, 30, tzinfo=ICT).astimezone(timezone.utc)
    fail_event = evaluate_slo_freshness_event(
        stale_landing, dataset="w9_drill", run_date=run_d, run_id="r2", now_utc=eval_after_slo
    )
    assert fail_event.status == "FAIL"
    assert fail_event.severity == "P1"
    assert fail_event.published is False

    # F11: Yesterday's publish at 09:10 ICT evaluated BEFORE today's 10:00 ICT deadline (09:30 ICT, age=24.33h)
    # must NOT emit a pre-deadline false P1.
    eval_before_slo = datetime(2026, 12, 5, 9, 30, tzinfo=ICT).astimezone(timezone.utc)
    yesterday_0910 = datetime(2026, 12, 4, 9, 10, tzinfo=ICT).astimezone(timezone.utc)
    pre_deadline_event = evaluate_slo_freshness_event(
        yesterday_0910, dataset="w9_drill", run_date=run_d, run_id="r3", now_utc=eval_before_slo
    )
    assert pre_deadline_event.status == "PASS"
    assert pre_deadline_event.severity == "P2"
    live_faults_text = (ROOT / "deploy" / "dataops_toolbox" / "week9_live_faults.py").read_text(
        encoding="utf-8"
    )
    assert "72 * 60 * 60" not in live_faults_text
    assert "26 * 60 * 60" in live_faults_text


# ---------------------------------------------------------------------------
# C-R1: A3 tolerant FLOAT64 + NULL parity data diff (required check)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("check_id", [DATA_DIFF_CHECK_ID], ids=lambda v: v)
def test_a3_tolerant_data_diff_respects_tolerance_and_null_parity(check_id: str) -> None:
    del check_id
    base = {
        "province_id": "HCM",
        "observation_date": "2026-11-05",
        "precipitation_mm": 0.0,
        "temp_max_c": 30.2,
        "rain_day": False,
        "precipitation_observed_days_7d": 7,
        "precipitation_7d_mm": 12.5,
        "temp_max_observed_days_30d": 30,
        "temp_max_30d_mean_c": None,
        "temp_max_30d_anomaly_c": None,
    }
    # PR #39 style IEEE-754 float jitter (30.199999999999996) + NULL == NULL -> PASS
    jitter = {**base, "temp_max_c": 30.199999999999996}
    clean_diff = compare_weather_mart_rows([base], [jitter])
    assert clean_diff.status == "PASS"
    assert clean_diff.passed is True

    # NULL vs 0.0 breaks strict NULL parity -> FAIL (must not pass!)
    null_mismatch = {**base, "temp_max_30d_mean_c": 0.0}
    parity_fail = compare_weather_mart_rows([base], [null_mismatch])
    assert parity_fail.status == "FAIL"
    assert parity_fail.passed is False
    assert parity_fail.value_mismatches == 1

    # F15/F10: row count mismatch and NaN comparisons must both FAIL identically in Python & SQL.
    f15_drift = {**base, "temp_max_c": 31.2}
    f15_fail = compare_weather_mart_rows([base], [f15_drift])
    assert f15_fail.status == "FAIL"
    assert f15_fail.passed is False
    assert evaluate_counts(prod_rows=6, ci_rows=6, prod_only=6, ci_only=6, reviewed_ack=False).passed is False
    assert evaluate_counts(prod_rows=6, ci_rows=6, prod_only=6, ci_only=6, reviewed_ack=True).status == "REVIEWED_PASS"
    # Row count mismatch (duplicate CI row joining same prod key) must FAIL even when prod_only==0 and ci_only==0.
    count_mismatch = evaluate_counts(prod_rows=6, ci_rows=7, prod_only=0, ci_only=0, reviewed_ack=False)
    assert count_mismatch.passed is False
    assert count_mismatch.status == "FAIL"
    dup_ci_fail = compare_weather_mart_rows([base], [base, {**base}])
    assert dup_ci_fail.status == "FAIL"
    assert dup_ci_fail.passed is False
    # D2: pandas FLOAT64 SQL NULLs arrive as NaN; NaN == NaN satisfies NULL parity while NaN != 0.0 fails.
    nan_match = compare_weather_mart_rows(
        [{**base, "precipitation_mm": float("nan")}],
        [{**base, "precipitation_mm": float("nan")}],
    )
    assert nan_match.status == "PASS"
    assert nan_match.passed is True
    nan_zero_mismatch = compare_weather_mart_rows(
        [{**base, "precipitation_mm": float("nan")}],
        [{**base, "precipitation_mm": 0.0}],
    )
    assert nan_zero_mismatch.status == "FAIL"
    assert nan_zero_mismatch.passed is False

    # R2-3 & R2-5: pandas.NA scalar parity works identically without TypeError; DQ_GATE_FAILED documents failure_scope.
    from dataforge.dq.data_diff import float_equal_with_null_parity

    assert float_equal_with_null_parity(pd.NA, pd.NA) is True
    assert float_equal_with_null_parity(pd.NA, float("nan")) is True
    assert float_equal_with_null_parity(pd.NA, 0.0) is False
    runbook_dq = (ROOT / "docs" / "week9" / "runbooks" / "DQ_GATE_FAILED.md").read_text(encoding="utf-8")
    assert "failure_scope" in runbook_dq
    assert "SOAK_TASK_FAILED" in runbook_dq

    # D2 regression: re-fetching rows whose FLOAT64 precipitation_mm is NULL (NaN in pandas)
    # under a new request_id must NOT trigger a false G1.LANDING.UPSTREAM_REVISION warning.
    nan_baseline = pd.DataFrame(
        [
            {
                "province_id": "HCM",
                "observation_date": date(2026, 11, 5),
                "request_id": "req-baseline-1",
                "precipitation_mm": float("nan"),
                "temp_max_c": 31.5,
            }
        ]
    )
    nan_refetch = pd.DataFrame(
        [
            {
                "province_id": "HCM",
                "observation_date": date(2026, 11, 5),
                "request_id": "req-refetch-2",
                "precipitation_mm": float("nan"),
                "temp_max_c": 31.5,
            }
        ]
    )
    rev_check = gate_module._evaluate_upstream_revision(
        nan_refetch,
        nan_baseline,
        rev_cfg={"check_id": "G1.LANDING.UPSTREAM_REVISION", "severity": "P2", "tolerance": 1e-6},
        run_id="r-d2",
        contract_version="1.0.0",
    )
    assert rev_check.status == "PASS"
    assert rev_check.failing_rows == 0

    sql = build_tolerant_mart_diff_sql(
        project_id="dataforge-p7-lab-d0f725",
        prod_dataset="dbt_weather_mini3",
        ci_dataset="dbt_ci_pr_77",
        as_of_date="2026-11-05",
    )
    assert "ABS(CAST(prod.temp_max_c AS FLOAT64) - CAST(ci.temp_max_c AS FLOAT64)) <= 1e-06" in sql
    assert "prod.temp_max_c IS NULL AND ci.temp_max_c IS NULL" in sql
    assert "NOT IS_NAN(CAST(prod.temp_max_c AS FLOAT64))" in sql

    macro_env = Environment()
    float_eq = (ROOT / "dbt" / "dataforge" / "macros" / "dq_float_equal.sql").read_text(encoding="utf-8")
    diff_macro = (ROOT / "dbt" / "dataforge" / "macros" / "dq_data_diff.sql").read_text(encoding="utf-8")
    mod = macro_env.from_string(float_eq + "\n" + diff_macro).make_module()
    rendered = str(mod.dq_float_equal_null_safe("prod.temp_max_c", "ci.temp_max_c"))
    assert "prod.temp_max_c IS NULL AND ci.temp_max_c IS NULL" in rendered
    assert "ABS(" in rendered

    workflow_text = (ROOT / ".github" / "workflows" / "week9-dataops.yml").read_text(encoding="utf-8")
    assert "dataforge.dq.data_diff sql" in workflow_text
    assert "dataforge.dq.data_diff check-counts" in workflow_text
    assert "check-diff-ack" in workflow_text
    assert "issues/$PR_NUMBER/labels" not in workflow_text


# ---------------------------------------------------------------------------
# C-R2: A4 non-empty Gold hash for F07/F10
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("check_id", ["M5-A4-F07-F10-GOLD-HASH-001"], ids=lambda v: v)
def test_a4_non_empty_gold_hash_guard_for_f07_and_f10(check_id: str) -> None:
    del check_id
    non_empty = "a" * 64
    assert week9_live_faults.validate_non_empty_gold_hash(non_empty, 21) == non_empty

    with pytest.raises(RuntimeError, match="empty"):
        week9_live_faults.validate_non_empty_gold_hash(week9_live_faults.EMPTY_SHA256, 0)
    with pytest.raises(RuntimeError, match="empty"):
        week9_live_faults.validate_non_empty_gold_hash(week9_live_faults.EMPTY_SHA256, 21)
    with pytest.raises(RuntimeError, match="empty"):
        week9_live_faults.validate_non_empty_gold_hash(non_empty, 0)


# ---------------------------------------------------------------------------
# C-R2: A5 registry column-count test after PII guard (never masked)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("check_id", ["M5-A5-PII-BEFORE-REGISTRY-001"], ids=lambda v: v)
def test_a5_workflow_runs_pii_guard_before_registry_column_count(check_id: str) -> None:
    del check_id
    wf_text = (ROOT / ".github" / "workflows" / "week9-dataops.yml").read_text(encoding="utf-8")
    assert wf_text.index("scripts/week9_pii_guard.py") < wf_text.index(
        '-k "test_all_source_model_snapshot_and_gold_columns_are_classified"'
    )
    assert '-k "not test_all_source_model_snapshot_and_gold_columns_are_classified"' in wf_text

    # Negative: 56th raw email column in public Gold mart fails PII guard directly with F13.
    manifest = json.loads(
        (ROOT / "tests" / "week9" / "governance" / "fixtures" / "safe_masked_manifest.json").read_text(
            encoding="utf-8"
        )
    )
    model_id = "model.dataforge.dim_synthetic_customer_safe"
    manifest["nodes"][model_id]["schema"] = "gold"
    manifest["nodes"][model_id]["columns"]["reporter_email"] = {
        "name": "reporter_email",
        "meta": {"classification": "public", "pii_type": "email"},
    }
    findings = scan_manifest(manifest).findings
    assert [(f.check_id, f.column) for f in findings] == [("F13", "reporter_email")]


# ---------------------------------------------------------------------------
# C-R2: A6 stuck-value, upstream-revision, and F-N0 negative control
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("check_id", ["M5-A6-STUCK-REVISION-FN0-001"], ids=lambda v: v)
def test_a6_stuck_value_upstream_revision_and_clean_fn0_zero_alerts(
    check_id: str, tmp_path: Path, clean_frame: pd.DataFrame
) -> None:
    del check_id, tmp_path
    manifest = week9_fault_inject.load_manifest()

    # F16: stuck sensor across 7 days -> P2 G1.LANDING.STUCK_VALUE + WARN_PUBLISH
    f16_row = week9_fault_inject.run_fault("F16", "w9_drill", manifest, clean_frame)
    assert f16_row["detector"] == "G1.LANDING.STUCK_VALUE"
    assert f16_row["result"] == "PASS"
    assert f16_row["action"] == "WARN_PUBLISH"

    # F17: upstream historical revision with new request_id -> P2 G1.LANDING.UPSTREAM_REVISION + WARN_PUBLISH
    f17_row = week9_fault_inject.run_fault("F17", "w9_drill", manifest, clean_frame)
    assert f17_row["detector"] == "G1.LANDING.UPSTREAM_REVISION"
    assert f17_row["result"] == "PASS"
    assert f17_row["action"] == "WARN_PUBLISH"

    # F-N0: clean control alongside F16/F17 -> zero P1/P2 findings and ZERO alerts/Slack calls (AF7)
    fn0_sink = MemoryResultSink()
    fn0_report = run_landing_gate(
        clean_frame,
        dataset="w9_drill",
        observation_date=date.today(),
        enforce="block",
        result_sink=fn0_sink,
        published_baseline=clean_frame,
    )
    assert not [r for r in fn0_report.results if r.severity in {"P1", "P2"} and r.status != "PASS"]

    class NoSlackSend:
        def send(self, event, *, resolved=False):
            raise AssertionError("AF7: CI fixture must never send external notifications")

    class CaptureSink:
        def __init__(self):
            self.events: list[DQEvent] = []

        def write_batch(self, events):
            self.events.extend(events)

        def write(self, event):
            self.events.append(event)

    # F12: Derive actual DQEvents from fn0_report.results (non-empty list, testable failure on real fault).
    router = NotificationRouter(
        state_store=MemoryAlertStateStore(),
        slack=NoSlackSend(),  # type: ignore[arg-type]
        digest=MemoryDigestSink(),
    )
    fn0_events = dq_events_from_results(
        fn0_report.results,
        dataset="w9_drill",
        fallback_date=date.today(),
    )
    assert len(fn0_events) > 0
    routes, failures = deliver_alerts(fn0_events, CaptureSink(), router)
    assert set(routes) <= {"NO_ALERT"}
    assert failures == 0

    # Verify same F-N0 alert pipeline WOULD route/attempt Slack if a P1 FAIL appeared.
    p1_fault_event = dq_events_from_results(
        [
            make_result(
                run_id="fn0-mutant",
                check_id="G1.LANDING.PROVINCE_DOMAIN",
                layer="G1",
                severity="P1",
                status="FAIL",
                observed={"dataset": "w9_drill", "date": date.today().isoformat(), "publish_action": "BLOCK"},
                threshold={},
                failing_rows=1,
                contract_version="1.0.0",
            )
        ],
        dataset="w9_drill",
        fallback_date=date.today(),
    )
    mutant_sink = CaptureSink()
    m_routes, m_failures = deliver_alerts(p1_fault_event, mutant_sink, router)
    assert m_routes == {"DELIVERY_FAILED": 1}
    assert m_failures == 1
    assert any(ev.check_id == "ALERTING.DELIVERY_FAILED" for ev in mutant_sink.events)

    # F12: Single-date frame + separate multi-day history_frame fires G1.LANDING.STUCK_VALUE through gate API.
    f16_hist = mutate_landing_frame("F16", clean_frame)
    single_day = f16_hist.loc[f16_hist["observation_date"] == f16_hist["observation_date"].max()]
    stuck_report = run_landing_gate(
        single_day,
        dataset="w9_drill",
        observation_date=date.today(),
        enforce="block",
        result_sink=MemoryResultSink(),
        history_frame=f16_hist,
    )
    stuck_row = next(r for r in stuck_report.results if r.check_id == "G1.LANDING.STUCK_VALUE")
    assert stuck_row.status == "WARN"
    assert stuck_row.failing_rows >= 1


# ---------------------------------------------------------------------------
# C-R2: A8 PR build & cleanup race guards (CODE ONLY)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("check_id", ["M5-A8-PR-LIFECYCLE-001"], ids=lambda v: v)
def test_a8_build_skips_closed_merged_and_cleanup_handles_close_reopen_inflight(
    check_id: str,
) -> None:
    del check_id
    # Build gates: positive open exact head, negative closed / merged / head-superseded / fork
    open_pr = {"state": "open", "merged": False, "head": {"sha": "abc123", "repo": {"id": 42}}}
    assert w9_pr_lifecycle.evaluate_pr_open_for_build(open_pr, base_repo_id="42", expected_head_sha="abc123").should_proceed is True
    assert w9_pr_lifecycle.evaluate_pr_open_for_build({**open_pr, "state": "closed"}, base_repo_id="42", expected_head_sha="abc123").reason == "pr_closed_or_merged"
    assert w9_pr_lifecycle.evaluate_pr_open_for_build({**open_pr, "merged": True}, base_repo_id="42", expected_head_sha="abc123").reason == "pr_closed_or_merged"
    assert w9_pr_lifecycle.evaluate_pr_open_for_build(open_pr, base_repo_id="42", expected_head_sha="old000").reason == "head_sha_superseded"
    fork_pr = {"state": "open", "merged": False, "head": {"sha": "abc123", "repo": {"id": 999}}}
    assert w9_pr_lifecycle.evaluate_pr_open_for_build(fork_pr, base_repo_id="42", expected_head_sha="abc123").reason == "fork_pr_refused"

    # Cleanup race 1: wait for in-flight build on PR #77 to finish, then confirm still closed -> cleanup proceeds.
    runs_seq = iter(
        [
            [{"id": 1001, "status": "in_progress", "head_sha": "abc123", "pull_requests": [{"number": 77}]}],
            [{"id": 1001, "status": "completed", "head_sha": "abc123", "pull_requests": [{"number": 77}]}],
        ]
    )
    closed_pr = {"state": "closed", "merged": True, "head": {"sha": "abc123", "repo": {"id": 42}}}
    decision_wait = w9_pr_lifecycle.evaluate_cleanup_after_build_wait(
        pr_number=77,
        base_repo_id="42",
        pr_fetcher=lambda: closed_pr,
        runs_fetcher=lambda: next(runs_seq),
        exclude_run_id=2002,
        sleep_fn=lambda _s: None,
    )
    assert decision_wait.should_cleanup is True
    assert decision_wait.awaited_run_ids == (1001,)

    # Cleanup race 2: PR is closed initially, build completes, PR is REOPENED before delete -> abort cleanup!
    pr_states = iter([closed_pr, closed_pr, {**open_pr, "state": "open"}])
    decision_reopen = w9_pr_lifecycle.evaluate_cleanup_after_build_wait(
        pr_number=77,
        base_repo_id="42",
        pr_fetcher=lambda: next(pr_states),
        runs_fetcher=lambda: [],
        exclude_run_id=2002,
        sleep_fn=lambda _s: None,
    )
    assert decision_reopen.should_cleanup is False
    assert "reopened" in decision_reopen.reason

    # F8: Timeout waiting for in-flight build exits 1 (red) instead of silently succeeding; workflow timeout > wait.
    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(w9_pr_lifecycle, "fetch_pull_request", lambda _repo, _pr: closed_pr)
        mp.setattr(
            w9_pr_lifecycle,
            "fetch_workflow_runs",
            lambda _repo, _wf: [{"id": 1001, "status": "in_progress", "head_sha": "abc123", "pull_requests": [{"number": 77}]}],
        )
        exit_code = w9_pr_lifecycle.main(
            [
                "wait-cleanup-ready",
                "--repository",
                "org/repo",
                "--pr-number",
                "77",
                "--base-repo-id",
                "42",
                "--timeout-seconds",
                "0",
                "--poll-seconds",
                "0",
            ]
        )
        assert exit_code == 1

    cleanup_wf = yaml.safe_load(
        (ROOT / ".github" / "workflows" / "week9-cleanup.yml").read_text(encoding="utf-8")
    )
    assert cleanup_wf["jobs"]["closed-pr-cleanup"]["timeout-minutes"] > 15

    # F10: Sticky diff ack is invalid when head_sha advances after review.
    assert (
        w9_pr_lifecycle.evaluate_diff_review_ack(
            reviews=[
                {
                    "author_association": "MEMBER",
                    "state": "APPROVED",
                    "commit_id": "sha_old",
                    "body": "dq-diff-reviewed sha_old",
                }
            ],
            comments=[],
            expected_head_sha="sha_new",
        )
        is False
    )
    assert (
        w9_pr_lifecycle.evaluate_diff_review_ack(
            reviews=[
                {
                    "author_association": "MEMBER",
                    "state": "APPROVED",
                    "commit_id": "sha_new",
                    "body": "dq-diff-reviewed sha_new",
                }
            ],
            comments=[],
            expected_head_sha="sha_new",
        )
        is True
    )

    # F3, F7, F9: Static verification of A8 step guards, trusted base scripts, and non-retained DQ writes in cloud-pr.
    dataops_wf = yaml.safe_load(
        (ROOT / ".github" / "workflows" / "week9-dataops.yml").read_text(encoding="utf-8")
    )
    cloud_pr = dataops_wf["jobs"]["cloud-pr"]
    assert cloud_pr["env"]["DATAFORGE_DQ_DATASET"] != "dataforge_dq"
    assert "dbt_ci_pr_" in cloud_pr["env"]["DATAFORGE_DQ_DATASET"]
    cloud_steps = cloud_pr["steps"]
    step_names = [s.get("name", "") for s in cloud_steps]
    auth_idx = step_names.index("Authenticate the CI service account with WIF")
    summary_idx = step_names.index("Persist the sanitized PR summary")
    for idx in range(auth_idx, summary_idx + 1):
        step = cloud_steps[idx]
        if step.get("name") == "Persist skipped PR cost receipt when A8 aborted before cloud writes":
            continue
        if_expr = str(step.get("if") or "")
        assert "steps.build-preflight.outputs.should_proceed == 'true'" in if_expr, step.get("name")
        assert "steps.pre-dataset-pr-check.outputs.should_proceed == 'true'" in if_expr, step.get("name")
        if step.get("name") not in {
            "Authenticate the CI service account with WIF",
            "Set up Google Cloud CLI",
            "Verify project and re-check PR before creating the 24-hour PR dataset (A8)",
            "Persist skipped PR cost receipt when A8 aborted before cloud writes",
        }:
            assert "steps.create-pr-dataset.outputs.should_proceed == 'true'" in if_expr, step.get("name")
    assert any(
        "_trusted/scripts/w9_pr_lifecycle.py" in str(s.get("run") or "")
        for s in cloud_steps
    )
    diff_step = next(s for s in cloud_steps if s.get("id") == "data-diff")
    assert "_trusted/src" in str(diff_step.get("run") or "")


# ---------------------------------------------------------------------------
# C-R3: PM1-A1, PM1-A2, PM1-A3
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("check_id", ["PM1-A1-BATCH-LOGGING-001"], ids=lambda v: v)
def test_pm1_a1_reuses_one_credential_and_batches_entries_write_with_retry(check_id: str) -> None:
    del check_id

    class FakeCreds:
        def __init__(self):
            self.valid = False
            self.token = ""
            self.refresh_calls = 0

        def refresh(self, _req):
            self.refresh_calls += 1
            self.valid = True
            self.token = "short-lived-token"

    class FakeResp:
        def __init__(self, status_code: int):
            self.status_code = status_code

    class RetryHTTP:
        def __init__(self, statuses: list[int]):
            self.statuses = iter(statuses)
            self.calls: list[dict[str, object]] = []

        def post(self, url, *, headers, json, timeout):
            self.calls.append(
                {
                    "url": url,
                    "headers": headers,
                    "entries": len(json["entries"]),
                    "partialSuccess": json.get("partialSuccess"),
                    "insert_ids": [e.get("insertId") for e in json["entries"]],
                    "timeout": timeout,
                }
            )
            return FakeResp(next(self.statuses))

    creds = FakeCreds()
    http = RetryHTTP([503, 200])
    sink = CloudLoggingEventSink(
        http=http,
        credentials_factory=lambda: creds,
        sleep_fn=lambda _s: None,
    )
    events = [
        DQEvent(
            event_type="DQ_GATE_FAILED",
            run_id=f"r-{idx}",
            check_id=f"G1.LANDING.CHECK_{idx}",
            severity="P2",
            status="WARN",
            dataset="w9_drill",
            event_date="2026-12-05",
            runbook_url="https://example.invalid/rb",
            failing_rows=0,
            observed={},
            threshold={},
            published=True,
            failing_rows_query="SELECT 1",
        )
        for idx in range(12)
    ]
    sink.write_batch(events)

    assert creds.refresh_calls == 1
    assert sink.retry_count == 1
    assert sink.batches_written == 1
    assert len(http.calls) == 2
    assert http.calls[0]["entries"] == 12
    assert http.calls[1]["entries"] == 12
    assert http.calls[0]["partialSuccess"] is True
    assert len(http.calls[0]["insert_ids"]) == 12  # type: ignore[arg-type]
    assert http.calls[0]["insert_ids"] == http.calls[1]["insert_ids"]

    # F13: 401 forces credential refresh and retries cleanly; two-batch write stops loudly if batch 2 fails.
    auth_http = RetryHTTP([401, 200])
    auth_sink = CloudLoggingEventSink(http=auth_http, credentials_factory=lambda: creds, sleep_fn=lambda _s: None)
    auth_sink.write_batch(events[:2])
    assert creds.refresh_calls == 2
    assert auth_sink.batches_written == 1

    many_events = [events[0] for _ in range(501)]
    two_batch_http = RetryHTTP([200, 500, 500, 500])
    two_batch_sink = CloudLoggingEventSink(
        http=two_batch_http,
        credentials_factory=lambda: creds,
        sleep_fn=lambda _s: None,
    )
    with pytest.raises(RuntimeError, match="rejected"):
        two_batch_sink.write_batch(many_events)
    assert two_batch_sink.batches_written == 1
    assert two_batch_http.calls[0]["entries"] == 500
    assert two_batch_http.calls[1]["entries"] == 1

    # Negative: persistent 500 failure fails closed cleanly
    fail_http = RetryHTTP([500, 500, 500])
    fail_sink = CloudLoggingEventSink(http=fail_http, credentials_factory=lambda: creds, sleep_fn=lambda _s: None)
    with pytest.raises(RuntimeError, match="rejected"):
        fail_sink.write_batch(events[:1])


@pytest.mark.parametrize("check_id", ["PM1-A2-ROWS-PER-DATE-001"], ids=lambda v: v)
def test_pm1_a2_rows_per_date_reports_actual_and_expected_counts(
    check_id: str, clean_frame: pd.DataFrame
) -> None:
    del check_id
    # Clean: actual=3, expected=3
    clean_report = run_landing_gate(clean_frame, dataset="w9_drill", observation_date=date.today(), enforce="block", result_sink=MemoryResultSink())
    clean_rpd = json.loads(next(r for r in clean_report.results if r.check_id == "G1.LANDING.ROWS_PER_DATE").observed)["dates"]
    first_date = str(clean_frame["observation_date"].iloc[0])
    assert clean_rpd[first_date]["actual"] == 3
    assert clean_rpd[first_date]["expected"] == 3

    # F06 missing row: actual=2, expected=3
    missing = mutate_landing_frame("F06", clean_frame)
    missing_report = run_landing_gate(missing, dataset="w9_drill", observation_date=date.today(), enforce="block", result_sink=MemoryResultSink())
    missing_rpd = json.loads(next(r for r in missing_report.results if r.check_id == "G1.LANDING.ROWS_PER_DATE").observed)["dates"]
    assert missing_rpd[first_date]["actual"] == 2
    assert missing_rpd[first_date]["expected"] == 3

    # Postmortem-001 extra row (4 rows for 1 date): actual=4, expected=3
    dup_row = clean_frame.iloc[[0]].copy()
    extra = pd.concat([clean_frame, dup_row], ignore_index=True)
    extra_report = run_landing_gate(extra, dataset="w9_drill", observation_date=date.today(), enforce="block", result_sink=MemoryResultSink())
    extra_rpd = json.loads(next(r for r in extra_report.results if r.check_id == "G1.LANDING.ROWS_PER_DATE").observed)["dates"]
    assert extra_rpd[first_date]["actual"] == 4
    assert extra_rpd[first_date]["expected"] == 3


@pytest.mark.parametrize("check_id", ["PM1-A3-REQUEST-IDEMPOTENCY-001"], ids=lambda v: v)
def test_pm1_a3_landing_idempotency_replay_noop_and_conflict_fail_before_g1(
    check_id: str, tmp_path: Path, clean_frame: pd.DataFrame, monkeypatch: pytest.MonkeyPatch
) -> None:
    del check_id
    root = tmp_path / "w9_drill"
    before_hash = initialize_published(root, clean_frame)
    # F4 CLI wiring test: main() with --idempotency-store persists ledger on run 1 pass and replays NO_OP on run 2.
    ledger_path = tmp_path / "gate_idempotency.jsonl"
    monkeypatch.setattr(gate_module, "_read_bigquery_frame", lambda _p, _d, _dt: (clean_frame, {}))
    monkeypatch.setattr(
        gate_module,
        "_read_bigquery_history_and_baseline",
        lambda *_a, **_kw: (clean_frame, None),
    )
    monkeypatch.setattr(gate_module, "cloud_sink_from_env", lambda: MemoryResultSink())
    monkeypatch.setenv("DATAFORGE_DQ_DATASET", "dbt_ci_pr_77")
    cli_rc1 = gate_module.main(
        [
            "gate",
            "--layer",
            "landing",
            "--dataset",
            "dbt_ci_pr_77",
            "--date",
            "2026-12-05",
            "--idempotency-store",
            str(ledger_path),
        ]
    )
    assert cli_rc1 == 0
    assert ledger_path.is_file()

    # F4: Identical replay of the unmodified 7-request fixture (weather_7date_slice.parquet)
    # MUST return NO_OP BEFORE invoking GX (_gx_batch), while conflict on 1 request BLOCKs!
    assert clean_frame["request_id"].nunique() == 7
    multi_root = tmp_path / "multi_sub" / "w9_drill"
    multi_before = initialize_published(multi_root, clean_frame)
    multi_store = MemoryIdempotencyStore()
    recorded = record_landed_request_ids(clean_frame, multi_store)
    assert len(recorded) == 7

    def fail_if_gx_called(_frame):
        raise AssertionError("GX must not run when identical request_id is replayed")

    monkeypatch.setattr(gate_module, "_gx_batch", fail_if_gx_called)
    cli_rc2 = gate_module.main(
        [
            "gate",
            "--layer",
            "landing",
            "--dataset",
            "dbt_ci_pr_77",
            "--date",
            "2026-12-05",
            "--idempotency-store",
            str(ledger_path),
        ]
    )
    assert cli_rc2 == 0
    multi_sink = MemoryResultSink()
    multi_report = run_landing_gate(
        clean_frame,
        dataset="w9_drill",
        observation_date=date.today(),
        enforce="block",
        result_sink=multi_sink,
        idempotency_store=multi_store,
    )
    assert multi_report.blocked is False
    assert multi_report.results[0].check_id == IDEMPOTENCY_CHECK_ID
    assert multi_report.results[0].status == "NOOP"
    multi_pub = write_audit_publish(multi_root, "pm1-a3-multi-noop", clean_frame, multi_report, result_sink=multi_sink, idempotency_store=multi_store)
    assert multi_pub["action"] == "NO_OP"
    assert multi_pub["gold_sha256_after"] == multi_before

    single_req = clean_frame.copy()
    single_req["request_id"] = "req-pm1-a3-001"
    store = MemoryIdempotencyStore()
    record_landed_request_ids(single_req, store)
    replay_sink = MemoryResultSink()
    replay_report = run_landing_gate(
        single_req,
        dataset="w9_drill",
        observation_date=date.today(),
        enforce="block",
        result_sink=replay_sink,
        idempotency_store=store,
    )
    assert replay_report.blocked is False
    assert replay_report.results[0].check_id == IDEMPOTENCY_CHECK_ID
    assert replay_report.results[0].status == "NOOP"
    pub = write_audit_publish(root, "pm1-a3-noop", single_req, replay_report, result_sink=replay_sink, idempotency_store=store)
    assert pub["action"] == "NO_OP"
    assert pub["gold_sha256_after"] == before_hash

    # Conflict: same request_id with mutated temp_max_c on multi-request batch must FAIL CLOSED before GX!
    multi_conflict = clean_frame.copy()
    multi_conflict.loc[multi_conflict.index[0], "temp_max_c"] = float(multi_conflict.loc[multi_conflict.index[0], "temp_max_c"]) + 2.0
    mc_report = run_landing_gate(
        multi_conflict,
        dataset="w9_drill",
        observation_date=date.today(),
        enforce="block",
        result_sink=MemoryResultSink(),
        idempotency_store=multi_store,
    )
    assert mc_report.blocked is True
    assert mc_report.results[0].status == "FAIL"

    # Conflict: same request_id with mutated temp_max_c must FAIL CLOSED before GX and preserve Gold hash!
    conflict = single_req.copy()
    conflict.loc[conflict.index[0], "temp_max_c"] = float(conflict.loc[conflict.index[0], "temp_max_c"]) + 2.0
    assert canonical_landing_payload_sha256(conflict) != canonical_landing_payload_sha256(single_req)
    conflict_sink = MemoryResultSink()
    conflict_report = run_landing_gate(
        conflict,
        dataset="w9_drill",
        observation_date=date.today(),
        enforce="block",
        result_sink=conflict_sink,
        idempotency_store=store,
    )
    assert conflict_report.blocked is True
    assert conflict_report.results[0].check_id == IDEMPOTENCY_CHECK_ID
    assert conflict_report.results[0].severity == "P1"
    assert conflict_report.results[0].status == "FAIL"
    blocked = write_audit_publish(root, "pm1-a3-conflict", conflict, conflict_report, result_sink=conflict_sink, idempotency_store=store)
    assert blocked["action"] == "BLOCK"
    assert blocked["gold_sha256_after"] == before_hash


@pytest.mark.parametrize("check_id", ["AF7-NO-REAL-EMAIL-IN-CI"], ids=lambda v: v)
def test_af7_slack_notifier_never_fires_real_requests_in_ci_fixtures(check_id: str) -> None:
    del check_id
    # Guardrail check ensuring our M5.3 fixtures exercise Memory/Mock sinks without Slack/email side effects.
    wf = (ROOT / ".github" / "workflows" / "week9-dataops.yml").read_text(encoding="utf-8")
    assert "send_alerts" not in wf
    _ = (SlackWebhookNotifier, SimpleNamespace)


def test_d7_merged_dq_write_results_enforces_both_soak_refusal_and_pr_dataset_routing() -> None:
    """Merged dq_write_results.sql preserves m5.2 soak refusal AND m5.3 PR dataset routing."""
    a2_macro = (ROOT / "dbt" / "dataforge" / "macros" / "dq_a2_override.sql").read_text(encoding="utf-8")
    dq_macro = (ROOT / "dbt" / "dataforge" / "macros" / "dq_write_results.sql").read_text(encoding="utf-8")
    jinja_env = Environment(extensions=["jinja2.ext.do"])
    fake_node = SimpleNamespace(
        resource_type="test",
        config=SimpleNamespace(
            meta={"check_id": "G2.WEATHER.TEMP_MAX_RANGE", "layer": "G2", "w9_severity": "P1"}
        ),
    )
    fake_result = SimpleNamespace(node=fake_node, status="pass", failures=0)

    # 1. m5.2 soak target MUST fail closed before any SQL runs.
    soak_sql: list[str] = []
    soak_mod = jinja_env.from_string(a2_macro + "\n" + dq_macro).make_module(
        {
            "target": SimpleNamespace(name="soak", schema="m_soak", database="demo-project", type="bigquery"),
            "env_var": lambda k, d="": "true" if k == "DATAFORGE_DQ_RESULTS_ENABLED" else d,
            "execute": True,
            "invocation_id": "inv-soak",
            "run_started_at": NOW_FIXED,
            "var": lambda _k, default=None: default,
            "fromjson": json.loads,
            "run_query": soak_sql.append,
            "modules": SimpleNamespace(datetime=datetime_mod),
            "exceptions": SimpleNamespace(
                raise_compiler_error=lambda msg: (_ for _ in ()).throw(RuntimeError(msg))
            ),
        }
    )
    with pytest.raises(RuntimeError, match="retained dataforge_dq writes forbidden"):
        soak_mod.dq_write_run_results([fake_result])
    assert soak_sql == []

    # 2. m5.3 W9 PR build routes strictly to dbt_ci_pr_<N>.dq_results (never dataforge_dq).
    pr_sql: list[str] = []
    pr_mod = jinja_env.from_string(a2_macro + "\n" + dq_macro).make_module(
        {
            "target": SimpleNamespace(
                name="w9_ci", schema="dbt_ci_pr_78", database="dataforge-p7-lab-d0f725", type="bigquery"
            ),
            "env_var": lambda k, d="": (
                "true"
                if k == "DATAFORGE_DQ_RESULTS_ENABLED"
                else ("dbt_ci_pr_78" if k == "DATAFORGE_DQ_DATASET" else d)
            ),
            "execute": True,
            "invocation_id": "inv-pr-78",
            "run_started_at": NOW_FIXED,
            "var": lambda _k, default=None: default,
            "fromjson": json.loads,
            "run_query": pr_sql.append,
            "modules": SimpleNamespace(datetime=datetime_mod),
            "exceptions": SimpleNamespace(
                raise_compiler_error=lambda msg: (_ for _ in ()).throw(RuntimeError(msg))
            ),
        }
    )
    pr_mod.dq_write_run_results([fake_result])
    assert len(pr_sql) == 2
    assert all("dbt_ci_pr_78.dq_results" in stmt for stmt in pr_sql)
    assert not any("dataforge_dq.dq_results" in stmt for stmt in pr_sql)


def test_d9_warn_mode_blocks_non_overridable_schema_drift_and_matches_wap(
    clean_frame: pd.DataFrame,
    tmp_path: Path,
) -> None:
    """In enforce='warn', failing SCHEMA/GRAIN/NON_EMPTY still blocks gate and WAP publication."""
    broken = clean_frame.drop(columns=["temp_max_c"])
    sink = MemoryResultSink()
    report = run_landing_gate(
        broken,
        dataset="w9_drill",
        observation_date=date(2026, 12, 5),
        enforce="warn",
        result_sink=sink,
    )
    assert report.blocked is True
    schema_res = next(r for r in report.results if r.check_id == "G1.LANDING.SCHEMA")
    assert schema_res.status == "FAIL"
    observed = json.loads(schema_res.observed)
    assert observed["publish_action"] == "BLOCK"
    assert observed["published"] is False

    root = tmp_path / "w9_drill"
    before_hash = initialize_published(root, clean_frame)
    pub = write_audit_publish(root, "d9-warn-schema", broken, report, result_sink=sink)
    assert pub["action"] == "BLOCK"
    assert pub["gold_sha256_after"] == before_hash


def test_d3_d4_d5_d10_and_nits_workflow_cost_load_job_dispatch_and_deadline_parity(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # D4: fetch_workflow_runs polls both pull_request_target and workflow_dispatch, matching by head_sha.
    endpoints_called: list[str] = []

    def fake_gh_api(endpoint: str) -> dict[str, object]:
        endpoints_called.append(endpoint)
        if "event=workflow_dispatch&status=in_progress" in endpoint:
            return {
                "workflow_runs": [
                    {
                        "id": 9901,
                        "status": "in_progress",
                        "head_sha": "abc123head",
                        "pull_requests": [],
                    }
                ]
            }
        return {"workflow_runs": []}

    monkeypatch.setattr(w9_pr_lifecycle, "_gh_api_json", fake_gh_api)
    runs = w9_pr_lifecycle.fetch_workflow_runs("Dat071104/dataforge-commerce-platform")
    assert any("event=workflow_dispatch" in ep for ep in endpoints_called)
    assert any("event=pull_request_target" in ep for ep in endpoints_called)
    assert w9_pr_lifecycle.find_in_flight_same_pr_runs(
        runs, pr_number=79, head_sha="abc123head"
    ) == [9901]

    # D5: BigQueryResultSink.write uses atomic load_table_from_json (no streaming insert_rows_json).
    load_calls: list[tuple[list[dict[str, object]], str, object]] = []

    class _FakeLoadJob:
        errors = None

        def result(self) -> None:
            return None

    class _FakeBQClient:
        def insert_rows_json(self, *_a: object, **_kw: object) -> list[object]:
            raise AssertionError("streaming insert_rows_json must not be called")

        def load_table_from_json(
            self, rows: list[dict[str, object]], table_id: str, *, job_config: object
        ) -> _FakeLoadJob:
            load_calls.append((rows, table_id, job_config))
            return _FakeLoadJob()

    sink = BigQueryResultSink("dataforge-p7-lab-d0f725", client=_FakeBQClient(), dataset="dbt_ci_pr_78")
    row = make_result(
        run_id="r-d5",
        check_id="G1.LANDING.SCHEMA",
        layer="G1",
        severity="P1",
        status="PASS",
        observed={},
        threshold={},
        failing_rows=0,
        contract_version="1.0.0",
    )
    sink.write([row])
    assert len(load_calls) == 1
    assert load_calls[0][1] == "dataforge-p7-lab-d0f725.dbt_ci_pr_78.dq_results"

    # D3: _read_bigquery_frame + _read_bigquery_history_and_baseline record all paid job IDs.
    usage_file = tmp_path / "g1-query-usage.json"

    class _FakeJob:
        def __init__(self, job_id: str, total_bytes_billed: int) -> None:
            self.job_id = job_id
            self.total_bytes_billed = total_bytes_billed

        def to_dataframe(self, **_kw: object) -> pd.DataFrame:
            return pd.DataFrame(
                [
                    {
                        "province_id": "HCM",
                        "observation_date": date(2026, 12, 5),
                        "request_id": "req-1",
                        "precipitation_mm": 0.0,
                        "temp_max_c": 31.0,
                        "landed_at": pd.Timestamp("2026-12-05T02:00:00Z"),
                    }
                ]
            )

    jobs = iter(
        [
            _FakeJob("job_main_1", 10_000),
            _FakeJob("job_hist_2", 20_000),
            _FakeJob("job_base_3", 30_000),
        ]
    )

    class _FakeReadClient:
        def __init__(self, project: str) -> None:
            del project

        def get_table(self, _table_id: str) -> object:
            return SimpleNamespace(schema=[SimpleNamespace(name="province_id", field_type="STRING")])

        def query(self, *_a: object, **_kw: object) -> _FakeJob:
            return next(jobs)

    import google.cloud.bigquery as bq_mod

    monkeypatch.setattr(bq_mod, "Client", _FakeReadClient)
    monkeypatch.setenv("DATAFORGE_W9_COST_USAGE_FILE", str(usage_file))
    _, fields = gate_module._read_bigquery_frame(
        "dataforge-p7-lab-d0f725", "dbt_ci_pr_78", date(2026, 12, 5)
    )
    gate_module._read_bigquery_history_and_baseline(
        "dataforge-p7-lab-d0f725",
        "dbt_ci_pr_78",
        date(2026, 12, 5),
        fields,
        history_days=14,
        baseline_dataset="weather_mini3",
    )
    recorded_usage = json.loads(usage_file.read_text(encoding="utf-8"))
    assert recorded_usage["bytes_billed"] == 60_000
    assert [item["job_id"] for item in recorded_usage["records"]] == [
        "job_base_3",
        "job_hist_2",
        "job_main_1",
    ]

    # D10 & Nits: workflow uses pinned toolbox image for overrides, base ref never falls back to PR github.ref,
    # and F11 display query avoids non-existent MAX(published_at) + matches soak.platform deadline cleanly.
    wf = (ROOT / ".github" / "workflows" / "week9-dataops.yml").read_text(encoding="utf-8")
    assert "--volume \"$GITHUB_WORKSPACE/_trusted:/trusted:ro\"" in wf
    assert "python -m dataforge.dq.overrides \\\n              --path /trusted/quality/gx/check_overrides.yml" in wf
    assert "github.event.pull_request.base.sha || github.ref" not in wf
    assert "github.event.pull_request.base.sha || 'refs/heads/main'" in wf
    assert 'g1_usage["records"]' in wf

    from dataforge.dq import observability as obs_mod
    from dataforge.soak.platform import compute_slo_deadline

    freshness = obs_mod.evaluate_slo_freshness_event(
        datetime(2026, 12, 5, 2, 30, tzinfo=timezone.utc),
        dataset="w9_drill",
        run_date=date(2026, 12, 5),
        run_id="r-nit",
        now_utc=datetime(2026, 12, 5, 3, 5, tzinfo=timezone.utc),
    )
    assert "MAX(published_at)" not in freshness.failing_rows_query
    expected_dl_ict, _ = compute_slo_deadline(date(2026, 12, 5))
    assert freshness.observed["slo_deadline_ict"] == expected_dl_ict.isoformat()
    assert "dataforge.soak.platform" not in (
        ROOT / "src" / "dataforge" / "dq" / "observability.py"
    ).read_text(encoding="utf-8")
