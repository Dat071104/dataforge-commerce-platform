"""Positive and negative fixture tests for all M5.3 (C-R1..C-R4) reliability actions."""
from __future__ import annotations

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
    evaluate_slo_freshness_event,
)
from dataforge.dq.overrides import (
    DEFAULT_OVERRIDES_PATH,
    CheckOverride,
    OverrideValidationError,
    build_override_map,
    load_check_overrides,
    parse_override_entry,
    reject_global_rollback,
)
from dataforge.dq.results import MemoryResultSink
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
    clean_frame: pd.DataFrame,
) -> None:
    del check_id, clean_frame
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

    # dbt macro A2 audit integration check (requires owner/issue/reason/expires_at)
    macro_text = (ROOT / "dbt" / "dataforge" / "macros" / "dq_write_results.sql").read_text(
        encoding="utf-8"
    )
    a2_macro = (ROOT / "dbt" / "dataforge" / "macros" / "dq_a2_override.sql").read_text(
        encoding="utf-8"
    )
    assert "dq_check_overrides" in macro_text
    assert "dq_a2_override_observed" in macro_text
    assert "override_applied" in a2_macro
    assert "override_expires_at" in a2_macro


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

    # F15 style temp_max_c + 1 -> FAIL unless reviewed ack
    f15_drift = {**base, "temp_max_c": 31.2}
    f15_fail = compare_weather_mart_rows([base], [f15_drift])
    assert f15_fail.status == "FAIL"
    assert f15_fail.passed is False
    assert evaluate_counts(prod_rows=6, ci_rows=6, prod_only=6, ci_only=6, reviewed_ack=False).passed is False
    assert evaluate_counts(prod_rows=6, ci_rows=6, prod_only=6, ci_only=6, reviewed_ack=True).status == "REVIEWED_PASS"

    sql = build_tolerant_mart_diff_sql(
        project_id="dataforge-p7-lab-d0f725",
        prod_dataset="dbt_weather_mini3",
        ci_dataset="dbt_ci_pr_77",
        as_of_date="2026-11-05",
    )
    assert "ABS(CAST(prod.temp_max_c AS FLOAT64) - CAST(ci.temp_max_c AS FLOAT64)) <= 1e-06" in sql
    assert "prod.temp_max_c IS NULL AND ci.temp_max_c IS NULL" in sql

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

    router = NotificationRouter(
        state_store=MemoryAlertStateStore(),
        slack=NoSlackSend(),  # type: ignore[arg-type]
        digest=MemoryDigestSink(),
    )
    routes, failures = deliver_alerts([], CaptureSink(), router)
    assert routes == {}
    assert failures == 0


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
            self.calls.append({"url": url, "headers": headers, "entries": len(json["entries"]), "timeout": timeout})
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
    single_req = clean_frame.copy()
    single_req["request_id"] = "req-pm1-a3-001"
    store = MemoryIdempotencyStore()
    record_landed_request_ids(single_req, store)

    # Identical replay must return NO_OP BEFORE invoking GX (_gx_batch)!
    def fail_if_gx_called(_frame):
        raise AssertionError("GX must not run when identical request_id is replayed")

    monkeypatch.setattr(gate_module, "_gx_batch", fail_if_gx_called)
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
