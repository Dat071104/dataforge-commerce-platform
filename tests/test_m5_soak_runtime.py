"""Offline runtime integrity and small mocked dry-run tests for M5.2 B-R1/B-R2/B-R3."""

from __future__ import annotations

import importlib
import json
import re
import sys
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import pytest
import yaml

from dataforge.dq.observability import CloudLoggingEventSink
from dataforge.soak import dag_runtime, platform
from dataforge.soak.adapters import (
    DryRunRecorder,
    GateCheckOutcome,
    MockSoakBoundaries,
    SoakBoundaryError,
    apply_wap_publication_or_noop,
    build_fallback_run_spec,
    classify_gate_verdicts,
    derive_upstream_terminal_outcome,
    evaluate_pre_materialization_scalar,
    reconcile_typed_equality,
    require_authorized_live_boundaries,
    validate_soak_bucket,
    validate_weather_cloud_run_job,
)
from tests.test_m5_soak_skeleton import _install_airflow_sdk_stub


def test_b_r1_b_r3_small_end_to_end_dag_dry_run_and_cli(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    captured = _install_airflow_sdk_stub(monkeypatch)
    sys.modules.pop("dags.dataforge_daily_platform", None)
    importlib.import_module("dags.dataforge_daily_platform")
    tasks = captured["tasks"]

    assert tasks["weather_cloud_run"].kwargs.get("pool") == "cloud_run_submissions"

    recorder = DryRunRecorder()
    monkeypatch.setattr(dag_runtime, "get_runtime_boundaries", lambda payload: MockSoakBoundaries(recorder))

    ict = ZoneInfo("Asia/Ho_Chi_Minh")
    fake_ctx = {
        "dag_run": SimpleNamespace(run_id="scheduled__2026-12-05T02:00:00", run_type="scheduled"),
        "logical_date": datetime(2026, 12, 5, 9, 0, tzinfo=ict),
        "params": {"dry_run": True, "dq_mode": "warn"},
    }
    monkeypatch.setattr(dag_runtime, "get_current_context", lambda: fake_ctx)

    spec = tasks["resolve_soak_run"].fn()
    c_gen = tasks["commerce_generator_daily"].fn(spec)
    c_pg = tasks["commerce_pg16_load"].fn(c_gen)
    c_ext = tasks["commerce_incremental_extract_bronze"].fn(c_pg)
    w_run = tasks["weather_cloud_run"].fn(spec)
    built = tasks["dbt_candidate_build"].fn(spec, [c_ext, w_run])
    gated = tasks["dq_gates_enforce"].fn(built)
    published = tasks["wap_publish"].fn(gated)
    meta = tasks["write_run_metadata"].fn(spec, published)
    notified = tasks["notify_soak_status"].fn(meta)

    assert recorder.executed_stages == [
        "commerce_generator_daily",
        "commerce_pg16_load",
        "commerce_incremental_extract_bronze",
        "weather_cloud_run",
        "dbt_candidate_build",
        "dq_gates_enforce",
        "wap_publish",
        "write_run_metadata",
        "notify_soak_status",
    ]
    assert recorder.cloud_writes == 0
    assert meta["destination"] == "m_soak_dq.run_metadata"
    assert meta["published"] is False
    assert meta["completeness_ok"] is True
    assert notified["notified"] is False
    assert notified["cloud_writes"] == 0

    contract = yaml.safe_load(
        (Path(__file__).resolve().parents[1] / "contracts" / "m5_run_metadata.v1.yaml").read_text(
            encoding="utf-8"
        )
    )
    required_props = {p["name"] for p in contract["schema"][0]["properties"] if p.get("required")}
    assert required_props.issubset(meta.keys())
    from dataforge.generator_v2.daily import expected_daily_order_count
    from dataforge.generator_v2.profiles import PROFILES
    from dataforge.weather import CITY_LOCATIONS

    expected_local_orders = expected_daily_order_count(date.fromisoformat(spec["business_date"]), PROFILES["daily"])
    assert json.loads(meta["actual_controls_json"]) == {
        "commerce_orders": expected_local_orders,
        "weather_rows": len(CITY_LOCATIONS),
    }

    assert platform.main(["--dry-run", "--logical-date", "2026-12-05"]) == 0
    cli_payload = json.loads(capsys.readouterr().out)
    assert cli_payload["cloud_writes"] == 0
    assert cli_payload["dry_run"] is True


def test_b_r2_boundary_isolation_scalar_typed_equality_and_wap_recovery(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    assert (
        validate_soak_bucket(
            "demo-project-dataforge-m5-m5token1",
            project_id="demo-project",
            run_token="m5token1",
        )
        == "demo-project-dataforge-m5-m5token1"
    )
    for bad_bucket in (
        "dataforge-m5-m5token1",
        "P-dataforge-m5-m5token1",
        "other-project-dataforge-m5-m5token1",
        "demo-project-dataforge-m5-wrongtok",
        "demo-project-bronze",
        "demo-project-tfstate-2026",
        "dataforge-m3-abc12345",
        "arbitrary-bucket",
        "",
    ):
        with pytest.raises(SoakBoundaryError):
            validate_soak_bucket(bad_bucket, project_id="demo-project", run_token="m5token1")

    assert validate_weather_cloud_run_job("m5-weather-m5token1") == "m5-weather-m5token1"
    for bad_job in ("week7-weather-ingest", "m5-weather-bad"):
        with pytest.raises(SoakBoundaryError):
            validate_weather_cloud_run_job(bad_job)

    with pytest.raises(ValueError, match="empty source"):
        evaluate_pre_materialization_scalar(0, source_name="commerce_orders")
    with pytest.raises(ValueError, match="negative"):
        evaluate_pre_materialization_scalar(-1, source_name="commerce_orders")
    evaluate_pre_materialization_scalar(10, source_name="commerce_orders")

    assert reconcile_typed_equality(Decimal("12.50"), Decimal("12.5")) is True
    assert reconcile_typed_equality(None, None) is True
    assert reconcile_typed_equality(Decimal("0"), None) is False
    assert reconcile_typed_equality(date(2026, 12, 5), date(2026, 12, 5)) is True
    assert (
        reconcile_typed_equality(
            datetime(2026, 12, 5, 3, 0, tzinfo=timezone.utc),
            datetime(2026, 12, 5, 3, 0, tzinfo=timezone.utc),
        )
        is True
    )

    # Advisory shadow checks warn without blocking when dq_mode=warn; safety checks ALWAYS block
    shadow_only = classify_gate_verdicts(
        [
            GateCheckOutcome("SAFETY_EMPTY_SOURCE", True, "ENFORCED_SAFETY"),
            GateCheckOutcome("G2_OUTLIER", False, "SHADOW_ADVISORY"),
        ],
        dq_mode="warn",
    )
    assert shadow_only["enforced_safety_verdict"] == "PASS"
    assert shadow_only["shadow_dq_verdict"] == "WARN"
    assert shadow_only["publication_blocked"] is False

    safety_fail = classify_gate_verdicts(
        [
            GateCheckOutcome("SAFETY_DUPLICATE_PK", False, "ENFORCED_SAFETY"),
            GateCheckOutcome("G2_OUTLIER", True, "SHADOW_ADVISORY"),
        ],
        dq_mode="warn",
    )
    assert safety_fail["enforced_safety_verdict"] == "FAIL"
    assert safety_fail["publication_blocked"] is True

    # Fail-after-load preserves last-good pointer; repeat NO_OP skips target rewrite cleanly
    cp1, action1 = apply_wap_publication_or_noop(
        existing_checkpoint=None,
        run_id="r1",
        business_date="2026-12-04",
        content_hash="abc123",
        gate_summary=shadow_only,
        next_version="v1",
    )
    assert action1 == "PUBLISHED"
    assert cp1.publication_version == "v1"

    cp_replay, action_replay = apply_wap_publication_or_noop(
        existing_checkpoint=cp1,
        run_id="r2",
        business_date="2026-12-05",
        content_hash="abc123",
        gate_summary=shadow_only,
        next_version="v2",
    )
    assert action_replay == "NO_OP"
    assert cp_replay.publication_version == "v1"
    assert cp_replay.business_date == "2026-12-04"

    with pytest.raises(SoakBoundaryError, match="last-good pointer preserved"):
        apply_wap_publication_or_noop(
            existing_checkpoint=cp1,
            run_id="r3",
            business_date="2026-12-05",
            content_hash="def456",
            gate_summary=safety_fail,
            next_version="v3",
        )

    monkeypatch.setenv("DATAFORGE_SOAK_EXECUTION_MODE", "authorized_vm")
    monkeypatch.setenv("DATAFORGE_GCP_PROJECT_ID", "demo-project")
    monkeypatch.setenv("DATAFORGE_SOAK_TOKEN", "m5token1")
    monkeypatch.setenv("DATAFORGE_SOAK_TARGET_DATASET", "gold")
    with pytest.raises(SoakBoundaryError, match="protected dataset"):
        require_authorized_live_boundaries()


def test_f7_dq_mode_block_vs_warn_propagates_through_dag_stages(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    captured = _install_airflow_sdk_stub(monkeypatch)
    sys.modules.pop("dags.dataforge_daily_platform", None)
    importlib.import_module("dags.dataforge_daily_platform")
    tasks = captured["tasks"]

    advisory_fail_checks = [
        GateCheckOutcome("SAFETY_EMPTY_SOURCE", True, "ENFORCED_SAFETY"),
        GateCheckOutcome("SAFETY_DUPLICATE_PK", True, "ENFORCED_SAFETY"),
        GateCheckOutcome("G2_QUALITY", False, "SHADOW_ADVISORY"),
    ]
    ict = ZoneInfo("Asia/Ho_Chi_Minh")

    # dq_mode="block" MUST stay "block" across resolve -> dbt_candidate_build -> dq_gates_enforce -> wap_publish
    block_recorder = DryRunRecorder()
    monkeypatch.setattr(
        dag_runtime,
        "get_runtime_boundaries",
        lambda payload: MockSoakBoundaries(
            block_recorder, gate_checks_override=advisory_fail_checks
        ),
    )
    monkeypatch.setattr(
        dag_runtime,
        "get_current_context",
        lambda: {
            "dag_run": SimpleNamespace(run_id="scheduled__2026-12-06T02:00:00", run_type="scheduled"),
            "logical_date": datetime(2026, 12, 6, 9, 0, tzinfo=ict),
            "params": {"dry_run": True, "dq_mode": "block"},
        },
    )
    spec_block = tasks["resolve_soak_run"].fn()
    built_block = tasks["dbt_candidate_build"].fn(spec_block, [])
    assert built_block["dq_mode"] == "block"
    assert built_block["run_envelope"]["dq_mode"] == "block"
    gated_block = tasks["dq_gates_enforce"].fn(built_block)
    assert gated_block["enforced_safety_verdict"] == "PASS"
    assert gated_block["shadow_dq_verdict"] == "WARN"
    assert gated_block["publication_blocked"] is True
    with pytest.raises(SoakBoundaryError, match="dq_mode=block"):
        tasks["wap_publish"].fn(gated_block)

    # dq_mode="warn" allows wap_publish dry-run to proceed on advisory WARN
    warn_recorder = DryRunRecorder()
    monkeypatch.setattr(
        dag_runtime,
        "get_runtime_boundaries",
        lambda payload: MockSoakBoundaries(
            warn_recorder, gate_checks_override=advisory_fail_checks
        ),
    )
    monkeypatch.setattr(
        dag_runtime,
        "get_current_context",
        lambda: {
            "dag_run": SimpleNamespace(run_id="scheduled__2026-12-07T02:00:00", run_type="scheduled"),
            "logical_date": datetime(2026, 12, 7, 9, 0, tzinfo=ict),
            "params": {"dry_run": True, "dq_mode": "warn"},
        },
    )
    spec_warn = tasks["resolve_soak_run"].fn()
    built_warn = tasks["dbt_candidate_build"].fn(spec_warn, [])
    gated_warn = tasks["dq_gates_enforce"].fn(built_warn)
    assert gated_warn["publication_blocked"] is False
    published_warn = tasks["wap_publish"].fn(gated_warn)
    assert published_warn["shadow_dq_verdict"] == "WARN"


def test_f6_all_done_failure_telemetry_not_masked_and_zero_weather_completeness(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    captured = _install_airflow_sdk_stub(monkeypatch)
    sys.modules.pop("dags.dataforge_daily_platform", None)
    importlib.import_module("dags.dataforge_daily_platform")
    tasks = captured["tasks"]

    assert tasks["write_run_metadata"].kwargs.get("trigger_rule") == "all_done"
    assert tasks["notify_soak_status"].kwargs.get("trigger_rule") == "all_done"

    class _AirflowTaskTimeout(Exception):
        pass

    class _FakeTI:
        def __init__(
            self,
            task_id: str,
            state: str,
            *,
            xcom_store: dict[tuple[str, str], object] | None = None,
        ) -> None:
            self.task_id = task_id
            self.state = state
            self.dag_id = "dataforge_daily_platform"
            self.try_number = 1
            self._xcom = xcom_store if xcom_store is not None else {}

        def get_task_states(
            self, *, dag_id: str, run_ids: list[str], task_ids: list[str]
        ) -> dict[str, dict[str, str]]:
            assert dag_id == "dataforge_daily_platform"
            assert run_ids == [dag_run_obj.run_id]
            assert set(task_ids) == set(tasks) - {"write_run_metadata", "notify_soak_status"}
            return {run_ids[0]: {ti.task_id: ti.state for ti in ti_states}}

        def xcom_push(self, *, key: str, value: object) -> None:
            self._xcom[(self.task_id, key)] = value

        def xcom_pull(self, *, task_ids: str, key: str) -> object:
            return self._xcom.get((task_ids, key))

    contract = yaml.safe_load(
        (Path(__file__).resolve().parents[1] / "contracts" / "m5_run_metadata.v1.yaml").read_text(
            encoding="utf-8"
        )
    )
    required_props = {p["name"] for p in contract["schema"][0]["properties"] if p.get("required")}

    recorder = DryRunRecorder()
    monkeypatch.setattr(dag_runtime, "get_runtime_boundaries", lambda payload: MockSoakBoundaries(recorder))
    ict = ZoneInfo("Asia/Ho_Chi_Minh")
    logical_dt = datetime(2026, 12, 8, 9, 0, tzinfo=ict)
    xcom_store: dict[tuple[str, str], object] = {}
    ti_states: list[_FakeTI] = []
    dag_run_obj = SimpleNamespace(
        run_id="scheduled__2026-12-08T02:00:00",
        run_type="scheduled",
        logical_date=logical_dt,
        state="running",
    )
    finalizer_ti = _FakeTI("write_run_metadata", "running", xcom_store=xcom_store)
    monkeypatch.setattr(
        dag_runtime,
        "get_current_context",
        lambda: {
            "dag_run": dag_run_obj,
            "task_instance": finalizer_ti,
            "logical_date": logical_dt,
            "params": {"dry_run": True, "dq_mode": "warn"},
        },
    )
    spec = tasks["resolve_soak_run"].fn()

    # Case 1: Real upstream failure (wap_publish failed -> publish_result=None from missing XCom)
    xcom_store.clear()
    ti_states[:] = [
        _FakeTI("resolve_soak_run", "success", xcom_store=xcom_store),
        _FakeTI("dbt_candidate_build", "success", xcom_store=xcom_store),
        _FakeTI(
            "wap_publish",
            "failed",
            xcom_store=xcom_store,
        ),
    ]
    dag_runtime.local_soak_failure_log(
        {"dag_run": dag_run_obj, "task_instance": ti_states[-1], "exception": RuntimeError("wap atomic swap aborted")}
    )
    failed_meta = tasks["write_run_metadata"].fn(spec, None)
    assert required_props.issubset(failed_meta.keys())
    assert failed_meta["status"] == "FAILED"
    assert failed_meta["enforced_safety_verdict"] == "FAIL"
    assert failed_meta["completeness_ok"] is False
    assert failed_meta["published_at"] is None
    assert "wap_publish" in str(failed_meta["error"])
    assert json.loads(failed_meta["gate_verdicts_json"])["wap_publish"] == "FAILED"

    with pytest.raises(SoakBoundaryError, match="FAILED"):
        tasks["notify_soak_status"].fn(failed_meta)
    assert recorder.local_outputs["notify_soak_status"]["status"] == "FAILED"

    # Case 2: Real upstream AirflowTaskTimeout + cascaded upstream_failed TIs + None XCom -> TIMEOUT
    xcom_store.clear()
    timed_out_ti = _FakeTI(
        "dbt_candidate_build",
        "failed",
        xcom_store=xcom_store,
    )
    dag_runtime.local_soak_failure_log(
        {"dag_run": dag_run_obj, "task_instance": timed_out_ti, "exception": _AirflowTaskTimeout("execution timeout 25m")}
    )
    ti_states[:] = [
        _FakeTI("resolve_soak_run", "success", xcom_store=xcom_store),
        timed_out_ti,
        _FakeTI("dq_gates_enforce", "upstream_failed", xcom_store=xcom_store),
        _FakeTI("wap_publish", "upstream_failed", xcom_store=xcom_store),
    ]
    timeout_meta = tasks["write_run_metadata"].fn(spec, None)
    assert required_props.issubset(timeout_meta.keys())
    assert timeout_meta["status"] == "TIMEOUT"
    assert timeout_meta["completeness_ok"] is False
    assert "dbt_candidate_build" in str(timeout_meta["error"])
    assert json.loads(timeout_meta["gate_verdicts_json"])["dbt_candidate_build"] == "TIMEOUT"
    assert json.loads(timeout_meta["gate_verdicts_json"])["wap_publish"] == "UPSTREAM_FAILED"
    with pytest.raises(SoakBoundaryError, match="TIMEOUT"):
        tasks["notify_soak_status"].fn(timeout_meta)

    # Case 3: SDK states have no duration/exception fields. Read the real
    # TimeoutError callback signal rather than guessing from elapsed runtime.
    xcom_store.clear()
    ti_states[:] = [
        _FakeTI("resolve_soak_run", "success", xcom_store=xcom_store),
        _FakeTI(
            "commerce_pg16_load",
            "failed",
            xcom_store=xcom_store,
        ),
        _FakeTI("wap_publish", "upstream_failed", xcom_store=xcom_store),
    ]
    dag_runtime.local_soak_failure_log({
        "dag_run": dag_run_obj, "task_instance": ti_states[1],
        "exception": TimeoutError("load task timeout"),
    })
    dur_timeout_meta = tasks["write_run_metadata"].fn(spec, None)
    assert dur_timeout_meta["status"] == "TIMEOUT"
    assert "commerce_pg16_load" in str(dur_timeout_meta["error"])

    # Case 4: resolve_soak_run itself failed -> BOTH spec_payload=None AND publish_result=None -> fallback spec
    xcom_store.clear()
    ti_states[:] = [
        _FakeTI(
            "resolve_soak_run",
            "failed",
            xcom_store=xcom_store,
        ),
        _FakeTI("dbt_candidate_build", "upstream_failed", xcom_store=xcom_store),
        _FakeTI("wap_publish", "upstream_failed", xcom_store=xcom_store),
    ]
    resolver_fail_meta = tasks["write_run_metadata"].fn(None, None)
    assert required_props.issubset(resolver_fail_meta.keys())
    assert resolver_fail_meta["run_id"] == spec["run_id"]
    assert resolver_fail_meta["dag_run_id"] == "scheduled__2026-12-08T02:00:00"
    assert resolver_fail_meta["logical_date"] == "2026-12-08"
    assert resolver_fail_meta["status"] == "FAILED"
    assert resolver_fail_meta["slo_qualifying"] is False
    assert resolver_fail_meta["completeness_ok"] is False
    assert "resolve_soak_run" in str(resolver_fail_meta["error"])
    with pytest.raises(SoakBoundaryError, match="FAILED"):
        tasks["notify_soak_status"].fn(resolver_fail_meta)

    # Fallback spec helper matches platform.derive_run_id directly across same coordinates.
    fallback_spec = build_fallback_run_spec(
        {"dag_run": dag_run_obj, "logical_date": logical_dt, "params": {}}
    )
    assert fallback_spec["run_id"] == platform.derive_run_id(
        dag_run_obj.run_id, logical_dt.date()
    )

    # Zero weather rows marks completeness_ok=False in both gate and persisted metadata
    ti_states[:] = []
    zero_weather_build = tasks["dbt_candidate_build"].fn(
        spec,
        [
            {"stage": "commerce_incremental_extract_bronze", "rows_extracted": 120},
            {"stage": "weather_cloud_run", "weather_rows": 0, "job_name": "m5-weather-m5token1"},
        ],
    )
    gated_zero = tasks["dq_gates_enforce"].fn(zero_weather_build)
    assert gated_zero["completeness_ok"] is False
    assert gated_zero["enforced_safety_verdict"] == "FAIL"
    assert gated_zero["publication_blocked"] is True

    meta_zero = tasks["write_run_metadata"].fn(
        spec,
        {
            **gated_zero,
            "published": False,
            "error": "empty weather source",
        },
    )
    assert meta_zero["completeness_ok"] is False
    assert json.loads(meta_zero["actual_controls_json"])["weather_rows"] == 0


def test_n7_callback_reread_fallback_and_live_publish_preservation() -> None:
    """Bounded re-read captures delayed timeout XComs, degrades fail-closed if absent, and keeps live publish evidence."""
    sleep_calls: list[float] = []
    pull_counts: dict[str, int] = {}

    class _DelayedTimeoutTI:
        dag_id = "dataforge_daily_platform"

        def get_task_states(
            self, *, dag_id: str, run_ids: list[str], task_ids: list[str]
        ) -> dict[str, dict[str, str]]:
            return {run_ids[0]: {"wap_publish": "failed"}}

        def xcom_pull(self, *, task_ids: str, key: str) -> object:
            pull_counts[task_ids] = pull_counts.get(task_ids, 0) + 1
            if task_ids == "wap_publish" and pull_counts[task_ids] >= 2:
                return {
                    "task_id": "wap_publish",
                    "error_class": "AirflowTaskTimeout",
                    "timed_out": True,
                }
            return None

    dag_run = SimpleNamespace(
        dag_id="dataforge_daily_platform",
        run_id="scheduled__2026-12-08T02:00:00",
        state="running",
    )
    status_reread, _, verdicts_reread = derive_upstream_terminal_outcome(
        {"dag_run": dag_run, "task_instance": _DelayedTimeoutTI()},
        max_xcom_attempts=2,
        poll_delay_s=0.1,
        sleep_fn=sleep_calls.append,
    )
    assert status_reread == "TIMEOUT"
    assert verdicts_reread["wap_publish"] == "TIMEOUT"
    assert sleep_calls == [0.1]

    # If LocalExecutor callback never commits XCom within retries, fail closed as FAILED (never GOOD).
    class _MissingCallbackTI:
        dag_id = "dataforge_daily_platform"

        def get_task_states(
            self, *, dag_id: str, run_ids: list[str], task_ids: list[str]
        ) -> dict[str, dict[str, str]]:
            return {run_ids[0]: {"wap_publish": "failed"}}

        def xcom_pull(self, *, task_ids: str, key: str) -> object:
            return None

    status_lag, err_lag, verdicts_lag = derive_upstream_terminal_outcome(
        {"dag_run": dag_run, "task_instance": _MissingCallbackTI()},
        max_xcom_attempts=2,
        poll_delay_s=0.0,
    )
    assert status_lag == "FAILED"
    assert verdicts_lag["wap_publish"] == "FAILED"
    assert "wap_publish" in str(err_lag)

    # Live publication evidence must remain preserved if upstream fails/times out post-publish.
    boundaries = MockSoakBoundaries(DryRunRecorder())
    daily_spec = platform.build_run_spec(
        logical_date=date(2026, 12, 8),
        dag_run_id="scheduled__2026-12-08T02:00:00",
        dry_run=False,
    )
    spec_with_upstream_fail = {
        "run_id": daily_spec.run_id,
        "dag_run_id": daily_spec.dag_run_id,
        "logical_date": daily_spec.logical_date.isoformat(),
        "business_date": daily_spec.business_date.isoformat(),
        "dry_run": False,
        "run_envelope": {
            "started_at": "2026-12-08T02:00:00Z",
            "dry_run": False,
            "run_classification": "SCHEDULED",
            "slo_qualifying": True,
        },
        "upstream_status": "FAILED",
        "upstream_error": "post-publish notification bridge failed",
    }
    preserved = boundaries.persist_run_metadata(
        spec_with_upstream_fail,
        {
            "status": "SUCCESS",
            "published": True,
            "published_at": "2026-12-08T02:35:00Z",
            "publication_version": "v20261208-001",
            "completeness_ok": True,
            "expected_controls": {"commerce_orders": 120, "weather_rows": 3},
            "actual_controls": {"commerce_orders": 120, "weather_rows": 3},
            "enforced_safety_verdict": "PASS",
            "shadow_dq_verdict": "PASS",
        },
    )
    assert preserved["status"] == "FAILED"
    assert preserved["enforced_safety_verdict"] == "FAIL"
    assert preserved["completeness_ok"] is False
    assert preserved["published"] is True
    assert preserved["published_at"] == "2026-12-08T02:35:00Z"
    assert preserved["publication_version"] == "v20261208-001"


def test_d1_soak_structured_logging_matches_all_monitoring_filters(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """DAG & runtime emit JSON payloads matching monitoring.tf metrics (heartbeat, dq_failure, cost)."""
    from dataforge.soak.adapters import build_soak_log_payload, emit_soak_structured_log

    class _FakeCreds:
        valid = True
        token = "fake-token"

        def refresh(self, _req: object) -> None:
            return None

    class _CaptureHTTP:
        def __init__(self) -> None:
            self.entries: list[dict[str, object]] = []

        def post(self, url: str, *, headers: dict[str, str], json: dict[str, object], timeout: tuple[int, int]) -> object:
            del url, headers, timeout
            self.entries.extend(json["entries"])  # type: ignore[arg-type]
            return SimpleNamespace(status_code=200)

    http = _CaptureHTTP()
    sink = CloudLoggingEventSink(
        project="demo-project",
        log_name="dataforge-m5-m5token1",
        http=http,
        credentials_factory=lambda: _FakeCreds(),
    )
    mon_tf = (
        Path(__file__).resolve().parents[1] / "cloud" / "terraform" / "soak" / "monitoring.tf"
    ).read_text(encoding="utf-8")
    assert 'logName="projects/${var.project_id}/logs/dataforge-m5-${var.run_token}"' in mon_tf
    assert 'AND jsonPayload.phase="m5"' in mon_tf
    assert mon_tf.count("enabled      = var.enable_alert_policies") == 3
    threshold_filters = re.findall(r'condition_threshold\s*\{.*?\bfilter\s*=\s*([^\n]+)', mon_tf, re.S)
    assert len(threshold_filters) == 3
    assert all('AND resource.type=\\"global\\"' in f for f in threshold_filters)
    promql_queries = re.findall(r'condition_prometheus_query_language\s*\{.*?\bquery\s*=\s*([^\n]+)', mon_tf, re.S)
    assert len(promql_queries) == 1
    assert '{monitored_resource=\\"global\\"}' in promql_queries[0]

    # Exercise live emission path in unit test using mock CloudLoggingEventSink HTTP client.
    captured = _install_airflow_sdk_stub(monkeypatch)
    sys.modules.pop("dags.dataforge_daily_platform", None)
    importlib.import_module("dags.dataforge_daily_platform")
    tasks = captured["tasks"]

    monkeypatch.setenv("DATAFORGE_SOAK_EXECUTION_MODE", "authorized_vm")
    monkeypatch.setenv("DATAFORGE_GCP_PROJECT_ID", "demo-project")
    monkeypatch.setenv("DATAFORGE_SOAK_TOKEN", "m5token1")
    monkeypatch.setattr(
        "dataforge.dq.observability.CloudLoggingEventSink",
        lambda project, log_name: CloudLoggingEventSink(
            project=project,
            log_name=log_name,
            http=http,
            credentials_factory=lambda: _FakeCreds(),
        ),
    )

    dry_dag_run = SimpleNamespace(
        dag_id="dataforge_daily_platform",
        run_id="manual__dry-callback",
        conf={"dry_run": True},
    )
    dag_runtime.local_soak_deadline_log(context={"dag_run": dry_dag_run})
    dag_runtime.local_soak_failure_log(
        {
            "dag_run": dry_dag_run,
            "params": {"dry_run": True},
            "task_instance": SimpleNamespace(task_id="dq_gates_enforce", try_number=1),
            "exception": RuntimeError("offline dry-run failure"),
        }
    )
    assert http.entries == []

    dag_run = SimpleNamespace(
        dag_id="dataforge_daily_platform",
        run_id="scheduled__2026-12-05T02:00:00",
        conf={"dry_run": False},
    )
    dag_runtime.local_soak_deadline_log(context={"dag_run": dag_run})
    dag_runtime.local_soak_failure_log(
        {
            "dag_run": dag_run,
            "task_instance": SimpleNamespace(task_id="dq_gates_enforce", try_number=1),
            "exception": RuntimeError("G1 P1 blocked"),
        }
    )

    recorder = DryRunRecorder()
    monkeypatch.setattr(dag_runtime, "get_runtime_boundaries", lambda _payload: MockSoakBoundaries(recorder))
    monkeypatch.setattr(dag_runtime, "require_authorized_live_boundaries", lambda: None)
    tasks["notify_soak_status"].fn(
        {
            "run_id": "run-d1-ok",
            "status": "DRY_RUN_SKELETON",
            "dry_run": False,
            "estimated_cost_usd": 1.5,
            "billed_bytes": 123456,
        }
    )

    with pytest.raises(SoakBoundaryError, match="FAILED"):
        tasks["notify_soak_status"].fn(
            {
                "run_id": "run-d1-fail",
                "status": "FAILED",
                "error": "G1 schema failure",
                "dry_run": False,
            }
        )

    # Also verify direct emit helper enforces event_type allowlist & phase="m5".
    emit_soak_structured_log(
        build_soak_log_payload(event_type="SOAK_COST_EVENT", severity="WARNING", run_id="direct-cost"),
        cloud_sink=sink,
    )

    assert len(http.entries) >= 6
    assert all(e["logName"] == "projects/demo-project/logs/dataforge-m5-m5token1" for e in http.entries)
    payloads = [e["jsonPayload"] for e in http.entries]
    assert all(isinstance(p, dict) and p.get("phase") == "m5" for p in payloads)

    # 1. monitoring.tf dq_failure + dq_p1 (SOAK_DEADLINE_MISSED AND DQ_GATE_FAILED w/ severity=P1)
    assert any(
        p["event_type"] == "SOAK_DEADLINE_MISSED" and p["severity"] == "P1"
        for p in payloads
    )
    assert any(
        p["event_type"] == "DQ_GATE_FAILED" and p["severity"] == "P1"
        for p in payloads
    )
    # 2. monitoring.tf heartbeat
    assert any(p["event_type"] == "SOAK_HEARTBEAT" for p in payloads)
    assert not any(
        p["event_type"] == "SOAK_HEARTBEAT" and p.get("status") in {"FAILED", "TIMEOUT"}
        for p in payloads
    )
    # 3. monitoring.tf cost
    assert any(p["event_type"] == "SOAK_COST_EVENT" and p["severity"] == "WARNING" for p in payloads)
