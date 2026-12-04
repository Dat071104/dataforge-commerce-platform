"""Offline runtime integrity and small mocked dry-run tests for M5.2 B-R1/B-R2/B-R3."""

from __future__ import annotations

import importlib
import json
import sys
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import pytest
import yaml

from dataforge.soak import platform
from dataforge.soak.adapters import (
    DryRunRecorder,
    GateCheckOutcome,
    MockSoakBoundaries,
    SoakBoundaryError,
    apply_wap_publication_or_noop,
    classify_gate_verdicts,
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
    dag_mod = importlib.import_module("dags.dataforge_daily_platform")
    tasks = captured["tasks"]

    assert tasks["weather_cloud_run"].kwargs.get("pool") == "cloud_run_submissions"

    recorder = DryRunRecorder()
    monkeypatch.setattr(dag_mod, "_get_boundaries", lambda payload: MockSoakBoundaries(recorder))

    ict = ZoneInfo("Asia/Ho_Chi_Minh")
    fake_ctx = {
        "dag_run": SimpleNamespace(run_id="scheduled__2026-12-05T02:00:00", run_type="scheduled"),
        "logical_date": datetime(2026, 12, 5, 9, 0, tzinfo=ict),
        "params": {"dry_run": True, "dq_mode": "warn"},
    }
    monkeypatch.setattr(dag_mod, "get_current_context", lambda: fake_ctx)

    spec = tasks["resolve_soak_run"].fn()
    c_gen = tasks["commerce_generator_daily"].fn(spec)
    c_pg = tasks["commerce_pg16_load"].fn(c_gen)
    c_ext = tasks["commerce_incremental_extract_bronze"].fn(c_pg)
    w_run = tasks["weather_cloud_run"].fn(spec)
    built = tasks["dbt_candidate_build"].fn(spec, [c_ext, w_run])
    gated = tasks["dq_gates_shadow"].fn(built)
    published = tasks["wap_publish"].fn(gated)
    meta = tasks["write_run_metadata"].fn(spec, published)
    notified = tasks["notify_soak_status"].fn(meta)

    assert recorder.executed_stages == [
        "commerce_generator_daily",
        "commerce_pg16_load",
        "commerce_incremental_extract_bronze",
        "weather_cloud_run",
        "dbt_candidate_build",
        "dq_gates_shadow",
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
    assert json.loads(meta["actual_controls_json"]) == {"commerce_orders": 120, "weather_rows": 3}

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
        business_date="2026-12-04",
        content_hash="abc123",
        gate_summary=shadow_only,
        next_version="v2",
    )
    assert action_replay == "NO_OP"
    assert cp_replay.publication_version == "v1"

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
    dag_mod = importlib.import_module("dags.dataforge_daily_platform")
    tasks = captured["tasks"]

    advisory_fail_checks = [
        GateCheckOutcome("SAFETY_EMPTY_SOURCE", True, "ENFORCED_SAFETY"),
        GateCheckOutcome("SAFETY_DUPLICATE_PK", True, "ENFORCED_SAFETY"),
        GateCheckOutcome("G2_QUALITY", False, "SHADOW_ADVISORY"),
    ]
    ict = ZoneInfo("Asia/Ho_Chi_Minh")

    # dq_mode="block" MUST stay "block" across resolve -> dbt_candidate_build -> dq_gates_shadow -> wap_publish
    block_recorder = DryRunRecorder()
    monkeypatch.setattr(
        dag_mod,
        "_get_boundaries",
        lambda payload: MockSoakBoundaries(
            block_recorder, gate_checks_override=advisory_fail_checks
        ),
    )
    monkeypatch.setattr(
        dag_mod,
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
    gated_block = tasks["dq_gates_shadow"].fn(built_block)
    assert gated_block["enforced_safety_verdict"] == "PASS"
    assert gated_block["shadow_dq_verdict"] == "WARN"
    assert gated_block["publication_blocked"] is True
    with pytest.raises(SoakBoundaryError, match="dq_mode=block"):
        tasks["wap_publish"].fn(gated_block)

    # dq_mode="warn" allows wap_publish dry-run to proceed on advisory WARN
    warn_recorder = DryRunRecorder()
    monkeypatch.setattr(
        dag_mod,
        "_get_boundaries",
        lambda payload: MockSoakBoundaries(
            warn_recorder, gate_checks_override=advisory_fail_checks
        ),
    )
    monkeypatch.setattr(
        dag_mod,
        "get_current_context",
        lambda: {
            "dag_run": SimpleNamespace(run_id="scheduled__2026-12-07T02:00:00", run_type="scheduled"),
            "logical_date": datetime(2026, 12, 7, 9, 0, tzinfo=ict),
            "params": {"dry_run": True, "dq_mode": "warn"},
        },
    )
    spec_warn = tasks["resolve_soak_run"].fn()
    built_warn = tasks["dbt_candidate_build"].fn(spec_warn, [])
    gated_warn = tasks["dq_gates_shadow"].fn(built_warn)
    assert gated_warn["publication_blocked"] is False
    published_warn = tasks["wap_publish"].fn(gated_warn)
    assert published_warn["shadow_dq_verdict"] == "WARN"


def test_f6_all_done_failure_telemetry_not_masked_and_zero_weather_completeness(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    captured = _install_airflow_sdk_stub(monkeypatch)
    sys.modules.pop("dags.dataforge_daily_platform", None)
    dag_mod = importlib.import_module("dags.dataforge_daily_platform")
    tasks = captured["tasks"]

    assert tasks["write_run_metadata"].kwargs.get("trigger_rule") == "all_done"
    assert tasks["notify_soak_status"].kwargs.get("trigger_rule") == "all_done"

    recorder = DryRunRecorder()
    monkeypatch.setattr(dag_mod, "_get_boundaries", lambda payload: MockSoakBoundaries(recorder))
    ict = ZoneInfo("Asia/Ho_Chi_Minh")
    monkeypatch.setattr(
        dag_mod,
        "get_current_context",
        lambda: {
            "dag_run": SimpleNamespace(run_id="scheduled__2026-12-08T02:00:00", run_type="scheduled"),
            "logical_date": datetime(2026, 12, 8, 9, 0, tzinfo=ict),
            "params": {"dry_run": True, "dq_mode": "warn"},
        },
    )
    spec = tasks["resolve_soak_run"].fn()

    # Upstream failure (publish_result=None) writes FAILED metadata and notify still raises!
    failed_meta = tasks["write_run_metadata"].fn(spec, None)
    assert failed_meta["status"] == "FAILED"
    assert failed_meta["enforced_safety_verdict"] == "FAIL"
    assert failed_meta["completeness_ok"] is False
    assert failed_meta["published_at"] is None
    assert failed_meta["error"]

    with pytest.raises(SoakBoundaryError, match="FAILED"):
        tasks["notify_soak_status"].fn(failed_meta)
    assert recorder.local_outputs["notify_soak_status"]["status"] == "FAILED"

    # Timeout upstream also records TIMEOUT and fails loudly
    timeout_meta = tasks["write_run_metadata"].fn(
        spec, {"status": "TIMEOUT", "error": "dagrun timeout exceeded"}
    )
    assert timeout_meta["status"] == "TIMEOUT"
    assert timeout_meta["completeness_ok"] is False
    with pytest.raises(SoakBoundaryError, match="TIMEOUT"):
        tasks["notify_soak_status"].fn(timeout_meta)

    # Zero weather rows marks completeness_ok=False in both gate and persisted metadata
    zero_weather_build = tasks["dbt_candidate_build"].fn(
        spec,
        [
            {"stage": "commerce_incremental_extract_bronze", "rows_extracted": 120},
            {"stage": "weather_cloud_run", "weather_rows": 0, "job_name": "m5-weather-m5token1"},
        ],
    )
    gated_zero = tasks["dq_gates_shadow"].fn(zero_weather_build)
    assert gated_zero["completeness_ok"] is False
    assert gated_zero["enforced_safety_verdict"] == "FAIL"
    assert gated_zero["publication_blocked"] is True

    meta_zero = tasks["write_run_metadata"].fn(
        spec,
        {
            **gated_zero,
            "published": False,
            "status": "FAILED",
            "error": "empty weather source",
        },
    )
    assert meta_zero["completeness_ok"] is False
    assert json.loads(meta_zero["actual_controls_json"])["weather_rows"] == 0
