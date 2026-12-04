"""Offline runtime integrity and small mocked dry-run tests for M5.2 B-R1/B-R2/B-R3."""

from __future__ import annotations

import importlib
import json
import sys
from datetime import date, datetime, timezone
from decimal import Decimal
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import pytest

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
    assert notified["notified"] is False
    assert notified["cloud_writes"] == 0

    assert platform.main(["--dry-run", "--logical-date", "2026-12-05"]) == 0
    cli_payload = json.loads(capsys.readouterr().out)
    assert cli_payload["cloud_writes"] == 0
    assert cli_payload["dry_run"] is True


def test_b_r2_boundary_isolation_scalar_typed_equality_and_wap_recovery(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    assert validate_soak_bucket("dataforge-m5-m5token1") == "dataforge-m5-m5token1"
    for bad_bucket in (
        "example-bronze",
        "example-tfstate-2026",
        "dataforge-m3-abc12345",
        "arbitrary-bucket",
    ):
        with pytest.raises(SoakBoundaryError):
            validate_soak_bucket(bad_bucket)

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
