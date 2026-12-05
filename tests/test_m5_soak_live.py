"""Offline safety and DAG-routing coverage for the authorized M5 live boundaries."""

from __future__ import annotations

import importlib
import json
import sys
from datetime import date, datetime, timezone
from types import SimpleNamespace
from typing import Any

import pytest

from cloud.jobs.m5_weather.weather_job import M5WeatherJobError, _read_dispatch_manifest
from dataforge.soak.adapters import (
    SoakBoundaryError,
    emit_soak_structured_log,
    require_authorized_live_boundaries,
)
from dataforge.soak.live import (
    LiveSoakBoundaries,
    resolve_r_expiration,
    validate_soak_object_name,
    validate_soak_table_id,
)
from tests.test_m5_soak_skeleton import _install_airflow_sdk_stub


class _LiveRecorder:
    """Fake cloud and data clients behind the real DAG task path."""

    def __init__(self) -> None:
        self.calls: list[str] = []

    def _result(self, name: str, payload: dict[str, Any] | None = None) -> dict[str, Any]:
        self.calls.append(name)
        return {**(payload or {}), "stage": name, "dry_run": False}

    def generate_daily_commerce(self, spec: dict[str, Any]) -> dict[str, Any]:
        return self._result("commerce_generator_daily", {**spec, "operations": [], "expected_controls": {"commerce_orders": 8, "weather_rows": 3}})

    def load_pg16_commerce(self, spec: dict[str, Any], generated: dict[str, Any]) -> dict[str, Any]:
        assert generated["stage"] == "commerce_generator_daily"
        return self._result("commerce_pg16_load", spec)

    def extract_bronze_commerce(self, spec: dict[str, Any], pg_loaded: dict[str, Any]) -> dict[str, Any]:
        assert pg_loaded["stage"] == "commerce_pg16_load"
        return self._result("commerce_incremental_extract_bronze", spec)

    def invoke_weather_cloud_run(self, spec: dict[str, Any]) -> dict[str, Any]:
        return self._result("weather_cloud_run", {**spec, "weather_rows": 3})

    def run_dbt_soak_candidate(self, spec: dict[str, Any], upstreams: list[dict[str, Any]]) -> dict[str, Any]:
        assert len(upstreams) == 2
        return self._result("dbt_candidate_build", {**spec, "actual_controls": {"commerce_orders": 8, "weather_rows": 3}})

    def evaluate_dq_gates(self, spec: dict[str, Any], dbt_build: dict[str, Any]) -> dict[str, Any]:
        assert dbt_build["stage"] == "dbt_candidate_build"
        return self._result("dq_gates_shadow", spec)

    def publish_wap(self, spec: dict[str, Any], gate_result: dict[str, Any]) -> dict[str, Any]:
        assert gate_result["stage"] == "dq_gates_shadow"
        return self._result("wap_publish", {**spec, "status": "SUCCESS", "published": True})

    def persist_run_metadata(self, spec: dict[str, Any], publish_result: dict[str, Any] | None) -> dict[str, Any]:
        assert publish_result is not None and publish_result["stage"] == "wap_publish"
        return self._result("write_run_metadata", {**spec, "status": "SUCCESS", "destination": "m_soak_dq.run_metadata"})

    def notify_status(self, metadata: dict[str, Any]) -> dict[str, Any]:
        assert metadata["destination"] == "m_soak_dq.run_metadata"
        return self._result("notify_soak_status", {"run_id": metadata["run_id"], "severity": "INFO"})


def test_authorized_vm_factory_returns_live_boundary_and_keeps_guards(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DATAFORGE_SOAK_EXECUTION_MODE", "authorized_vm")
    monkeypatch.setenv("DATAFORGE_GCP_PROJECT_ID", "demo-project")
    monkeypatch.setenv("DATAFORGE_SOAK_TOKEN", "m5token1")
    monkeypatch.delenv("DATAFORGE_SOAK_TARGET_DATASET", raising=False)

    boundaries = require_authorized_live_boundaries()
    assert isinstance(boundaries, LiveSoakBoundaries)
    assert boundaries.project_id == "demo-project"
    assert boundaries.bucket_name == "demo-project-dataforge-m5-m5token1"

    monkeypatch.setenv("DATAFORGE_SOAK_EXECUTION_MODE", "local")
    with pytest.raises(NotImplementedError, match="authorized_vm"):
        require_authorized_live_boundaries()

    monkeypatch.setenv("DATAFORGE_SOAK_EXECUTION_MODE", "authorized_vm")
    monkeypatch.setenv("DATAFORGE_SOAK_TARGET_DATASET", "silver")
    with pytest.raises(SoakBoundaryError, match="protected dataset"):
        require_authorized_live_boundaries()


def test_live_boundary_contract_and_destination_expiry_are_explicit() -> None:
    methods = (
        "generate_daily_commerce",
        "load_pg16_commerce",
        "extract_bronze_commerce",
        "invoke_weather_cloud_run",
        "run_dbt_soak_candidate",
        "evaluate_dq_gates",
        "publish_wap",
        "persist_run_metadata",
        "notify_status",
    )
    assert all(callable(getattr(LiveSoakBoundaries, name, None)) for name in methods)
    assert validate_soak_table_id("demo-project.m_soak_raw.commerce_orders", project_id="demo-project") == (
        "demo-project",
        "m_soak_raw",
        "commerce_orders",
    )
    assert validate_soak_object_name("bronze/commerce/run-a/part-1.parquet") == "bronze/commerce/run-a/part-1.parquet"
    assert resolve_r_expiration("2027-01-01T00:00:00Z").isoformat() == "2027-01-01T00:00:00+00:00"
    with pytest.raises(ValueError, match="outside"):
        validate_soak_table_id("demo-project.m_soak_bad.orders", project_id="demo-project")
    with pytest.raises(SoakBoundaryError, match="outside"):
        validate_soak_object_name("retained/table.parquet")


def test_live_fake_boundaries_execute_entire_dag_path(monkeypatch: pytest.MonkeyPatch) -> None:
    captured = _install_airflow_sdk_stub(monkeypatch)
    sys.modules.pop("dags.dataforge_daily_platform", None)
    dag_mod = importlib.import_module("dags.dataforge_daily_platform")
    recorder = _LiveRecorder()
    monkeypatch.setenv("DATAFORGE_SOAK_EXECUTION_MODE", "authorized_vm")
    monkeypatch.setenv("DATAFORGE_GCP_PROJECT_ID", "demo-project")
    monkeypatch.setenv("DATAFORGE_SOAK_TOKEN", "m5token1")
    monkeypatch.setattr(dag_mod, "require_authorized_live_boundaries", lambda: recorder)
    monkeypatch.setattr(dag_mod, "emit_soak_structured_log", lambda payload, **kwargs: payload)

    ict = __import__("zoneinfo").ZoneInfo("Asia/Ho_Chi_Minh")
    monkeypatch.setattr(
        dag_mod,
        "get_current_context",
        lambda: {
            "dag_run": SimpleNamespace(run_id="manual__live-test", run_type="manual", conf={"dry_run": False}),
            "logical_date": __import__("datetime").datetime(2026, 12, 5, 9, 0, tzinfo=ict),
            "params": {"dry_run": False, "dq_mode": "warn", "allow_off_slo_diagnostic": True},
            "task_instance": SimpleNamespace(try_number=2),
        },
    )
    tasks = captured["tasks"]

    spec = tasks["resolve_soak_run"].fn()
    assert spec["dry_run"] is False
    commerce = tasks["commerce_generator_daily"].fn(spec)
    loaded = tasks["commerce_pg16_load"].fn(commerce)
    extracted = tasks["commerce_incremental_extract_bronze"].fn(loaded)
    weather = tasks["weather_cloud_run"].fn(spec)
    built = tasks["dbt_candidate_build"].fn(spec, [extracted, weather])
    gated = tasks["dq_gates_shadow"].fn(built)
    published = tasks["wap_publish"].fn(gated)
    metadata = tasks["write_run_metadata"].fn(spec, published)
    notification = tasks["notify_soak_status"].fn(metadata)

    assert recorder.calls == [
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
    assert published["published"] is True
    assert metadata["destination"] == "m_soak_dq.run_metadata"
    assert metadata["attempt"] == 2
    assert notification["stage"] == "notify_soak_status"


def test_live_log_insert_ids_distinguish_task_attempts() -> None:
    class _Sink:
        def __init__(self) -> None:
            self.ids: list[str] = []

        def write_payload_batch(self, entries: list[tuple[dict[str, Any], str, str]]) -> None:
            self.ids.extend(entry[2] for entry in entries)

    sink = _Sink()
    common = {"event_type": "DQ_GATE_FAILED", "severity": "P1", "run_id": "run-a", "task_id": "task-a"}
    emit_soak_structured_log({**common, "try_number": 1}, cloud_sink=sink)
    emit_soak_structured_log({**common, "try_number": 2}, cloud_sink=sink)
    assert len(sink.ids) == 2
    assert sink.ids[0] != sink.ids[1]


def test_m5_weather_source_has_no_week7_target_references() -> None:
    root = __import__("pathlib").Path(__file__).resolve().parents[1]
    source = (root / "cloud" / "jobs" / "m5_weather" / "weather_job.py").read_text(encoding="utf-8")
    assert "week7_weather" not in source.lower()
    assert "weather_mini3" not in source.lower()
    assert "_bronze" not in source.lower()
    assert "m_soak_raw" in source


def test_weather_job_requires_and_uses_dag_written_dispatch_manifest() -> None:
    class _Blob:
        def __init__(self, document: bytes | None) -> None:
            self.document = document

        def reload(self) -> None:
            if self.document is None:
                raise type("NotFound", (Exception,), {})()

        def download_as_bytes(self) -> bytes:
            assert self.document is not None
            return self.document

    class _Bucket:
        def __init__(self, document: bytes | None) -> None:
            self.document = document

        def blob(self, _name: str) -> _Blob:
            return _Blob(self.document)

    dispatch_day = date(2026, 12, 5)
    r_value = "2027-01-01T00:00:00Z"
    document = json.dumps(
        {
            "observation_date": "2026-11-28",
            "business_date": "2026-12-04",
            "provinces": ["HCM", "HN", "DN"],
            "r_timestamp": r_value,
        }
    ).encode()
    observation, business, provinces, expiration = _read_dispatch_manifest(
        _Bucket(document), dispatch_date=dispatch_day, today=dispatch_day
    )
    assert observation == date(2026, 11, 28)
    assert business == date(2026, 12, 4)
    assert provinces == ["HCM", "HN", "DN"]
    assert expiration == datetime(2027, 1, 1, tzinfo=timezone.utc)

    with pytest.raises(M5WeatherJobError, match="manifest is required"):
        _read_dispatch_manifest(_Bucket(None), dispatch_date=dispatch_day, today=dispatch_day)


def test_weather_dispatch_is_started_without_cloud_run_overrides() -> None:
    root = __import__("pathlib").Path(__file__).resolve().parents[1]
    source = (root / "src" / "dataforge" / "soak" / "live.py").read_text(encoding="utf-8")
    assert "# Never pass container overrides" in source
    assert "json={}, timeout=30" in source
    assert "runWithOverrides" not in source
