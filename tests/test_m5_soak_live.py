"""Offline safety and DAG-routing coverage for the authorized M5 live boundaries."""

from __future__ import annotations

import importlib
import json
import os
import sys
from datetime import date, datetime, timedelta, timezone
from enum import Enum
from types import SimpleNamespace
from typing import Any
from zoneinfo import ZoneInfo

import pytest

from cloud.jobs.m5_weather.weather_job import (
    M5WeatherJobError,
    _read_dispatch_manifest,
    dispatch_manifest_object_name,
    parse_r_expiration,
)
from dataforge.soak import dag_runtime
from dataforge.soak.adapters import (
    SoakBoundaryError,
    build_fallback_run_spec,
    derive_upstream_terminal_outcome,
    emit_soak_structured_log,
    require_authorized_live_boundaries,
)
from dataforge.soak.live import (
    LiveSoakBoundaries,
    _medium_order_net_amounts,
    parse_soak_relation_name,
    resolve_r_expiration,
    validate_soak_object_name,
    validate_soak_table_id,
)
from tests.test_m5_soak_skeleton import _install_airflow_sdk_stub


class _FakePreconditionFailed(Exception):
    code = 412


class _FakeNotFound(Exception):
    code = 404


class _FakeBlob:
    def __init__(self, bucket: "_FakeBucket", name: str) -> None:
        self.bucket = bucket
        self.name = name
        self.generation: int | None = None
        self.size: int | None = None
        self.crc32c: str | None = None
        self.metadata: dict[str, str] | None = None

    def reload(self) -> None:
        stored = self.bucket.objects.get(self.name)
        if stored is None:
            raise _FakeNotFound()
        self.generation = stored["generation"]
        self.size = len(stored["payload"])
        self.crc32c = "fake-crc"
        self.metadata = stored["metadata"]

    def download_as_bytes(self) -> bytes:
        self.reload()
        return self.bucket.objects[self.name]["payload"]

    def upload_from_string(
        self,
        payload: bytes,
        *,
        content_type: str,
        if_generation_match: int,
        checksum: str,
    ) -> None:
        del content_type, checksum
        if if_generation_match != 0:
            raise AssertionError("fake storage only permits create-only writes")
        if self.name in self.bucket.objects:
            raise _FakePreconditionFailed()
        self.bucket.generation += 1
        self.bucket.objects[self.name] = {
            "generation": self.bucket.generation,
            "payload": payload if isinstance(payload, bytes) else payload.encode(),
            "metadata": dict(self.metadata or {}),
        }
        self.reload()


class _FakeBucket:
    def __init__(self) -> None:
        self.objects: dict[str, dict[str, Any]] = {}
        self.generation = 1000

    def blob(self, name: str, generation: int | None = None) -> _FakeBlob:
        del generation
        return _FakeBlob(self, name)


class _FakeStorageClient:
    def __init__(self) -> None:
        self._buckets: dict[str, _FakeBucket] = {}

    def bucket(self, name: str) -> _FakeBucket:
        return self._buckets.setdefault(name, _FakeBucket())


class _FakeQueryJob:
    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self._rows = rows
        self.job_id = "fake-weather-count-job"
        self.total_bytes_billed = 0
        self.slot_millis = 0

    def result(self, *, timeout: int) -> list[dict[str, Any]]:
        assert timeout == 900
        return self._rows


class _FakeBigQueryClient:
    def query(self, sql: str, *, job_config: object, location: str) -> _FakeQueryJob:
        del job_config, location
        assert "m_soak_raw.weather_landing" in sql
        return _FakeQueryJob([{"cnt": 3}])


class _FakeResponse:
    def __init__(self, body: dict[str, Any], *, status_code: int = 200) -> None:
        self.body = body
        self.status_code = status_code

    def json(self) -> dict[str, Any]:
        return self.body


class _FakeCloudRunHttp:
    def __init__(self) -> None:
        self.posts: list[dict[str, Any]] = []
        self.execution_gets: list[str] = []
        self.list_gets = 0
        self.post_statuses: list[int] = []
        self.metadata_name: str | None = (
            "projects/demo-project/locations/us-central1/jobs/m5-weather-m5token1/executions/run-a"
        )

    def post(self, url: str, *, headers: dict[str, str], json: dict[str, Any], timeout: int) -> _FakeResponse:
        del headers
        assert timeout == 30
        assert url.endswith(":run")
        assert json == {}  # no per-run container overrides
        self.posts.append({"url": url, "body": json})
        status_code = self.post_statuses.pop(0) if self.post_statuses else 200
        body = {"metadata": {}}
        if self.metadata_name:
            body["metadata"]["name"] = self.metadata_name
        return _FakeResponse(
            body,
            status_code=status_code,
        )

    def get(self, url: str, *, headers: dict[str, str], timeout: int) -> _FakeResponse:
        del headers
        if "/executions?" in url:
            self.list_gets += 1
            raise AssertionError("Cloud Run retries must not call executions.list")
        assert timeout == 20
        self.execution_gets.append(url)
        return _FakeResponse(
            {
                "conditions": [{"type": "Completed", "state": "CONDITION_SUCCEEDED"}],
                "succeededCount": 1,
                "failedCount": 0,
            }
        )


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
        return self._result("dq_gates_enforce", spec)

    def publish_wap(self, spec: dict[str, Any], gate_result: dict[str, Any]) -> dict[str, Any]:
        assert gate_result["stage"] == "dq_gates_enforce"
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
    monkeypatch.setenv("DATAFORGE_SOAK_R_TIMESTAMP", "2027-01-01T00:00:00Z")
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


def test_medium_seed_amount_is_derived_from_generated_order_items() -> None:
    values = _medium_order_net_amounts(
        [
            ("item-1", "order-1", "product-1", "2", "100.00", "0.1000"),
            ("item-2", "order-1", "product-2", "1", "50.00", "0.0000"),
        ]
    )
    assert str(values["order-1"]) == "230.00"
    assert _medium_order_net_amounts([]) == {}


@pytest.mark.parametrize(
    "relation_name",
    (
        "`demo-project`.`m_soak_marts`.`mart_soak_commerce_weather_daily`",
        "demo-project.m_soak_marts.mart_soak_commerce_weather_daily",
    ),
)
def test_dbt_relation_parser_accepts_supported_bigquery_formats(relation_name: str) -> None:
    assert parse_soak_relation_name(relation_name, project_id="demo-project") == (
        "demo-project.m_soak_marts.mart_soak_commerce_weather_daily"
    )


def test_dbt_relation_parser_rejects_foreign_or_protected_relations() -> None:
    with pytest.raises(SoakBoundaryError, match="mismatch"):
        parse_soak_relation_name("foreign-project.m_soak_marts.mart_x", project_id="demo-project")
    with pytest.raises(ValueError, match="protected|outside"):
        parse_soak_relation_name("demo-project.silver.orders", project_id="demo-project")


def test_live_fake_boundaries_execute_entire_dag_path(monkeypatch: pytest.MonkeyPatch) -> None:
    captured = _install_airflow_sdk_stub(monkeypatch)
    sys.modules.pop("dags.dataforge_daily_platform", None)
    importlib.import_module("dags.dataforge_daily_platform")
    recorder = _LiveRecorder()
    monkeypatch.setenv("DATAFORGE_SOAK_EXECUTION_MODE", "authorized_vm")
    monkeypatch.setenv("DATAFORGE_GCP_PROJECT_ID", "demo-project")
    monkeypatch.setenv("DATAFORGE_SOAK_TOKEN", "m5token1")
    monkeypatch.setattr(dag_runtime, "require_authorized_live_boundaries", lambda: recorder)
    monkeypatch.setattr(dag_runtime, "emit_soak_structured_log", lambda payload, **kwargs: payload)

    ict = __import__("zoneinfo").ZoneInfo("Asia/Ho_Chi_Minh")
    monkeypatch.setattr(
        dag_runtime,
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
    gated = tasks["dq_gates_enforce"].fn(built)
    published = tasks["wap_publish"].fn(gated)
    metadata = tasks["write_run_metadata"].fn(spec, published)
    notification = tasks["notify_soak_status"].fn(metadata)

    assert recorder.calls == [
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
    assert published["published"] is True
    assert metadata["destination"] == "m_soak_dq.run_metadata"
    assert metadata["attempt"] == 2
    assert notification["stage"] == "notify_soak_status"


@pytest.mark.parametrize(
    ("mode", "schedule_flag", "conf", "expected_dry_run"),
    (
        ("authorized_vm", "enabled", None, False),
        ("authorized_vm", "enabled", {"dry_run": True}, True),
        ("authorized_vm", "enabled", {"dry_run": False}, False),
        ("authorized_vm", "disabled", None, True),
        ("authorized_vm", "disabled", {"dry_run": True}, True),
        ("authorized_vm", "disabled", {"dry_run": False}, False),
        ("local", "enabled", None, True),
        ("local", "enabled", {"dry_run": True}, True),
        ("local", "disabled", {"dry_run": False}, False),
        ("local", "enabled", {"dry_run": False}, False),
        ("local", "disabled", None, True),
        ("local", "disabled", {"dry_run": True}, True),
    ),
)
def test_effective_dry_run_is_shared_by_resolver_and_callbacks(
    monkeypatch: pytest.MonkeyPatch,
    mode: str,
    schedule_flag: str,
    conf: dict[str, Any] | None,
    expected_dry_run: bool,
) -> None:
    captured = _install_airflow_sdk_stub(monkeypatch)
    sys.modules.pop("dags.dataforge_daily_platform", None)
    importlib.import_module("dags.dataforge_daily_platform")
    logged_dry_run: list[bool] = []
    monkeypatch.setenv("DATAFORGE_SOAK_EXECUTION_MODE", mode)
    monkeypatch.setenv("DATAFORGE_SOAK_LIVE_SCHEDULE", schedule_flag)
    monkeypatch.setenv("DATAFORGE_GCP_PROJECT_ID", "demo-project")
    monkeypatch.setenv("DATAFORGE_SOAK_TOKEN", "m5token1")
    monkeypatch.setattr(dag_runtime, "require_authorized_live_boundaries", lambda: object())
    monkeypatch.setattr(
        dag_runtime,
        "emit_soak_structured_log",
        lambda _payload, *, dry_run=False, **_kwargs: logged_dry_run.append(dry_run),
    )
    run_conf = conf or {}
    context = {
        "dag_run": SimpleNamespace(run_id="scheduled__dry_resolution", run_type="scheduled", conf=run_conf),
        "logical_date": datetime(2026, 12, 5, 9, 0, tzinfo=ZoneInfo("Asia/Ho_Chi_Minh")),
        "params": {"dry_run": True, "dq_mode": "warn"},
        "task_instance": SimpleNamespace(task_id="test_task", try_number=2),
        "exception": RuntimeError("synthetic callback test"),
    }
    monkeypatch.setattr(dag_runtime, "get_current_context", lambda: context)

    spec = captured["tasks"]["resolve_soak_run"].fn()
    assert spec["dry_run"] is expected_dry_run
    dag_runtime.local_soak_failure_log(context)
    dag_runtime.local_soak_deadline_log(context=context)
    assert logged_dry_run == [expected_dry_run, expected_dry_run]


def test_manual_recovery_conf_creates_new_late_recovery_metadata(monkeypatch: pytest.MonkeyPatch) -> None:
    captured = _install_airflow_sdk_stub(monkeypatch)
    sys.modules.pop("dags.dataforge_daily_platform", None)
    importlib.import_module("dags.dataforge_daily_platform")
    monkeypatch.setenv("DATAFORGE_SOAK_EXECUTION_MODE", "authorized_vm")
    monkeypatch.setenv("DATAFORGE_SOAK_LIVE_SCHEDULE", "disabled")
    monkeypatch.setattr(dag_runtime, "require_authorized_live_boundaries", lambda: object())
    recovery_day = datetime(2026, 12, 19, 9, 0, tzinfo=ZoneInfo("Asia/Ho_Chi_Minh"))
    context = {
        "dag_run": SimpleNamespace(
            run_id="manual_recovery_2026-12-18_20261220T030000Z",
            run_type="manual",
            conf={"dry_run": False, "is_recovery": True, "dq_mode": "warn"},
        ),
        "logical_date": recovery_day,
        "params": {"dry_run": True, "is_recovery": False, "dq_mode": "warn"},
    }
    monkeypatch.setattr(dag_runtime, "get_current_context", lambda: context)

    spec = captured["tasks"]["resolve_soak_run"].fn()

    assert spec["business_date"] == "2026-12-18"
    assert spec["run_classification"] == "RECOVERY"
    assert spec["slo_qualifying"] is False
    assert spec["is_late_recovery"] is True


def test_manual_c2_smoke_conf_allows_null_logical_date_without_moving_t0(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    captured = _install_airflow_sdk_stub(monkeypatch)
    sys.modules.pop("dags.dataforge_daily_platform", None)
    importlib.import_module("dags.dataforge_daily_platform")
    monkeypatch.setenv("DATAFORGE_SOAK_EXECUTION_MODE", "authorized_vm")
    monkeypatch.setenv("DATAFORGE_SOAK_LIVE_SCHEDULE", "disabled")
    monkeypatch.setenv("DATAFORGE_SOAK_START_DATE", "2026-12-05")
    monkeypatch.setattr(dag_runtime, "require_authorized_live_boundaries", lambda: object())
    context = {
        "dag_run": SimpleNamespace(
            run_id="manual_smoke_live_no_logical_date",
            run_type="manual",
            conf={
                "dry_run": False,
                "allow_off_slo_diagnostic": True,
                "allow_weather_cloud_smoke": True,
            },
        ),
        "logical_date": None,
        "params": {"dry_run": True, "dq_mode": "warn"},
    }
    monkeypatch.setattr(dag_runtime, "get_current_context", lambda: context)

    spec = captured["tasks"]["resolve_soak_run"].fn()

    assert spec["dry_run"] is False
    assert spec["run_classification"] == "OFF_SLO_DIAGNOSTIC"
    assert spec["slo_qualifying"] is False
    assert spec["allow_weather_cloud_smoke"] is True
    assert date.fromisoformat(spec["logical_date"])
    assert os.environ["DATAFORGE_SOAK_START_DATE"] == "2026-12-05"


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
        def __init__(self, name: str, document: bytes | None) -> None:
            self.name = name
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

        def blob(self, name: str) -> _Blob:
            return _Blob(name, self.document)

        def list_blobs(self, *, prefix: str) -> list[_Blob]:
            if self.document is None:
                return []
            return [_Blob(f"{prefix}business_date=2026-12-04/run_id={'a' * 24}/manifest.json", self.document)]

    dispatch_day = date(2026, 12, 5)
    assert dispatch_manifest_object_name(dispatch_day, date(2026, 12, 4), "a" * 24) == (
        f"manifests/weather/dispatch/dispatch_date={dispatch_day.isoformat()}"
        f"/business_date=2026-12-04/run_id={'a' * 24}/manifest.json"
    )
    r_value = "2027-01-01T00:00:00Z"
    document = json.dumps(
        {
            "dispatch_date": dispatch_day.isoformat(),
            "observation_date": "2026-11-28",
            "business_date": "2026-12-04",
            "run_id": "a" * 24,
            "dispatch_created_at": "2026-12-05T02:00:00Z",
            "provinces": ["HCM", "HN", "DN"],
            "r_timestamp": r_value,
        }
    ).encode()
    observation, business, provinces, expiration, run_id, dispatched = _read_dispatch_manifest(
        _Bucket(document), dispatch_date=dispatch_day, today=dispatch_day
    )
    assert observation == date(2026, 11, 28)
    assert business == date(2026, 12, 4)
    assert provinces == ["HCM", "HN", "DN"]
    assert expiration == datetime(2027, 1, 1, tzinfo=timezone.utc)
    assert run_id == "a" * 24
    assert dispatched == datetime(2026, 12, 5, 2, 0, tzinfo=timezone.utc)

    class _BucketMany:
        def __init__(self, documents: list[tuple[str, dict[str, Any]]]) -> None:
            self.documents = documents

        def list_blobs(self, *, prefix: str) -> list[_Blob]:
            return [
                _Blob(name, json.dumps(doc).encode())
                for name, doc in self.documents
                if name.startswith(prefix)
            ]

    recovery_dispatch_day = date(2026, 12, 20)
    newer_name = dispatch_manifest_object_name(recovery_dispatch_day, date(2026, 12, 19), "b" * 24)
    recovery_name = dispatch_manifest_object_name(recovery_dispatch_day, date(2026, 12, 18), "c" * 24)
    newer_doc = {
        **json.loads(document),
        "dispatch_date": recovery_dispatch_day.isoformat(),
        "business_date": "2026-12-19",
        "run_id": "b" * 24,
        "dispatch_created_at": "2026-12-20T02:00:00Z",
        "observation_date": "2026-12-13",
    }
    recovery_doc = {
        **json.loads(document),
        "dispatch_date": recovery_dispatch_day.isoformat(),
        "business_date": "2026-12-18",
        "run_id": "c" * 24,
        "dispatch_created_at": "2026-12-20T03:00:00Z",
        "observation_date": "2026-12-13",
    }
    # GCS lists lexicographically by object name; the selected recovery is older
    # business_date but was dispatched later, so its tuple must stay intact.
    recovery = _read_dispatch_manifest(
        _BucketMany([(recovery_name, recovery_doc), (newer_name, newer_doc)]),
        dispatch_date=recovery_dispatch_day,
        today=recovery_dispatch_day,
    )
    assert recovery[1] == date(2026, 12, 18)
    assert recovery[4] == "c" * 24
    assert recovery[5] == datetime(2026, 12, 20, 3, 0, tzinfo=timezone.utc)

    with pytest.raises(M5WeatherJobError, match="manifest is required"):
        _read_dispatch_manifest(_Bucket(None), dispatch_date=dispatch_day, today=dispatch_day)

    with pytest.raises(M5WeatherJobError, match="required"):
        parse_r_expiration(None)
    with pytest.raises(SoakBoundaryError, match="required"):
        resolve_r_expiration(None)


def test_weather_dispatch_is_started_without_cloud_run_overrides() -> None:
    root = __import__("pathlib").Path(__file__).resolve().parents[1]
    source = (root / "src" / "dataforge" / "soak" / "live.py").read_text(encoding="utf-8")
    assert "json={}, timeout=30" in source
    assert "runWithOverrides" not in source


def test_cloud_run_operation_name_and_task_retry_reuse_the_same_execution(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    http = _FakeCloudRunHttp()
    storage = _FakeStorageClient()
    monkeypatch.setenv("DATAFORGE_WEATHER_CLOUD_ENABLED", "true")
    boundaries = LiveSoakBoundaries(
        project_id="demo-project",
        run_token="m5token1",
        bucket_name="demo-project-dataforge-m5-m5token1",
        r_timestamp="2027-01-01T00:00:00Z",
        storage_client=storage,
        bigquery_client=_FakeBigQueryClient(),
        cloud_run_http=http,
        access_token_fn=lambda: "fake-token",
    )
    spec = {
        "run_id": "a" * 24,
        "logical_date": "2026-12-05",
        "business_date": "2026-12-04",
        "dry_run": False,
        "try_number": 1,
    }

    first = boundaries.invoke_weather_cloud_run(spec)
    launch_markers = [
        name
        for name in storage.bucket("demo-project-dataforge-m5-m5token1").objects
        if name.endswith("/launch.json")
    ]
    assert len(launch_markers) == 1
    second = boundaries.invoke_weather_cloud_run({**spec, "try_number": 2})

    expected_execution = (
        "projects/demo-project/locations/us-central1/jobs/m5-weather-m5token1/executions/run-a"
    )
    assert first["execution_name"] == expected_execution
    assert second["execution_name"] == expected_execution
    assert len(http.posts) == 1
    assert http.list_gets == 0
    assert len(http.execution_gets) == 2
    assert any(name.endswith("/submission.json") for name in storage.bucket("demo-project-dataforge-m5-m5token1").objects)
    dispatch_objects = [
        name for name in storage.bucket("demo-project-dataforge-m5-m5token1").objects
        if name.startswith("manifests/weather/dispatch/")
    ]
    assert len(dispatch_objects) == 1
    assert "business_date=2026-12-04/run_id=" + "a" * 24 in dispatch_objects[0]


def test_cloud_run_retry_never_submits_twice_when_execution_is_ambiguous(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    http = _FakeCloudRunHttp()
    http.metadata_name = ""
    storage = _FakeStorageClient()
    monkeypatch.setenv("DATAFORGE_WEATHER_CLOUD_ENABLED", "true")
    boundaries = LiveSoakBoundaries(
        project_id="demo-project",
        run_token="m5token1",
        bucket_name="demo-project-dataforge-m5-m5token1",
        r_timestamp="2027-01-01T00:00:00Z",
        storage_client=storage,
        bigquery_client=_FakeBigQueryClient(),
        cloud_run_http=http,
        access_token_fn=lambda: "fake-token",
    )
    spec = {
        "run_id": "b" * 24,
        "logical_date": "2026-12-05",
        "business_date": "2026-12-04",
        "dry_run": False,
        "try_number": 1,
    }
    with pytest.raises(SoakBoundaryError, match="manual recovery"):
        boundaries.invoke_weather_cloud_run(spec)
    bucket = storage.bucket("demo-project-dataforge-m5-m5token1")

    with pytest.raises(SoakBoundaryError, match="manual recovery"):
        boundaries.invoke_weather_cloud_run({**spec, "try_number": 2})
    assert len(http.posts) == 1
    assert any(name.endswith("/manual_recovery.json") for name in bucket.objects)


def test_cloud_run_retry_resubmits_after_definitive_4xx_rejection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    http = _FakeCloudRunHttp()
    http.post_statuses = [403, 200]
    storage = _FakeStorageClient()
    monkeypatch.setenv("DATAFORGE_WEATHER_CLOUD_ENABLED", "true")
    boundaries = LiveSoakBoundaries(
        project_id="demo-project",
        run_token="m5token1",
        bucket_name="demo-project-dataforge-m5-m5token1",
        r_timestamp="2027-01-01T00:00:00Z",
        storage_client=storage,
        bigquery_client=_FakeBigQueryClient(),
        cloud_run_http=http,
        access_token_fn=lambda: "fake-token",
    )
    spec = {
        "run_id": "d" * 24,
        "logical_date": "2026-12-05",
        "business_date": "2026-12-04",
        "dry_run": False,
        "try_number": 1,
    }

    with pytest.raises(SoakBoundaryError, match="definitely rejected"):
        boundaries.invoke_weather_cloud_run(spec)
    bucket = storage.bucket("demo-project-dataforge-m5-m5token1")
    assert any("/submissions/attempt=1/rejected.json" in name for name in bucket.objects)

    result = boundaries.invoke_weather_cloud_run({**spec, "try_number": 2})
    assert result["execution_name"].endswith("/executions/run-a")
    assert len(http.posts) == 2
    assert any(name.endswith("/submission.json") for name in bucket.objects)
    assert any(name.endswith("/submissions/attempt=2/request.json") for name in bucket.objects)
    assert not any(name.endswith("/manual_recovery.json") for name in bucket.objects)


def test_weather_execution_gate_requires_stage_d_or_explicit_manual_smoke(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    http = _FakeCloudRunHttp()
    storage = _FakeStorageClient()
    monkeypatch.setenv("DATAFORGE_WEATHER_CLOUD_ENABLED", "false")
    boundaries = LiveSoakBoundaries(
        project_id="demo-project",
        run_token="m5token1",
        bucket_name="demo-project-dataforge-m5-m5token1",
        r_timestamp="2027-01-01T00:00:00Z",
        storage_client=storage,
        bigquery_client=_FakeBigQueryClient(),
        cloud_run_http=http,
        access_token_fn=lambda: "fake-token",
    )
    spec = {
        "run_id": "e" * 24,
        "logical_date": "2026-12-05",
        "business_date": "2026-12-04",
        "dry_run": False,
        "try_number": 1,
    }
    with pytest.raises(SoakBoundaryError, match="weather-cloud gate"):
        boundaries.invoke_weather_cloud_run(spec)
    with pytest.raises(SoakBoundaryError, match="weather-cloud gate"):
        boundaries.invoke_weather_cloud_run(
            {**spec, "run_type": "scheduled", "allow_weather_cloud_smoke": True}
        )
    assert http.posts == []

    result = boundaries.invoke_weather_cloud_run(
        {**spec, "run_type": "manual", "allow_weather_cloud_smoke": True}
    )
    assert result["stage"] == "weather_cloud_run"
    assert len(http.posts) == 1


@pytest.mark.parametrize("target_business_date", ("2026-12-04", "2026-12-17"))
def test_manual_recovery_business_date_trigger_without_logical_date(
    monkeypatch: pytest.MonkeyPatch,
    target_business_date: str,
) -> None:
    captured = _install_airflow_sdk_stub(monkeypatch)
    sys.modules.pop("dags.dataforge_daily_platform", None)
    importlib.import_module("dags.dataforge_daily_platform")
    monkeypatch.setenv("DATAFORGE_SOAK_EXECUTION_MODE", "authorized_vm")
    monkeypatch.setenv("DATAFORGE_SOAK_LIVE_SCHEDULE", "disabled")
    monkeypatch.setenv("DATAFORGE_SOAK_START_DATE", "2026-12-05")
    monkeypatch.delenv("DATAFORGE_SOAK_E_TIMESTAMP", raising=False)
    monkeypatch.setattr(dag_runtime, "require_authorized_live_boundaries", lambda: object())

    class _FixedDatetime(datetime):
        @classmethod
        def now(cls, tz: Any = None) -> "_FixedDatetime":
            base = cls(2026, 12, 20, 10, 30, tzinfo=ZoneInfo("Asia/Ho_Chi_Minh"))
            return base.astimezone(tz) if tz is not None else base.replace(tzinfo=None)

    monkeypatch.setattr(dag_runtime, "datetime", _FixedDatetime)
    monkeypatch.setattr("dataforge.soak.platform.datetime", _FixedDatetime)

    context = {
        "dag_run": SimpleNamespace(
            run_id=f"manual_recovery_{target_business_date}_20261220T033000Z",
            run_type="manual",
            conf={
                "dry_run": False,
                "is_recovery": True,
                "recovery_business_date": target_business_date,
                "allow_off_slo_diagnostic": True,
                "dq_mode": "warn",
            },
        ),
        "logical_date": None,
        "params": {
            "dry_run": True,
            "is_recovery": False,
            "recovery_business_date": None,
            "dq_mode": "warn",
        },
    }
    monkeypatch.setattr(dag_runtime, "get_current_context", lambda: context)

    spec = captured["tasks"]["resolve_soak_run"].fn()

    assert spec["dry_run"] is False
    assert spec["business_date"] == target_business_date
    assert spec["logical_date"] == "2026-12-20"
    assert spec["run_classification"] == "RECOVERY"
    assert spec["slo_qualifying"] is False
    assert spec["is_late_recovery"] is True
    assert spec["slo_deadline_ict"] is None
    assert spec["slo_deadline_utc"] is None


@pytest.mark.parametrize(
    ("run_type", "conf", "error_pattern"),
    (
        (
            "manual",
            {"is_recovery": True, "recovery_business_date": "2026/12/10"},
            "YYYY-MM-DD",
        ),
        (
            "manual",
            {"is_recovery": True, "recovery_business_date": "2026-02-30"},
            "valid calendar date",
        ),
        (
            "manual",
            {"is_recovery": True, "recovery_business_date": 20261210},
            "YYYY-MM-DD string",
        ),
        (
            "manual",
            {"is_recovery": True, "recovery_business_date": "2026-12-03"},
            "outside soak business-date window",
        ),
        (
            "manual",
            {"is_recovery": True, "recovery_business_date": "2026-12-18"},
            "outside soak business-date window",
        ),
        (
            "manual",
            {"is_recovery": True, "recovery_business_date": "2026-12-12"},
            "past date",
        ),
        (
            "manual",
            {"is_recovery": True, "recovery_business_date": "2026-12-15"},
            "past date",
        ),
        (
            "manual",
            {"is_recovery": False, "recovery_business_date": "2026-12-08"},
            "is_recovery=true",
        ),
        (
            "scheduled",
            {"is_recovery": True, "recovery_business_date": "2026-12-08"},
            "manual DagRuns",
        ),
    ),
)
def test_recovery_business_date_rejects_bad_future_and_out_of_window_inputs(
    monkeypatch: pytest.MonkeyPatch,
    run_type: str,
    conf: dict[str, Any],
    error_pattern: str,
) -> None:
    captured = _install_airflow_sdk_stub(monkeypatch)
    sys.modules.pop("dags.dataforge_daily_platform", None)
    importlib.import_module("dags.dataforge_daily_platform")
    monkeypatch.setenv("DATAFORGE_SOAK_START_DATE", "2026-12-05")
    monkeypatch.delenv("DATAFORGE_SOAK_E_TIMESTAMP", raising=False)

    class _FixedDatetime(datetime):
        @classmethod
        def now(cls, tz: Any = None) -> "_FixedDatetime":
            base = cls(2026, 12, 12, 10, 0, tzinfo=ZoneInfo("Asia/Ho_Chi_Minh"))
            return base.astimezone(tz) if tz is not None else base.replace(tzinfo=None)

    monkeypatch.setattr(dag_runtime, "datetime", _FixedDatetime)
    monkeypatch.setattr("dataforge.soak.platform.datetime", _FixedDatetime)

    context = {
        "dag_run": SimpleNamespace(
            run_id="manual_recovery_validation_probe",
            run_type=run_type,
            conf=conf,
        ),
        "logical_date": (
            datetime(2026, 12, 12, 9, 0, tzinfo=ZoneInfo("Asia/Ho_Chi_Minh"))
            if run_type == "scheduled"
            else None
        ),
        "params": {"dry_run": True, "is_recovery": False, "recovery_business_date": None},
    }
    monkeypatch.setattr(dag_runtime, "get_current_context", lambda: context)

    with pytest.raises(ValueError, match=error_pattern):
        captured["tasks"]["resolve_soak_run"].fn()


def test_deadline_alert_runtime_guard_and_selftest_only_disable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Runtime always keeps DeadlineAlert; only empty-mode selftest env can disable it."""
    from pathlib import Path

    monkeypatch.setenv("DATAFORGE_SOAK_START_DATE", "2026-12-05")

    # Default runtime & authorized_vm runtime always register the 60m DeadlineAlert.
    for exec_mode, disable_val in (("", ""), ("", "0"), ("authorized_vm", "")):
        monkeypatch.setenv("DATAFORGE_SOAK_EXECUTION_MODE", exec_mode)
        if disable_val:
            monkeypatch.setenv("DATAFORGE_SOAK_SELFTEST_DISABLE_DEADLINE", disable_val)
        else:
            monkeypatch.delenv("DATAFORGE_SOAK_SELFTEST_DISABLE_DEADLINE", raising=False)
        captured = _install_airflow_sdk_stub(monkeypatch)
        sys.modules.pop("dags.dataforge_daily_platform", None)
        importlib.import_module("dags.dataforge_daily_platform")
        deadline_cfg = captured["dag_kwargs"]["deadline"]
        assert deadline_cfg[0] == "DeadlineAlert"
        assert deadline_cfg[1]["reference"] == "DAGRUN_LOGICAL_DATE"
        assert deadline_cfg[1]["interval"] == timedelta(minutes=60)
        assert deadline_cfg[1]["callback"][0] == "SyncCallback"

    # Selftest-only opt-out disables DeadlineAlert when execution mode is empty.
    monkeypatch.setenv("DATAFORGE_SOAK_EXECUTION_MODE", "")
    monkeypatch.setenv("DATAFORGE_SOAK_SELFTEST_DISABLE_DEADLINE", "1")
    captured_selftest = _install_airflow_sdk_stub(monkeypatch)
    sys.modules.pop("dags.dataforge_daily_platform", None)
    importlib.import_module("dags.dataforge_daily_platform")
    assert captured_selftest["dag_kwargs"]["deadline"] is None

    # Contradictory authorized_vm + selftest disable fails closed.
    monkeypatch.setenv("DATAFORGE_SOAK_EXECUTION_MODE", "authorized_vm")
    monkeypatch.setenv("DATAFORGE_SOAK_SELFTEST_DISABLE_DEADLINE", "1")
    _install_airflow_sdk_stub(monkeypatch)
    sys.modules.pop("dags.dataforge_daily_platform", None)
    with pytest.raises(ValueError, match="forbidden"):
        importlib.import_module("dags.dataforge_daily_platform")

    # Runtime deploy artifacts must never set DATAFORGE_SOAK_SELFTEST_DISABLE_DEADLINE;
    # only build_images.sh run_build_self_test sets it on the selftest dags-test service.
    deploy_dir = Path(__file__).resolve().parents[1] / "deploy" / "airflow_vm" / "m5_soak"
    for runtime_file in (
        "compose.soak.yaml",
        "bootstrap_soak.py",
        "startup_soak.sh",
        "dataforge-airflow-soak.service",
    ):
        text = (deploy_dir / runtime_file).read_text(encoding="utf-8")
        assert "DATAFORGE_SOAK_SELFTEST_DISABLE_DEADLINE" not in text

    build_text = (deploy_dir / "build_images.sh").read_text(encoding="utf-8")
    assert 'DATAFORGE_SOAK_SELFTEST_DISABLE_DEADLINE: "1"' in build_text


def test_airflow_sdk_deadline_serialization_regression_if_installed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When Airflow SDK is installed, verify serializer produces dicts unless selftest disables it."""
    pytest.importorskip("airflow.sdk")
    serialized_objects = pytest.importorskip("airflow.serialization.serialized_objects")

    monkeypatch.setenv("DATAFORGE_SOAK_START_DATE", "2026-12-05")
    monkeypatch.delenv("DATAFORGE_SOAK_EXECUTION_MODE", raising=False)
    monkeypatch.delenv("DATAFORGE_SOAK_SELFTEST_DISABLE_DEADLINE", raising=False)
    sys.modules.pop("dags.dataforge_daily_platform", None)
    dag_mod = importlib.import_module("dags.dataforge_daily_platform")
    dag_obj = dag_mod.dataforge_daily_platform()
    sched_dag = serialized_objects.DagSerialization.deserialize_dag(
        serialized_objects.DagSerialization.serialize_dag(dag_obj)
    )
    assert sched_dag.deadline and isinstance(sched_dag.deadline[0], dict)

    monkeypatch.setenv("DATAFORGE_SOAK_SELFTEST_DISABLE_DEADLINE", "1")
    sys.modules.pop("dags.dataforge_daily_platform", None)
    dag_mod_selftest = importlib.import_module("dags.dataforge_daily_platform")
    selftest_dag = dag_mod_selftest.dataforge_daily_platform()
    sched_selftest = serialized_objects.DagSerialization.deserialize_dag(
        serialized_objects.DagSerialization.serialize_dag(selftest_dag)
    )
    assert not sched_selftest.deadline


def test_dry_run_dag_full_task_chain_offline_without_live_boundaries(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Execute every DAG task callable end-to-end in dry_run mode with live boundaries blocked."""
    monkeypatch.setenv("DATAFORGE_SOAK_START_DATE", "2026-12-05")
    monkeypatch.setenv("DATAFORGE_SOAK_EXECUTION_MODE", "")
    monkeypatch.setenv("DATAFORGE_SOAK_SELFTEST_DISABLE_DEADLINE", "1")
    captured = _install_airflow_sdk_stub(monkeypatch)
    sys.modules.pop("dags.dataforge_daily_platform", None)
    dag_mod = importlib.import_module("dags.dataforge_daily_platform")

    def _forbid_live() -> Any:
        raise AssertionError("dry_run DAG execution must never call require_authorized_live_boundaries")

    monkeypatch.setattr(dag_runtime, "require_authorized_live_boundaries", _forbid_live)

    logical_utc = datetime(2026, 12, 5, 2, 0, tzinfo=timezone.utc)
    run_id = "manual__2026-12-05T02:00:00+00:00"
    upstream_ids = [
        "resolve_soak_run",
        "commerce_generator_daily",
        "commerce_pg16_load",
        "commerce_incremental_extract_bronze",
        "weather_cloud_run",
        "dbt_candidate_build",
        "dq_gates_enforce",
        "wap_publish",
    ]
    fake_ti = SimpleNamespace(
        dag_id=dag_mod.DAG_ID,
        try_number=1,
        get_task_states=lambda **_kw: {run_id: {tid: "success" for tid in upstream_ids}},
        xcom_pull=lambda **_kw: None,
    )
    fake_context = {
        "dag_run": SimpleNamespace(
            dag_id=dag_mod.DAG_ID,
            run_id=run_id,
            run_type="manual",
            conf={"dry_run": True, "dq_mode": "warn"},
            state="running",
        ),
        "task_instance": fake_ti,
        "logical_date": logical_utc,
        "params": {"dry_run": True, "dq_mode": "warn"},
        "run_id": run_id,
    }
    monkeypatch.setattr(dag_runtime, "get_current_context", lambda: fake_context)

    spec = captured["tasks"]["resolve_soak_run"].fn()
    c1 = captured["tasks"]["commerce_generator_daily"].fn(spec)
    c2 = captured["tasks"]["commerce_pg16_load"].fn(c1)
    c3 = captured["tasks"]["commerce_incremental_extract_bronze"].fn(c2)
    w1 = captured["tasks"]["weather_cloud_run"].fn(spec)
    built = captured["tasks"]["dbt_candidate_build"].fn(spec, [c3, w1])
    gated = captured["tasks"]["dq_gates_enforce"].fn(built)
    published = captured["tasks"]["wap_publish"].fn(gated)
    metadata = captured["tasks"]["write_run_metadata"].fn(spec, published)
    notified = captured["tasks"]["notify_soak_status"].fn(metadata)

    assert metadata["status"] == "DRY_RUN_SKELETON"
    assert metadata["dry_run"] is True
    assert notified["status"] == "DRY_RUN_SKELETON"
    assert notified["cloud_writes"] == 0


class _StandaloneSdkDagRunType(str, Enum):
    """Exact replica of Airflow 3.4.0 SDK DagRunType(str, Enum) with no __str__ override."""

    SCHEDULED = "scheduled"
    MANUAL = "manual"


class _StandaloneSdkDagRunState(str, Enum):
    """Exact replica of Airflow 3.4.0 SDK DagRunState(str, Enum) with no __str__ override."""

    RUNNING = "running"
    SUCCESS = "success"
    FAILED = "failed"
    TIMED_OUT = "timed_out"


class _StandaloneSdkTaskState(str, Enum):
    """Replica of TaskInstanceState(str, Enum) with no __str__ override."""

    SUCCESS = "success"
    FAILED = "failed"
    UPSTREAM_FAILED = "upstream_failed"


def _exercise_sdk_enum_contracts(
    monkeypatch: pytest.MonkeyPatch,
    *,
    manual_enum: Any,
    scheduled_enum: Any,
    dag_timed_out_state: Any,
    dag_failed_state: Any,
    ti_success_state: Any,
    ti_failed_state: Any,
) -> None:
    # Sanity proof: on Python 3.11 without a custom __str__, str(Enum) yields 'ClassName.MEMBER'.
    assert "MANUAL" in str(manual_enum) and str(manual_enum) != "manual"

    captured = _install_airflow_sdk_stub(monkeypatch)
    sys.modules.pop("dags.dataforge_daily_platform", None)
    importlib.import_module("dags.dataforge_daily_platform")
    monkeypatch.setenv("DATAFORGE_SOAK_EXECUTION_MODE", "authorized_vm")
    monkeypatch.setenv("DATAFORGE_GCP_PROJECT_ID", "demo-project")
    monkeypatch.setenv("DATAFORGE_SOAK_TOKEN", "m5token1")
    monkeypatch.setenv("DATAFORGE_SOAK_START_DATE", "2026-12-05")
    monkeypatch.setenv("DATAFORGE_SOAK_R_TIMESTAMP", "2026-12-27T00:00:00Z")
    monkeypatch.setenv("DATAFORGE_WEATHER_CLOUD_ENABLED", "false")
    monkeypatch.delenv("DATAFORGE_SOAK_E_TIMESTAMP", raising=False)

    class _FixedDatetime(datetime):
        @classmethod
        def now(cls, tz: Any = None) -> "_FixedDatetime":
            base = cls(2026, 12, 7, 10, 0, tzinfo=ZoneInfo("Asia/Ho_Chi_Minh"))
            return base.astimezone(tz) if tz is not None else base.replace(tzinfo=None)

    monkeypatch.setattr(dag_runtime, "datetime", _FixedDatetime)
    monkeypatch.setattr("dataforge.soak.platform.datetime", _FixedDatetime)

    # 1. Manual smoke DagRunType -> allow_weather_cloud_smoke matches + weather gate permits manual override.
    manual_ctx = {
        "dag_run": SimpleNamespace(
            run_id="manual_smoke_live_enum",
            run_type=manual_enum,
            conf={
                "dry_run": False,
                "dq_mode": "warn",
                "allow_off_slo_diagnostic": True,
                "allow_weather_cloud_smoke": True,
            },
        ),
        "logical_date": None,
        "params": {"dry_run": False, "dq_mode": "warn"},
    }
    monkeypatch.setattr(dag_runtime, "get_current_context", lambda: manual_ctx)
    manual_spec = captured["tasks"]["resolve_soak_run"].fn()
    assert manual_spec["run_type"] == "manual"
    assert manual_spec["allow_weather_cloud_smoke"] is True
    assert manual_spec["run_classification"] == "OFF_SLO_DIAGNOSTIC"

    # Also verify LiveSoakBoundaries.invoke_weather_cloud_run accepts normalized enum run_type
    # (fails only later if no real storage/HTTP is wired, NOT at the weather-cloud gate).
    live_bounds = LiveSoakBoundaries(
        project_id="demo-project",
        run_token="m5token1",
        r_timestamp="2026-12-27T00:00:00Z",
    )
    with pytest.raises(Exception) as gate_exc:
        live_bounds.invoke_weather_cloud_run({**manual_spec, "run_type": manual_enum})
    assert "disabled by the VM weather-cloud gate" not in str(gate_exc.value)

    # 2. Scheduled DagRunType at 09:00 ICT -> classified SCHEDULED + slo_qualifying=True.
    sched_logical = datetime(2026, 12, 7, 9, 0, tzinfo=ZoneInfo("Asia/Ho_Chi_Minh"))
    sched_ctx = {
        "dag_run": SimpleNamespace(
            run_id="scheduled__2026-12-07T02:00:00",
            run_type=scheduled_enum,
            conf={"dry_run": False, "dq_mode": "warn"},
        ),
        "logical_date": sched_logical,
        "params": {"dry_run": False, "dq_mode": "warn"},
    }
    monkeypatch.setattr(dag_runtime, "get_current_context", lambda: sched_ctx)
    sched_spec = captured["tasks"]["resolve_soak_run"].fn()
    assert sched_spec["run_type"] == "scheduled"
    assert sched_spec["run_classification"] == "SCHEDULED"
    assert sched_spec["slo_qualifying"] is True
    assert sched_spec["is_late_recovery"] is False

    # 3. Manual recovery with recovery_business_date -> accepted (not rejected on enum run_type).
    rec_ctx = {
        "dag_run": SimpleNamespace(
            run_id="manual_recovery_2026-12-05",
            run_type=manual_enum,
            conf={
                "dry_run": False,
                "is_recovery": True,
                "recovery_business_date": "2026-12-05",
                "dq_mode": "warn",
            },
        ),
        "logical_date": sched_logical,
        "params": {"dry_run": False, "dq_mode": "warn"},
    }
    monkeypatch.setattr(dag_runtime, "get_current_context", lambda: rec_ctx)
    rec_spec = captured["tasks"]["resolve_soak_run"].fn()
    assert rec_spec["run_type"] == "manual"
    assert rec_spec["business_date"] == "2026-12-05"
    assert rec_spec["run_classification"] == "RECOVERY"
    assert rec_spec["is_late_recovery"] is True

    # 4. build_fallback_run_spec handles enum DagRunType.SCHEDULED cleanly.
    fallback = build_fallback_run_spec(sched_ctx)
    assert fallback["run_classification"] == "SCHEDULED"
    assert fallback["slo_deadline_ict"] == "2026-12-07T10:00:00+07:00"

    # 5. derive_upstream_terminal_outcome handles enum DagRunState & TaskInstanceState.
    xcom_pulls: list[str] = []

    def _xcom_pull(**kw: Any) -> None:
        xcom_pulls.append(str(kw.get("task_ids")))
        return None

    ti_timeout = SimpleNamespace(
        dag_id="dataforge_daily_platform",
        get_task_states=lambda **_kw: {"r1": {"resolve_soak_run": ti_success_state}},
        xcom_pull=_xcom_pull,
    )
    timeout_status, _, _ = derive_upstream_terminal_outcome(
        {
            "run_id": "r1",
            "dag_run": SimpleNamespace(dag_id="dataforge_daily_platform", run_id="r1", state=dag_timed_out_state),
            "task_instance": ti_timeout,
        }
    )
    assert timeout_status == "TIMEOUT"
    assert "resolve_soak_run" not in xcom_pulls

    ti_failed = SimpleNamespace(
        dag_id="dataforge_daily_platform",
        get_task_states=lambda **_kw: {"r2": {"wap_publish": ti_failed_state}},
        xcom_pull=lambda **_kw: None,
    )
    fail_status, _, verdicts = derive_upstream_terminal_outcome(
        {
            "run_id": "r2",
            "dag_run": SimpleNamespace(dag_id="dataforge_daily_platform", run_id="r2", state=dag_failed_state),
            "task_instance": ti_failed,
        }
    )
    assert fail_status == "FAILED"
    assert verdicts == {"wap_publish": "FAILED"}


def test_sdk_str_enum_run_type_and_state_normalization_paths(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Local (str, Enum) stand-in with no __str__ must normalize cleanly across DAG & adapters."""
    _exercise_sdk_enum_contracts(
        monkeypatch,
        manual_enum=_StandaloneSdkDagRunType.MANUAL,
        scheduled_enum=_StandaloneSdkDagRunType.SCHEDULED,
        dag_timed_out_state=_StandaloneSdkDagRunState.TIMED_OUT,
        dag_failed_state=_StandaloneSdkDagRunState.FAILED,
        ti_success_state=_StandaloneSdkTaskState.SUCCESS,
        ti_failed_state=_StandaloneSdkTaskState.FAILED,
    )


def test_real_airflow_sdk_dag_run_type_and_state_enums_if_installed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Run the same enum normalization checks using real Airflow 3.4.0 Task SDK enums when installed."""
    pytest.importorskip("airflow.sdk")
    generated = pytest.importorskip("airflow.sdk.api.datamodels._generated")
    _exercise_sdk_enum_contracts(
        monkeypatch,
        manual_enum=generated.DagRunType.MANUAL,
        scheduled_enum=generated.DagRunType.SCHEDULED,
        dag_timed_out_state="timed_out",
        dag_failed_state=generated.DagRunState.FAILED,
        ti_success_state=generated.TaskInstanceState.SUCCESS,
        ti_failed_state=generated.TaskInstanceState.FAILED,
    )
