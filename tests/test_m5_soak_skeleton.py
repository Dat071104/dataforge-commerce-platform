"""Offline tests for the M5.2 daily platform DAG skeleton and soak domain helpers."""

from __future__ import annotations

import importlib
import sys
import types
from datetime import date, datetime, timedelta
from typing import Any
from zoneinfo import ZoneInfo

import pytest

from dataforge.soak.platform import (
    DOMAINS,
    ORDERED_STAGES,
    PROTECTED_DATASETS,
    build_run_spec,
    resolve_domain_stage_tasks,
    run_local_dry_run,
    validate_soak_dataset,
)


def _install_airflow_sdk_stub(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    captured: dict[str, Any] = {"tasks": {}, "dag_kwargs": None}

    class _FakeTaskRef:
        def __init__(self, task_id: str, fn: Any, kwargs: dict[str, Any]) -> None:
            self.task_id = task_id
            self.fn = fn
            self.kwargs = kwargs
            self.upstreams: list[str] = []

        def __call__(self, *args: Any, **kwargs: Any) -> _FakeTaskRef:
            for arg in args:
                if isinstance(arg, _FakeTaskRef):
                    self.upstreams.append(arg.task_id)
                elif isinstance(arg, list):
                    for item in arg:
                        if isinstance(item, _FakeTaskRef):
                            self.upstreams.append(item.task_id)
            return self

    def fake_dag(**dag_kwargs: Any) -> Any:
        captured["dag_kwargs"] = dag_kwargs

        def decorator(fn: Any) -> Any:
            fn()
            return fn

        return decorator

    def fake_task(**task_kwargs: Any) -> Any:
        def decorator(fn: Any) -> _FakeTaskRef:
            task_id = task_kwargs["task_id"]
            ref = _FakeTaskRef(task_id, fn, task_kwargs)
            captured["tasks"][task_id] = ref
            return ref

        return decorator

    airflow_mod = types.ModuleType("airflow")
    sdk_mod = types.ModuleType("airflow.sdk")
    timetables_mod = types.ModuleType("airflow.timetables")
    trigger_mod = types.ModuleType("airflow.timetables.trigger")
    pendulum_mod = types.ModuleType("pendulum")

    sdk_mod.DeadlineAlert = lambda **kw: ("DeadlineAlert", kw)  # type: ignore[attr-defined]
    sdk_mod.DeadlineReference = types.SimpleNamespace(DAGRUN_QUEUED_AT="DAGRUN_QUEUED_AT")  # type: ignore[attr-defined]
    sdk_mod.Param = lambda default, **kw: ("Param", default, kw)  # type: ignore[attr-defined]
    sdk_mod.SyncCallback = lambda fn: ("SyncCallback", fn)  # type: ignore[attr-defined]
    sdk_mod.dag = fake_dag  # type: ignore[attr-defined]
    sdk_mod.get_current_context = lambda: {}  # type: ignore[attr-defined]
    sdk_mod.task = fake_task  # type: ignore[attr-defined]

    trigger_mod.CronTriggerTimetable = lambda cron, *, timezone: (  # type: ignore[attr-defined]
        "CronTriggerTimetable",
        cron,
        timezone,
    )
    pendulum_mod.datetime = lambda y, m, d, hh=0, mm=0, *, tz="UTC": datetime(  # type: ignore[attr-defined]
        y, m, d, hh, mm, tzinfo=ZoneInfo(tz)
    )

    def _parse(value: str, *, tz: str = "UTC") -> datetime:
        parsed_date = date.fromisoformat(value[:10])
        return datetime(parsed_date.year, parsed_date.month, parsed_date.day, tzinfo=ZoneInfo(tz))

    pendulum_mod.parse = _parse  # type: ignore[attr-defined]

    airflow_mod.sdk = sdk_mod  # type: ignore[attr-defined]
    airflow_mod.timetables = timetables_mod  # type: ignore[attr-defined]
    timetables_mod.trigger = trigger_mod  # type: ignore[attr-defined]

    monkeypatch.setitem(sys.modules, "airflow", airflow_mod)
    monkeypatch.setitem(sys.modules, "airflow.sdk", sdk_mod)
    monkeypatch.setitem(sys.modules, "airflow.timetables", timetables_mod)
    monkeypatch.setitem(sys.modules, "airflow.timetables.trigger", trigger_mod)
    monkeypatch.setitem(sys.modules, "pendulum", pendulum_mod)
    return captured


def test_soak_domain_tasks_and_dataset_guardrails() -> None:
    assert DOMAINS == ("commerce", "weather")
    mapping = resolve_domain_stage_tasks(DOMAINS)
    assert list(mapping.keys()) == ["commerce", "weather"]
    assert mapping["commerce"] == (
        "commerce_generator_daily",
        "commerce_pg16_load",
        "commerce_incremental_extract_bronze",
    )
    assert mapping["weather"] == ("weather_cloud_run",)

    with pytest.raises(NotImplementedError, match="HR generation is not implemented"):
        resolve_domain_stage_tasks(("commerce", "hr"))

    for protected in sorted(PROTECTED_DATASETS):
        with pytest.raises(ValueError, match="protected"):
            validate_soak_dataset(protected)
    for allowed in ("m_soak_raw", "m_soak_core", "m_soak_marts", "m_soak_dq"):
        assert validate_soak_dataset(allowed) == allowed


def test_local_dry_run_is_offline_and_labeled_skeleton() -> None:
    receipt = run_local_dry_run(date(2026, 12, 5))
    assert receipt["dry_run"] is True
    assert receipt["cloud_writes"] == 0
    assert receipt["domains"] == ["commerce", "weather"]
    assert tuple(receipt["ordered_stages"]) == ORDERED_STAGES
    assert receipt["run_metadata"]["status"] == "DRY_RUN_SKELETON"
    assert receipt["run_metadata"]["gate_verdicts"] == {
        "G0": "DRY_RUN",
        "G1": "DRY_RUN",
        "G2": "DRY_RUN",
    }
    assert receipt["run_metadata"]["billed_bytes"] == 0
    assert receipt["heartbeat_event"]["event_type"] == "SOAK_HEARTBEAT"
    assert receipt["heartbeat_event"]["skeleton"] is True

    with pytest.raises(ValueError, match="business_date"):
        build_run_spec(
            logical_date=date(2026, 12, 5),
            dag_run_id="bad",
            business_date=date(2026, 12, 6),
        )


def test_daily_platform_dag_skeleton_integrity_and_live_guard(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    captured = _install_airflow_sdk_stub(monkeypatch)
    sys.modules.pop("dags.dataforge_daily_platform", None)
    importlib.import_module("dags.dataforge_daily_platform")

    dag_kwargs = captured["dag_kwargs"]
    assert dag_kwargs["dag_id"] == "dataforge_daily_platform"
    assert dag_kwargs["schedule"] == ("CronTriggerTimetable", "0 9 * * *", "Asia/Ho_Chi_Minh")
    assert dag_kwargs["start_date"].tzinfo == ZoneInfo("Asia/Ho_Chi_Minh")
    assert dag_kwargs["catchup"] is False
    assert dag_kwargs["max_active_runs"] == 1
    assert dag_kwargs["is_paused_upon_creation"] is True
    assert dag_kwargs["dagrun_timeout"] == timedelta(hours=2)
    assert dag_kwargs["default_args"]["owner"] == "dataforge-m5-soak"
    assert dag_kwargs["default_args"]["retries"] == 1
    assert dag_kwargs["default_args"]["execution_timeout"] == timedelta(minutes=20)
    assert dag_kwargs["deadline"][0] == "DeadlineAlert"

    tasks = captured["tasks"]
    expected_tasks = {
        "resolve_soak_run",
        "commerce_generator_daily",
        "commerce_pg16_load",
        "commerce_incremental_extract_bronze",
        "weather_cloud_run",
        "dbt_candidate_build",
        "dq_gates_shadow",
        "wap_publish",
        "write_run_metadata",
        "notify_soak_status",
    }
    assert set(tasks) == expected_tasks
    assert tasks["commerce_pg16_load"].upstreams == ["commerce_generator_daily"]
    assert tasks["commerce_incremental_extract_bronze"].upstreams == ["commerce_pg16_load"]
    assert tasks["weather_cloud_run"].upstreams == ["resolve_soak_run"]
    assert set(tasks["dbt_candidate_build"].upstreams) == {
        "resolve_soak_run",
        "commerce_incremental_extract_bronze",
        "weather_cloud_run",
    }
    assert tasks["dq_gates_shadow"].upstreams == ["dbt_candidate_build"]
    assert tasks["wap_publish"].upstreams == ["dq_gates_shadow"]
    assert tasks["write_run_metadata"].upstreams == ["resolve_soak_run", "wap_publish"]
    assert tasks["notify_soak_status"].upstreams == ["write_run_metadata"]

    with pytest.raises(NotImplementedError, match="M5.1 DAG skeleton"):
        tasks["dbt_candidate_build"].fn({"run_id": "r1", "dry_run": False}, [])
    with pytest.raises(NotImplementedError, match="M5.1 DAG skeleton"):
        tasks["wap_publish"].fn({"run_id": "r1", "dry_run": False})
    with pytest.raises(NotImplementedError, match="M5.1 DAG skeleton"):
        tasks["notify_soak_status"].fn({"run_id": "r1", "status": "SUCCESS"})


def test_r8_dag_start_date_tracks_config_with_safe_default(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    captured = _install_airflow_sdk_stub(monkeypatch)
    monkeypatch.setenv("DATAFORGE_SOAK_START_DATE", "2026-12-01")
    sys.modules.pop("dags.dataforge_daily_platform", None)
    dag_mod = importlib.import_module("dags.dataforge_daily_platform")
    assert captured["dag_kwargs"]["start_date"] == datetime(
        2026, 12, 1, 9, 0, tzinfo=ZoneInfo("Asia/Ho_Chi_Minh")
    )
    assert dag_mod._resolve_soak_start_date("") == datetime(
        2026, 12, 5, 9, 0, tzinfo=ZoneInfo("Asia/Ho_Chi_Minh")
    )
