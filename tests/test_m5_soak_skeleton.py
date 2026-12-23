"""Offline tests for the M5.2 daily platform DAG skeleton and soak domain helpers."""

from __future__ import annotations

import importlib
import sys
import types
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import pytest
import yaml

from dataforge.soak import dag_runtime
from dataforge.soak.platform import (
    DOMAINS,
    ORDERED_STAGES,
    PROTECTED_DATASETS,
    build_run_spec,
    classify_soak_run,
    compute_slo_deadline,
    resolve_domain_stage_tasks,
    run_local_dry_run,
    validate_soak_dataset,
)
from deploy.airflow_vm.m5_soak import bootstrap_soak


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
    sdk_mod.DeadlineReference = types.SimpleNamespace(
        DAGRUN_LOGICAL_DATE="DAGRUN_LOGICAL_DATE",
        DAGRUN_QUEUED_AT="DAGRUN_QUEUED_AT",
    )  # type: ignore[attr-defined]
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
    assert dag_kwargs["default_args"]["owner"] == "dataforge-platform"
    assert dag_kwargs["default_args"]["retries"] == 1
    assert dag_kwargs["default_args"]["execution_timeout"] == timedelta(minutes=20)
    assert dag_kwargs["deadline"][0] == "DeadlineAlert"
    deadline_cfg = dag_kwargs["deadline"][1]
    assert deadline_cfg["reference"] == "DAGRUN_LOGICAL_DATE"
    assert deadline_cfg["interval"] == timedelta(minutes=60)

    tasks = captured["tasks"]
    expected_tasks = {
        "resolve_soak_run",
        "commerce_generator_daily",
        "commerce_pg16_load",
        "commerce_incremental_extract_bronze",
        "weather_cloud_run",
        "dbt_candidate_build",
        "dq_gates_enforce",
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
    assert tasks["dq_gates_enforce"].upstreams == ["dbt_candidate_build"]
    assert tasks["wap_publish"].upstreams == ["dq_gates_enforce"]
    assert tasks["write_run_metadata"].upstreams == ["resolve_soak_run", "wap_publish"]
    assert tasks["notify_soak_status"].upstreams == ["write_run_metadata"]

    with pytest.raises(NotImplementedError, match="authorized_vm"):
        tasks["dbt_candidate_build"].fn({"run_id": "r1", "dry_run": False}, [])
    with pytest.raises(NotImplementedError, match="authorized_vm"):
        tasks["wap_publish"].fn({"run_id": "r1", "dry_run": False})
    with pytest.raises(NotImplementedError, match="authorized_vm"):
        tasks["notify_soak_status"].fn({"run_id": "r1", "status": "SUCCESS"})


def test_r8_dag_start_date_tracks_config_with_dynamic_fallback(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    captured = _install_airflow_sdk_stub(monkeypatch)
    monkeypatch.setenv("DATAFORGE_SOAK_START_DATE", "2026-12-01")
    monkeypatch.delenv("DATAFORGE_DAG_START_DATE", raising=False)
    sys.modules.pop("dags.dataforge_daily_platform", None)
    importlib.import_module("dags.dataforge_daily_platform")
    assert captured["dag_kwargs"]["start_date"] == datetime(
        2026, 12, 1, 9, 0, tzinfo=ZoneInfo("Asia/Ho_Chi_Minh")
    )
    assert dag_runtime.resolve_dag_start_date("") == datetime(
        2026, 12, 1, 9, 0, tzinfo=ZoneInfo("Asia/Ho_Chi_Minh")
    )
    monkeypatch.setenv("DATAFORGE_DAG_START_DATE", "2026-12-03")
    assert dag_runtime.resolve_dag_start_date() == datetime(
        2026, 12, 3, 9, 0, tzinfo=ZoneInfo("Asia/Ho_Chi_Minh")
    )
    monkeypatch.delenv("DATAFORGE_DAG_START_DATE")
    monkeypatch.delenv("DATAFORGE_SOAK_START_DATE")
    expected_day = datetime.now(timezone.utc).date() - timedelta(days=1)
    assert dag_runtime.resolve_dag_start_date().date() == expected_day


def test_d2_d3_bootstrap_compose_env_start_date_and_fixed_1000_ict_deadline(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # D2: verify metadata -> bootstrap _compose_environment -> compose.soak.yaml -> DAG start_date
    valid_img = (
        "us-central1-docker.pkg.dev/demo-project/dataforge-m5-m5token1/airflow@sha256:" + ("a" * 64)
    )
    meta = {
        "project/project-id": "demo-project",
        "instance/service-accounts/default/email": "dataforge-m5-airflow-m5token1@demo-project.iam.gserviceaccount.com",
        "instance/attributes/dataforge-soak-token": "m5token1",
        "instance/attributes/dataforge-airflow-image": valid_img,
        "instance/attributes/dataforge-weather-cloud-enabled": "false",
        "instance/attributes/dataforge-soak-start-date": "2026-12-01",
    }
    monkeypatch.setattr(
        bootstrap_soak,
        "_metadata",
        lambda path, *, optional=False: meta.get(path),
    )
    proj, email, token, img, cloud, start_date = bootstrap_soak._validate_soak_vm_identity()
    runtime_env = bootstrap_soak._compose_environment(
        project_id=proj,
        email=email,
        image=img,
        run_token=token,
        cloud_enabled=cloud,
        soak_start_date=start_date,
    )
    assert runtime_env["DATAFORGE_SOAK_START_DATE"] == "2026-12-01"

    compose_path = Path(__file__).resolve().parents[1] / "deploy" / "airflow_vm" / "m5_soak" / "compose.soak.yaml"
    compose_doc = yaml.safe_load(compose_path.read_text(encoding="utf-8"))
    for svc in ("airflow-scheduler", "airflow-dag-processor"):
        raw_expr = compose_doc["services"][svc]["environment"]["DATAFORGE_SOAK_START_DATE"]
        assert raw_expr == "${DATAFORGE_SOAK_START_DATE:-2026-12-05}"
        interpolated = runtime_env.get("DATAFORGE_SOAK_START_DATE", "2026-12-05")
        monkeypatch.setenv("DATAFORGE_SOAK_START_DATE", interpolated)
        captured = _install_airflow_sdk_stub(monkeypatch)
        sys.modules.pop("dags.dataforge_daily_platform", None)
        importlib.import_module("dags.dataforge_daily_platform")
        assert captured["dag_kwargs"]["start_date"] == datetime(
            2026, 12, 1, 9, 0, tzinfo=ZoneInfo("Asia/Ho_Chi_Minh")
        )

    # D3: fixed 10:00 ICT (03:00 UTC) SLO deadline for on-time, late-queued, and manual runs
    ict = ZoneInfo("Asia/Ho_Chi_Minh")
    logical_sched = datetime(2026, 12, 5, 9, 0, tzinfo=ict)
    queued_ontime = datetime(2026, 12, 5, 9, 0, tzinfo=ict)
    queued_late = datetime(2026, 12, 5, 9, 30, tzinfo=ict)
    deadline_cfg = captured["dag_kwargs"]["deadline"][1]
    assert deadline_cfg["reference"] == "DAGRUN_LOGICAL_DATE"
    assert logical_sched + deadline_cfg["interval"] == datetime(2026, 12, 5, 10, 0, tzinfo=ict)

    for queued in (queued_ontime, queued_late):
        dl_ict, dl_utc = dag_runtime.resolve_dag_deadline(logical_sched, queued)
        assert dl_ict == datetime(2026, 12, 5, 10, 0, tzinfo=ict)
        assert dl_utc == datetime(2026, 12, 5, 3, 0, tzinfo=timezone.utc)

    # D3a: manual non-canonical 09:30 or None must fail closed or mark OFF_SLO_DIAGNOSTIC
    with pytest.raises(ValueError, match="canonical 09:00:00"):
        dag_runtime.resolve_dag_deadline(datetime(2026, 12, 5, 9, 30, tzinfo=ict), run_type="manual")
    with pytest.raises(ValueError, match="canonical 09:00:00"):
        dag_runtime.resolve_dag_deadline(None, run_type="manual")
    assert (
        dag_runtime.resolve_dag_deadline(
            datetime(2026, 12, 5, 9, 30, tzinfo=ict),
            run_type="manual",
            allow_off_slo_diagnostic=True,
        )
        is None
    )

    # Late recovery on canonical 09:00 never marks the original day qualifying
    late_recovery = classify_soak_run(
        logical_date=logical_sched,
        run_type="manual",
        is_recovery=True,
        published_at=datetime(2026, 12, 5, 10, 15, tzinfo=ict),
    )
    assert late_recovery.run_classification == "RECOVERY"
    assert late_recovery.is_late_recovery is True
    assert late_recovery.slo_qualifying is False

    # Wire real resolve_soak_run DAG task callable against stubbed Airflow context
    resolve_fn = captured["tasks"]["resolve_soak_run"].fn
    fake_ctx: dict[str, Any] = {}
    monkeypatch.setattr(dag_runtime, "get_current_context", lambda: fake_ctx)

    fake_ctx.update(
        {
            "dag_run": type("Run", (), {"run_id": "scheduled__2026-12-05T02:00:00", "run_type": "scheduled"})(),
            "logical_date": logical_sched,
            "params": {"dry_run": True, "dq_mode": "warn"},
        }
    )
    sched_out = resolve_fn()
    assert sched_out["run_classification"] == "SCHEDULED"
    assert sched_out["slo_qualifying"] is True
    assert sched_out["slo_deadline_ict"] == "2026-12-05T10:00:00+07:00"
    assert sched_out["slo_deadline_utc"] == "2026-12-05T03:00:00Z"

    fake_ctx.update(
        {
            "dag_run": type("Run", (), {"run_id": "manual__2026-12-05T09:30", "run_type": "manual"})(),
            "logical_date": datetime(2026, 12, 5, 9, 30, tzinfo=ict),
            "params": {"dry_run": True},
        }
    )
    with pytest.raises(ValueError, match="canonical 09:00:00"):
        resolve_fn()

    fake_ctx["params"] = {"dry_run": True, "allow_off_slo_diagnostic": True}
    diag_out = resolve_fn()
    assert diag_out["run_classification"] == "OFF_SLO_DIAGNOSTIC"
    assert diag_out["slo_qualifying"] is False
    assert diag_out["slo_deadline_ict"] is None

    dl_ict_manual, dl_utc_manual = compute_slo_deadline(datetime(2026, 12, 5, 9, 30, tzinfo=ict))
    assert dl_ict_manual == datetime(2026, 12, 5, 10, 0, tzinfo=ict)
    assert dl_utc_manual == datetime(2026, 12, 5, 3, 0, tzinfo=timezone.utc)

    dry = run_local_dry_run(date(2026, 12, 5))
    assert dry["heartbeat_event"]["slo_deadline_ict"] == "2026-12-05T10:00:00+07:00"
    assert dry["heartbeat_event"]["slo_deadline_utc"] == "2026-12-05T03:00:00Z"
