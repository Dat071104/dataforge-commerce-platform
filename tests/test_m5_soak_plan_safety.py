"""Negative controls for the M5 c2 plan-safety contract."""

from __future__ import annotations

import hashlib
import json
import subprocess
from copy import deepcopy
from typing import Any, Callable

import pytest

from scripts.m5_check_plan_safety import (
    _RUNTIME_SCRIPT_PATH,
    REPO_ROOT,
    _planned_script_sha,
    check_plan_safety,
    main,
)

AIRFLOW_IMAGE = "us-central1-docker.pkg.dev/demo-project/dataforge-m5-m5token1/airflow@sha256:" + "a1b2c3d4" * 8
WEATHER_IMAGE = "us-central1-docker.pkg.dev/demo-project/dataforge-m5-m5token1/weather@sha256:" + "b1c2d3e4" * 8
ALLOWED_CHANNEL = "projects/demo-project/notificationChannels/123"


def _change(address: str, kind: str, actions: list[str], after: dict[str, Any] | None) -> dict[str, Any]:
    return {"address": address, "type": kind, "change": {"actions": actions, "after": after}}


def _valid_c2_plan() -> dict[str, Any]:
    runtime_script = (
        __import__("pathlib").Path(__file__).resolve().parents[1]
        / "deploy"
        / "airflow_vm"
        / "m5_soak"
        / "startup_soak.sh"
    ).read_text(encoding="utf-8")
    airflow_sa = "airflow-runtime"
    weather_sa = "weather-runtime"
    weather_role = "projects/demo-project/roles/m5WeatherRunm5token1"
    schedule_role = "projects/demo-project/roles/m5ScheduleStartStopm5token1"
    vm = {
        "machine_type": "e2-standard-2",
        "metadata": {
            "block-project-ssh-keys": "TRUE",
            "enable-oslogin": "TRUE",
            "dataforge-vm-mode": "runtime",
            "dataforge-airflow-image": AIRFLOW_IMAGE,
            "dataforge-weather-cloud-enabled": "false",
            "startup-script": runtime_script,
        },
        "resource_policies": [],
        "desired_status": None,
        "network_interface": [{"access_config": []}],
        "service_account": [{"email": airflow_sa}],
        "scheduling": [{"instance_termination_action": "STOP", "max_run_duration": [{"seconds": 14400}]}],
    }
    weather_job = {
        "template": [
            {
                "task_count": 1,
                "parallelism": 1,
                "template": [
                    {
                        "max_retries": 1,
                        "timeout": "600s",
                        "service_account": weather_sa,
                        "containers": [
                            {"image": WEATHER_IMAGE, "resources": [{"limits": {"cpu": "1", "memory": "1Gi"}}]}
                        ],
                    }
                ],
            }
        ]
    }
    return {
        "resource_changes": [
            _change("google_service_account.airflow[0]", "google_service_account", ["no-op"], {"email": airflow_sa}),
            _change("google_service_account.weather[0]", "google_service_account", ["no-op"], {"email": weather_sa}),
            _change("google_compute_instance.soak_airflow[0]", "google_compute_instance", ["update"], vm),
            _change("google_compute_disk.soak_data[0]", "google_compute_disk", ["no-op"], {"size": 40}),
            _change("google_storage_bucket.soak_data[0]", "google_storage_bucket", ["no-op"], {"force_destroy": False}),
            _change(
                "google_artifact_registry_repository_iam_member.airflow_ar_reader[0]",
                "google_artifact_registry_repository_iam_member",
                ["no-op"],
                {"role": "roles/artifactregistry.reader", "member": f"serviceAccount:{airflow_sa}"},
            ),
            _change(
                "google_artifact_registry_repository_iam_member.airflow_ar_temp_writer[0]",
                "google_artifact_registry_repository_iam_member",
                ["delete"],
                None,
            ),
            _change("google_cloud_run_v2_job.weather[0]", "google_cloud_run_v2_job", ["create"], weather_job),
            _change(
                "google_project_iam_custom_role.weather_job_runner[0]",
                "google_project_iam_custom_role",
                ["create"],
                {"name": weather_role, "permissions": ["run.jobs.run", "run.executions.get"]},
            ),
            _change(
                "google_cloud_run_v2_job_iam_member.airflow_run_weather[0]",
                "google_cloud_run_v2_job_iam_member",
                ["create"],
                {"role": weather_role, "member": f"serviceAccount:{airflow_sa}"},
            ),
            _change(
                "google_project_iam_member.airflow_job_user[0]",
                "google_project_iam_member",
                ["no-op"],
                {"role": "roles/bigquery.jobUser", "member": f"serviceAccount:{airflow_sa}"},
            ),
            _change(
                "google_monitoring_alert_policy.deadman[0]",
                "google_monitoring_alert_policy",
                ["create"],
                {"enabled": False, "notification_channels": [ALLOWED_CHANNEL]},
            ),
            _change(
                "google_project_iam_custom_role.schedule_start_stop[0]",
                "google_project_iam_custom_role",
                ["no-op"],
                {"name": schedule_role, "permissions": ["compute.instances.start", "compute.instances.stop"]},
            ),
            _change(
                "google_compute_instance_iam_member.schedule_service_agent[0]",
                "google_compute_instance_iam_member",
                ["no-op"],
                {"role": schedule_role, "member": "serviceAccount:compute-agent-test"},
            ),
        ]
    }


def _args(plan: dict[str, Any]) -> list[str]:
    return check_plan_safety(
        plan,
        stage="c2",
        airflow_digest=AIRFLOW_IMAGE,
        weather_digest=WEATHER_IMAGE,
        notification_channel=ALLOWED_CHANNEL,
        compute_service_agent_member="serviceAccount:compute-agent-test",
    )


def _mutate(path: tuple[str, ...], value: Any) -> Callable[[dict[str, Any]], None]:
    def apply(plan: dict[str, Any]) -> None:
        node: Any = plan
        for key in path[:-1]:
            node = node[key]
        node[path[-1]] = value

    return apply


@pytest.mark.parametrize(
    ("mutation", "apply"),
    [
        ("VM machine type", _mutate(("resource_changes", 2, "change", "after", "machine_type"), "e2-standard-8")),
        ("SSH keys are not blocked", _mutate(("resource_changes", 2, "change", "after", "metadata", "block-project-ssh-keys"), "FALSE")),
        ("OS Login is removed", _mutate(("resource_changes", 2, "change", "after", "metadata", "enable-oslogin"), None)),
        ("public VM access", _mutate(("resource_changes", 2, "change", "after", "network_interface", 0, "access_config"), [{"nat_ip": "public-address"}])),
        ("VM service account is swapped", _mutate(("resource_changes", 2, "change", "after", "service_account", 0, "email"), "weather-runtime")),
        ("runtime bound is removed", _mutate(("resource_changes", 2, "change", "after", "scheduling", 0, "max_run_duration", 0, "seconds"), 28800)),
        ("plan starts the VM", _mutate(("resource_changes", 2, "change", "after", "desired_status"), "RUNNING")),
        ("AR reader is deleted", _mutate(("resource_changes", 5, "change", "actions"), ["delete"])),
        ("jobUser is escalated", _mutate(("resource_changes", 10, "change", "after", "role"), "roles/owner")),
        ("weather custom role is broadened", _mutate(("resource_changes", 8, "change", "after", "permissions"), ["run.jobs.run", "run.executions.get", "iam.serviceAccounts.actAs"])),
        ("weather job uses Airflow identity", _mutate(("resource_changes", 7, "change", "after", "template", 0, "template", 0, "service_account"), "airflow-runtime")),
        ("weather task count is broadened", _mutate(("resource_changes", 7, "change", "after", "template", 0, "task_count"), 50)),
        ("weather retries are broadened", _mutate(("resource_changes", 7, "change", "after", "template", 0, "template", 0, "max_retries"), 10)),
        ("Cloud Run invoker is public", _mutate(("resource_changes", 9, "change", "after", "member"), "allUsers")),
        ("alert channel is foreign", _mutate(("resource_changes", 11, "change", "after", "notification_channels"), ["projects/foreign/notificationChannels/1"])),
        ("schedule binding uses a foreign member", _mutate(("resource_changes", 13, "change", "after", "member"), "allUsers")),
        ("data disk is resized", _mutate(("resource_changes", 3, "change", "after", "size"), 400)),
        ("bucket allows destructive cleanup", _mutate(("resource_changes", 4, "change", "after", "force_destroy"), True)),
        ("weather image digest is substituted", _mutate(("resource_changes", 7, "change", "after", "template", 0, "template", 0, "containers", 0, "image"), WEATHER_IMAGE.replace("b1c2d3e4" * 8, "c1d2e3f4" * 8))),
    ],
)
def test_c2_checker_rejects_each_review_mutation(mutation: str, apply: Callable[[dict[str, Any]], None]) -> None:
    plan = deepcopy(_valid_c2_plan())
    apply(plan)
    assert _args(plan), mutation


def test_c2_checker_accepts_only_expected_exact_digest_and_iam_allowlists() -> None:
    assert _args(_valid_c2_plan()) == []


def test_checker_hashes_runtime_script_from_git_ref_and_requires_ref_for_c2(
    tmp_path: Any,
    capsys: pytest.CaptureFixture[str],
) -> None:
    result = subprocess.run(
        ["git", "show", f"HEAD:{_RUNTIME_SCRIPT_PATH.relative_to(REPO_ROOT).as_posix()}"],
        cwd=REPO_ROOT,
        check=True,
        capture_output=True,
    )
    expected_sha = hashlib.sha256(result.stdout).hexdigest()
    assert _planned_script_sha(_RUNTIME_SCRIPT_PATH, "HEAD") == expected_sha

    plan_path = tmp_path / "empty_plan.json"
    plan_path.write_text(json.dumps({"resource_changes": []}), encoding="utf-8")
    assert main([str(plan_path), "--stage", "c2"]) == 1
    assert "require --ref" in capsys.readouterr().err
