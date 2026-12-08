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
    repo_root = __import__("pathlib").Path(__file__).resolve().parents[1]
    runtime_script_path = repo_root / "deploy" / "airflow_vm" / "m5_soak" / "startup_soak.sh"
    runtime_script = subprocess.run(
        ["git", "show", f"HEAD:{runtime_script_path.relative_to(repo_root).as_posix()}"],
        cwd=repo_root,
        check=True,
        capture_output=True,
        text=True,
    ).stdout
    airflow_sa = "airflow-runtime"
    weather_sa = "weather-runtime"
    weather_role = "projects/demo-project/roles/m5WeatherRunm5token1"
    schedule_role = "projects/demo-project/roles/m5ScheduleStartStopm5token1"
    data_disk_link = "https://www.googleapis.com/compute/v1/projects/demo-project/zones/us-central1-a/disks/dataforge-m5-data-m5token1"
    r_timestamp = "2027-01-01T00:00:00Z"
    common_labels = {
        "managed_by": "terraform",
        "phase": "m5",
        "project": "dataforge",
        "purpose": "soak",
        "synthetic": "true",
        "team": "dataforge",
        "ttl": "2027-01-01",
    }
    vm = {
        "machine_type": "e2-standard-2",
        "labels": common_labels,
        "tags": ["dataforge-m5-m5token1"],
        "can_ip_forward": False,
        "attached_disk": [{"device_name": "dataforge-soak-data", "source": data_disk_link}],
        "shielded_instance_config": [{
            "enable_secure_boot": True,
            "enable_vtpm": True,
            "enable_integrity_monitoring": True,
        }],
        "metadata": {
            "block-project-ssh-keys": "TRUE",
            "enable-oslogin": "TRUE",
            "dataforge-vm-mode": "runtime",
            "dataforge-airflow-image": AIRFLOW_IMAGE,
            "dataforge-head-sha": "a" * 40,
            "dataforge-soak-token": "m5token1",
            "dataforge-weather-cloud-enabled": "false",
            "dataforge-soak-live-schedule": "disabled",
            "soak-r-timestamp": r_timestamp,
            "startup-script": runtime_script,
        },
        "resource_policies": [],
        "desired_status": None,
        "network_interface": [{"access_config": []}],
        "service_account": [{"email": airflow_sa}],
        "scheduling": [{"instance_termination_action": "STOP", "max_run_duration": [{"seconds": 14400}]}],
    }
    weather_job = {
        "project": "demo-project",
        "labels": common_labels,
        "run_execution_token": None,
        "start_execution_token": None,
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
                            {
                                "image": WEATHER_IMAGE,
                                "env": [
                                    {"name": "DATAFORGE_SOAK_BUCKET", "value": "demo-project-dataforge-m5-m5token1", "value_source": []},
                                    {"name": "DATAFORGE_SOAK_RAW_DATASET", "value": "m_soak_raw", "value_source": []},
                                    {"name": "DATAFORGE_SOAK_DQ_DATASET", "value": "m_soak_dq", "value_source": []},
                                    {"name": "DATAFORGE_SOAK_R_TIMESTAMP", "value": r_timestamp, "value_source": []},
                                ],
                                "resources": [{"limits": {"cpu": "1", "memory": "1Gi"}}],
                            }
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
            _change("google_compute_disk.soak_data[0]", "google_compute_disk", ["no-op"], {"size": 40, "self_link": data_disk_link, "labels": common_labels}),
            _change("google_storage_bucket.soak_data[0]", "google_storage_bucket", ["no-op"], {"force_destroy": False, "name": "demo-project-dataforge-m5-m5token1", "labels": common_labels}),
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
                {
                    "name": weather_role,
                    "role_id": "m5WeatherRunm5token1",
                    "project": "demo-project",
                    "permissions": ["run.jobs.run", "run.executions.get"],
                },
            ),
            _change(
                "google_cloud_run_v2_job_iam_member.airflow_run_weather[0]",
                "google_cloud_run_v2_job_iam_member",
                ["create"],
                {"role": weather_role, "member": f"serviceAccount:{airflow_sa}", "project": "demo-project"},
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
                {
                    "enabled": False,
                    "notification_channels": [ALLOWED_CHANNEL],
                    "conditions": [
                        {
                            "condition_prometheus_query_language": [
                                {
                                    "query": 'absent_over_time(logging_googleapis_com:user_m5_m5token1_heartbeat{monitored_resource="global"}[4h])',
                                }
                            ]
                        }
                    ],
                },
            ),
            _change(
                'google_logging_metric.soak["cost"]',
                "google_logging_metric",
                ["create"],
                {
                    "project": "demo-project",
                    "name": "m5_m5token1_cost",
                    "filter": 'logName="projects/demo-project/logs/dataforge-m5-m5token1"\nAND jsonPayload.event_type="SOAK_COST_EVENT"\nAND jsonPayload.phase="m5"',
                },
            ),
            _change(
                'google_logging_metric.soak["heartbeat"]',
                "google_logging_metric",
                ["create"],
                {
                    "project": "demo-project",
                    "name": "m5_m5token1_heartbeat",
                    "filter": 'logName="projects/demo-project/logs/dataforge-m5-m5token1"\nAND jsonPayload.event_type="SOAK_HEARTBEAT"\nAND jsonPayload.phase="m5"',
                },
            ),
            _change(
                'google_logging_metric.soak["dq_failure"]',
                "google_logging_metric",
                ["create"],
                {
                    "project": "demo-project",
                    "name": "m5_m5token1_dq_failure",
                    "filter": 'logName="projects/demo-project/logs/dataforge-m5-m5token1"\nAND (jsonPayload.event_type="DQ_GATE_FAILED" OR jsonPayload.event_type="SOAK_DEADLINE_MISSED")\nAND jsonPayload.phase="m5"',
                },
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
            _change(
                "google_monitoring_alert_policy.dq_p1[0]",
                "google_monitoring_alert_policy",
                ["create"],
                {
                    "enabled": False,
                    "notification_channels": [ALLOWED_CHANNEL],
                    "conditions": [
                        {
                            "condition_threshold": [
                                {
                                    "filter": 'metric.type="logging.googleapis.com/user/m5_m5token1_dq_failure" AND resource.type="global" AND metric.label.severity="P1"',
                                }
                            ]
                        },
                        {
                            "condition_threshold": [
                                {
                                    "filter": 'metric.type="logging.googleapis.com/user/m5_m5token1_dq_failure" AND resource.type="global" AND metric.label.event_type="SOAK_DEADLINE_MISSED"',
                                }
                            ]
                        },
                    ],
                },
            ),
            _change(
                "google_monitoring_alert_policy.cost_warning[0]",
                "google_monitoring_alert_policy",
                ["create"],
                {
                    "enabled": False,
                    "notification_channels": [ALLOWED_CHANNEL],
                    "conditions": [
                        {
                            "condition_threshold": [
                                {
                                    "filter": 'metric.type="logging.googleapis.com/user/m5_m5token1_cost" AND resource.type="global"',
                                }
                            ]
                        }
                    ],
                },
            ),
        ]
    }


def _args(plan: dict[str, Any], *, stage: str = "c2") -> list[str]:
    return check_plan_safety(
        plan,
        stage=stage,
        airflow_digest=AIRFLOW_IMAGE,
        weather_digest=WEATHER_IMAGE,
        notification_channel=ALLOWED_CHANNEL,
        compute_service_agent_member="serviceAccount:compute-agent-test",
        head_sha="a" * 40,
    )


def _mutate(path: tuple[str, ...], value: Any) -> Callable[[dict[str, Any]], None]:
    def apply(plan: dict[str, Any]) -> None:
        node: Any = plan
        for key in path[:-1]:
            node = node[key]
        node[path[-1]] = value

    return apply


def _mutate_resource(
    address: str,
    path: tuple[str | int, ...],
    value: Any,
) -> Callable[[dict[str, Any]], None]:
    def apply(plan: dict[str, Any]) -> None:
        item = next(row for row in plan["resource_changes"] if row["address"] == address)
        node: Any = item["change"]["after"]
        for key in path[:-1]:
            node = node[key]
        node[path[-1]] = value

    return apply


def _real_c2_unknown_role_shape() -> dict[str, Any]:
    """Sanitized form of the c2 plan's unknown role plus configuration reference shape."""
    plan = _valid_c2_plan()
    binding = next(
        item for item in plan["resource_changes"]
        if item["address"] == "google_cloud_run_v2_job_iam_member.airflow_run_weather[0]"
    )
    binding["change"]["after"].pop("role")
    binding["change"]["after_unknown"] = {
        "condition": [],
        "etag": True,
        "id": True,
        "role": True,
    }
    plan["configuration"] = {
        "root_module": {
            "resources": [
                {
                    "address": "google_cloud_run_v2_job_iam_member.airflow_run_weather",
                    "expressions": {
                        "role": {
                            "references": [
                                "google_project_iam_custom_role.weather_job_runner[0].name",
                                "google_project_iam_custom_role.weather_job_runner[0]",
                                "google_project_iam_custom_role.weather_job_runner",
                            ]
                        }
                    },
                }
            ]
        }
    }
    return plan


def _stage_d_ttl_update_plan(address: str) -> dict[str, Any]:
    """Build a stage-d shape with an approved Stage-B TTL label update."""
    plan = _valid_d_plan(include_budget=False)

    purpose = "ci-pr-scratch" if address.startswith("google_bigquery_dataset.ci_pr[") else "soak"
    before_labels = {
        "managed_by": "terraform",
        "phase": "m5",
        "project": "dataforge",
        "purpose": purpose,
        "synthetic": "true",
        "team": "dataforge",
        "ttl": "2026-12-27",
    }
    after_labels = {**before_labels, "ttl": "2027-01-01"}
    existing = next(
        (item for item in plan["resource_changes"] if item["address"] == address),
        None,
    )
    if existing is None:
        resource_type = address.split(".", 1)[0]
        existing = {
            "address": address,
            "type": resource_type,
            "change": {"actions": ["update"], "before": {}, "after": {}},
        }
        plan["resource_changes"].append(existing)

    if address == "google_storage_bucket.soak_data[0]":
        stable_attrs = {"force_destroy": False, "name": "demo-project-dataforge-m5-m5token1"}
    elif address == "google_compute_disk.soak_data[0]":
        stable_attrs = {
            "size": 40,
            "self_link": "https://www.googleapis.com/compute/v1/projects/demo-project/zones/us-central1-a/disks/dataforge-m5-data-m5token1",
        }
    elif address.startswith("google_bigquery_dataset.soak["):
        stable_attrs = {"dataset_id": address.split('"')[1]}
    elif address.startswith("google_bigquery_dataset.ci_pr["):
        stable_attrs = {"dataset_id": address.split('"')[1]}
    elif address == "google_artifact_registry_repository.soak[0]":
        stable_attrs = {"repository_id": "dataforge-m5-m5token1"}
    else:
        secret_key = address.split('"')[1]
        stable_attrs = {"secret_id": f"m5-m5token1-{secret_key.replace('_', '-')}"}

    existing["change"] = {
        "actions": ["update"],
        "before": {**stable_attrs, "labels": before_labels},
        "after": {**stable_attrs, "labels": after_labels},
    }
    return plan


def _valid_d_plan(
    *,
    t0: str = "2026-12-11T00:00:00Z",
    plan_timestamp: str = "2026-12-08T06:00:00Z",
    include_budget: bool = True,
) -> dict[str, Any]:
    """Construct a complete valid Stage (d) activation plan aligned with Terraform soak/."""
    from datetime import datetime, timedelta, timezone

    t0_dt = datetime.fromisoformat(t0.replace("Z", "+00:00")).astimezone(timezone.utc)
    e_dt = t0_dt + timedelta(hours=336)
    r_dt = t0_dt + timedelta(hours=504)
    e_str = e_dt.isoformat().replace("+00:00", "Z")
    r_str = r_dt.isoformat().replace("+00:00", "Z")
    start_date_str = (t0_dt + timedelta(hours=7)).date().isoformat()
    r_ttl = r_str[:10]
    t0_epoch = int(t0_dt.timestamp())
    e_epoch = int(e_dt.timestamp())
    sched_link = "projects/demo-project/regions/us-central1/resourcePolicies/m5-m5token1-window"

    plan = _valid_c2_plan()
    plan["timestamp"] = plan_timestamp
    plan["variables"] = {
        "t0_timestamp": {"value": t0},
        "e_timestamp": {"value": e_str},
        "r_timestamp": {"value": r_str},
        "project_id": {"value": "demo-project"},
        "run_token": {"value": "m5token1"},
    }
    plan["prior_state"] = {
        "values": {
            "root_module": {
                "resources": [
                    {
                        "address": "data.google_project.target",
                        "values": {"project_id": "demo-project", "number": "123456789012"},
                    }
                ]
            }
        }
    }
    temp_writer = "google_artifact_registry_repository_iam_member.airflow_ar_temp_writer[0]"
    plan["resource_changes"] = [
        item for item in plan["resource_changes"] if item["address"] != temp_writer
    ]
    for item in plan["resource_changes"]:
        address = item["address"]
        if address == "google_compute_instance.soak_airflow[0]":
            meta = item["change"]["after"]["metadata"]
            meta["dataforge-weather-cloud-enabled"] = "true"
            meta["dataforge-soak-live-schedule"] = "enabled"
            meta["dataforge-soak-start-date"] = start_date_str
            meta["soak-e-timestamp"] = e_str
            meta["soak-r-timestamp"] = r_str
            item["change"]["after"]["labels"]["ttl"] = r_ttl
            item["change"]["after"]["resource_policies"] = [sched_link]
        elif address == "google_cloud_run_v2_job.weather[0]":
            item["change"]["actions"] = ["no-op"]
            item["change"]["after"]["labels"]["ttl"] = r_ttl
            item["change"]["after"]["template"][0]["template"][0]["containers"][0]["env"][3]["value"] = r_str
        elif address == "google_monitoring_alert_policy.dq_p1[0]":
            item["change"]["actions"] = ["update"]
            item["change"]["after"]["enabled"] = True
            item["change"]["after"]["conditions"][0]["condition_threshold"][0]["filter"] = (
                'metric.type="logging.googleapis.com/user/m5_m5token1_dq_failure" '
                'AND resource.type="global" AND metric.label.severity="P1" '
                'AND metric.label.event_type="DQ_GATE_FAILED"'
            )
        elif address == "google_monitoring_alert_policy.cost_warning[0]":
            item["change"]["actions"] = ["update"]
            item["change"]["after"]["enabled"] = True
        elif address == "google_monitoring_alert_policy.deadman[0]":
            item["change"]["actions"] = ["update"]
            item["change"]["after"]["enabled"] = True
            item["change"]["after"]["conditions"][0]["condition_prometheus_query_language"][0]["query"] = (
                'absent_over_time(logging_googleapis_com:user_m5_m5token1_heartbeat{monitored_resource="global"}[4h]) '
                f"and on() (hour(vector(time())) == 3 and minute(vector(time())) >= 5 and vector(time()) >= {t0_epoch} and vector(time()) < {e_epoch})"
            )
        elif address.startswith("google_logging_metric.soak["):
            item["change"]["actions"] = ["no-op"]
        elif address == "google_project_iam_custom_role.weather_job_runner[0]":
            item["change"]["actions"] = ["no-op"]
        elif address == "google_cloud_run_v2_job_iam_member.airflow_run_weather[0]":
            item["change"]["actions"] = ["no-op"]
        elif address in ("google_compute_disk.soak_data[0]", "google_storage_bucket.soak_data[0]"):
            item["change"]["after"]["labels"]["ttl"] = r_ttl

    plan["resource_changes"].append(
        _change(
            "google_compute_resource_policy.soak_window[0]",
            "google_compute_resource_policy",
            ["create"],
            {
                "name": "m5-m5token1-window",
                "project": "demo-project",
                "region": "us-central1",
                "self_link": sched_link,
                "instance_schedule_policy": [
                    {
                        "vm_start_schedule": [{"schedule": "15 8 * * *"}],
                        "vm_stop_schedule": [{"schedule": "15 11 * * *"}],
                        "time_zone": "Asia/Ho_Chi_Minh",
                        "start_time": t0,
                        "expiration_time": e_str,
                    }
                ],
            },
        )
    )
    if include_budget:
        plan["resource_changes"].append(
            _change(
                "google_billing_budget.soak_forecast[0]",
                "google_billing_budget",
                ["create"],
                {
                    "display_name": "m5-m5token1-forecast",
                    "budget_filter": [
                        {
                            "projects": ["projects/123456789012"],
                            "credit_types_treatment": "EXCLUDE_ALL_CREDITS",
                            "labels": {"phase": "m5"},
                            "custom_period": [
                                {
                                    "start_date": [{"year": t0_dt.year, "month": t0_dt.month, "day": t0_dt.day}],
                                    "end_date": [{"year": r_dt.year, "month": r_dt.month, "day": r_dt.day}],
                                }
                            ],
                        }
                    ],
                    "amount": [
                        {
                            "last_period_amount": None,
                            "specified_amount": [{"currency_code": "USD", "units": "25", "nanos": None}],
                        }
                    ],
                    "threshold_rules": [
                        {"threshold_percent": 0.5},
                        {"threshold_percent": 0.9},
                        {"threshold_percent": 1.0},
                    ],
                    "all_updates_rule": [
                        {
                            "monitoring_notification_channels": [ALLOWED_CHANNEL],
                            "disable_default_iam_recipients": True,
                        }
                    ],
                },
            )
        )
    return plan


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
        ("schedule binding uses a foreign member", _mutate(("resource_changes", 16, "change", "after", "member"), "allUsers")),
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


def test_c2_checker_accepts_sanitized_real_unknown_custom_role_plan_shape() -> None:
    assert _args(_real_c2_unknown_role_shape()) == []


def test_stage_d_runtime_contract_accepts_enabled_metadata_schedule_gate() -> None:
    assert _args(_valid_d_plan(include_budget=True), stage="d") == []
    assert _args(_valid_d_plan(include_budget=False), stage="d") == []


@pytest.mark.parametrize(
    "address",
    (
        'google_bigquery_dataset.soak["m_soak_raw"]',
        'google_bigquery_dataset.soak["m_soak_core"]',
        'google_bigquery_dataset.soak["m_soak_marts"]',
        'google_bigquery_dataset.soak["m_soak_dq"]',
        'google_bigquery_dataset.ci_pr["dbt_ci_pr_77"]',
        "google_storage_bucket.soak_data[0]",
        "google_compute_disk.soak_data[0]",
        "google_artifact_registry_repository.soak[0]",
        'google_secret_manager_secret.soak["fernet"]',
        'google_secret_manager_secret.soak["metadata_db_password"]',
        'google_secret_manager_secret.soak["admin_password"]',
        'google_secret_manager_secret.soak["source_db_password"]',
    ),
)
def test_stage_d_allows_only_ttl_label_updates_on_enumerated_base_resources(address: str) -> None:
    assert _args(_stage_d_ttl_update_plan(address), stage="d") == []


@pytest.mark.parametrize(
    ("mutation", "mutate"),
    (
        (
            "changes another label",
            lambda change: change["after"]["labels"].__setitem__("team", "pose"),
        ),
        (
            "adds a label",
            lambda change: change["after"]["labels"].__setitem__("owner", "unexpected"),
        ),
        (
            "changes a non-label attribute",
            lambda change: change["after"].__setitem__("dataset_id", "m_soak_core"),
        ),
    ),
)
def test_stage_d_ttl_label_transition_rejects_other_changes(
    mutation: str,
    mutate: Callable[[dict[str, Any]], None],
) -> None:
    plan = _stage_d_ttl_update_plan('google_bigquery_dataset.soak["m_soak_raw"]')
    change = next(
        item["change"] for item in plan["resource_changes"]
        if item["address"] == 'google_bigquery_dataset.soak["m_soak_raw"]'
    )
    mutate(change)
    assert _args(plan, stage="d"), mutation


def test_stage_c2_rejects_stage_b_ttl_label_updates() -> None:
    plan = _stage_d_ttl_update_plan('google_bigquery_dataset.soak["m_soak_raw"]')
    vm = next(
        item["change"]["after"] for item in plan["resource_changes"]
        if item["address"] == "google_compute_instance.soak_airflow[0]"
    )
    vm["metadata"]["dataforge-weather-cloud-enabled"] = "false"
    vm["metadata"]["dataforge-soak-live-schedule"] = "disabled"
    errors = _args(plan, stage="c2")
    assert any("action map rejects google_bigquery_dataset.soak" in error for error in errors)


@pytest.mark.parametrize(
    ("mutation", "apply"),
    [
        ("VM tag", _mutate_resource("google_compute_instance.soak_airflow[0]", ("tags",), ["public-admin"])),
        ("VM provenance SHA", _mutate_resource("google_compute_instance.soak_airflow[0]", ("metadata", "dataforge-head-sha"), "b" * 40)),
        ("VM unexpected metadata key", _mutate_resource("google_compute_instance.soak_airflow[0]", ("metadata", "user-data"), "unexpected")),
        ("VM unexpected label", _mutate_resource("google_compute_instance.soak_airflow[0]", ("labels", "team"), "pose")),
        ("IP forwarding", _mutate_resource("google_compute_instance.soak_airflow[0]", ("can_ip_forward",), True)),
        ("Secure Boot", _mutate_resource("google_compute_instance.soak_airflow[0]", ("shielded_instance_config", 0, "enable_secure_boot"), False)),
        ("vTPM", _mutate_resource("google_compute_instance.soak_airflow[0]", ("shielded_instance_config", 0, "enable_vtpm"), False)),
        ("integrity monitoring", _mutate_resource("google_compute_instance.soak_airflow[0]", ("shielded_instance_config", 0, "enable_integrity_monitoring"), False)),
        ("VM termination action", _mutate_resource("google_compute_instance.soak_airflow[0]", ("scheduling", 0, "instance_termination_action"), "DELETE")),
        ("data disk attachment", _mutate_resource("google_compute_instance.soak_airflow[0]", ("attached_disk",), [])),
        ("ssh-keys metadata", _mutate_resource("google_compute_instance.soak_airflow[0]", ("metadata", "ssh-keys"), "user:ssh-rsa placeholder")),
        ("serial console metadata", _mutate_resource("google_compute_instance.soak_airflow[0]", ("metadata", "serial-port-enable"), "TRUE")),
        ("Cloud Run bucket destination", _mutate_resource("google_cloud_run_v2_job.weather[0]", ("template", 0, "template", 0, "containers", 0, "env", 0, "value"), "foreign-bucket")),
        ("Cloud Run raw dataset destination", _mutate_resource("google_cloud_run_v2_job.weather[0]", ("template", 0, "template", 0, "containers", 0, "env", 1, "value"), "week7_weather")),
        ("Cloud Run DQ dataset destination", _mutate_resource("google_cloud_run_v2_job.weather[0]", ("template", 0, "template", 0, "containers", 0, "env", 2, "value"), "week7_dq")),
        ("Cloud Run R timestamp", _mutate_resource("google_cloud_run_v2_job.weather[0]", ("template", 0, "template", 0, "containers", 0, "env", 3, "value"), "")),
        ("VM R timestamp", _mutate_resource("google_compute_instance.soak_airflow[0]", ("metadata", "soak-r-timestamp"), "")),
        ("Cloud Run execution token", _mutate_resource("google_cloud_run_v2_job.weather[0]", ("run_execution_token",), "start-now")),
        ("Cloud Run start token", _mutate_resource("google_cloud_run_v2_job.weather[0]", ("start_execution_token",), "start-now")),
        ("cost metric filter", _mutate_resource('google_logging_metric.soak["cost"]', ("filter",), 'logName="projects/demo-project/logs/foreign"')),
        ("heartbeat metric filter", _mutate_resource('google_logging_metric.soak["heartbeat"]', ("filter",), 'logName="projects/demo-project/logs/foreign"')),
        ("DQ metric filter", _mutate_resource('google_logging_metric.soak["dq_failure"]', ("filter",), 'logName="projects/demo-project/logs/foreign"')),
        ("custom role id", _mutate_resource("google_project_iam_custom_role.weather_job_runner[0]", ("role_id",), "m5WeatherRunother")),
        ("alert empty conditions", _mutate_resource("google_monitoring_alert_policy.cost_warning[0]", ("conditions",), [])),
        (
            "dq_p1 missing global resource type",
            _mutate_resource(
                "google_monitoring_alert_policy.dq_p1[0]",
                ("conditions", 1, "condition_threshold", 0, "filter"),
                'metric.type="logging.googleapis.com/user/m5_m5token1_dq_failure" AND metric.label.event_type="SOAK_DEADLINE_MISSED"',
            ),
        ),
        (
            "cost_warning wrong resource type",
            _mutate_resource(
                "google_monitoring_alert_policy.cost_warning[0]",
                ("conditions", 0, "condition_threshold", 0, "filter"),
                'metric.type="logging.googleapis.com/user/m5_m5token1_cost" AND resource.type="gce_instance"',
            ),
        ),
        (
            "deadman missing monitored_resource",
            _mutate_resource(
                "google_monitoring_alert_policy.deadman[0]",
                ("conditions", 0, "condition_prometheus_query_language", 0, "query"),
                "absent_over_time(logging_googleapis_com:user_m5_m5token1_heartbeat[4h])",
            ),
        ),
    ],
)
def test_c2_checker_rejects_runtime_contract_mutations(
    mutation: str,
    apply: Callable[[dict[str, Any]], None],
) -> None:
    plan = deepcopy(_valid_c2_plan())
    apply(plan)
    assert _args(plan), mutation


def test_c2_checker_rejects_unknown_role_without_same_plan_custom_role_reference() -> None:
    plan = _real_c2_unknown_role_shape()
    plan["configuration"]["root_module"]["resources"][0]["expressions"]["role"]["references"] = [
        "roles/owner"
    ]
    assert _args(plan)


def test_c2_checker_rejects_unknown_role_with_inexact_custom_role_id() -> None:
    plan = _real_c2_unknown_role_shape()
    role = next(
        item for item in plan["resource_changes"]
        if item["address"] == "google_project_iam_custom_role.weather_job_runner[0]"
    )
    role["change"]["after"]["role_id"] = "m5WeatherRunother"
    assert _args(plan)


def test_c2_checker_rejects_unknown_role_referencing_a_preexisting_role() -> None:
    plan = _real_c2_unknown_role_shape()
    role = next(
        item for item in plan["resource_changes"]
        if item["address"] == "google_project_iam_custom_role.weather_job_runner[0]"
    )
    role["change"]["actions"] = ["no-op"]
    assert _args(plan)


def test_c2_checker_rejects_a_missing_required_logging_metric() -> None:
    plan = _valid_c2_plan()
    plan["resource_changes"] = [
        item for item in plan["resource_changes"]
        if item["address"] != 'google_logging_metric.soak["cost"]'
    ]
    assert _args(plan)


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
    with pytest.raises(ValueError, match="git ref is required"):
        _planned_script_sha(_RUNTIME_SCRIPT_PATH, None)

    plan_path = tmp_path / "empty_plan.json"
    plan_path.write_text(json.dumps({"resource_changes": []}), encoding="utf-8")
    assert main([str(plan_path), "--stage", "c2"]) == 1
    assert "require --ref" in capsys.readouterr().err
    assert main([str(plan_path), "--stage", "c2", "--ref", "HEAD"]) == 1
    assert "require --head-sha" in capsys.readouterr().err


def _stage_d_refreeze_plan() -> dict[str, Any]:
    """Synthetic realistic stage d plan refreezing T0/E/R across VM, boot_disk, data_disk, Cloud Run, alerts, and Stage-B resources."""
    plan = _valid_d_plan(include_budget=False)
    old_r = "2026-12-27T00:00:00Z"
    new_r = "2027-01-01T00:00:00Z"
    old_ttl = "2026-12-27"
    new_ttl = "2027-01-01"

    def _labels(ttl: str, *, purpose: str = "soak") -> dict[str, str]:
        return {
            "managed_by": "terraform",
            "phase": "m5",
            "project": "dataforge",
            "purpose": purpose,
            "synthetic": "true",
            "team": "dataforge",
            "ttl": ttl,
        }

    def _effective(ttl: str, *, purpose: str = "soak") -> dict[str, str]:
        return {"goog-terraform-provisioned": "true", **_labels(ttl, purpose=purpose)}

    for item in plan["resource_changes"]:
        address = item["address"]
        if address == "google_compute_instance.soak_airflow[0]":
            after_vm = item["change"]["after"]
            before_vm = deepcopy(after_vm)
            before_vm["labels"] = _labels(old_ttl)
            before_vm["effective_labels"] = _effective(old_ttl)
            before_vm["terraform_labels"] = _effective(old_ttl)
            before_vm["boot_disk"] = [{"auto_delete": True, "initialize_params": [{"size": 20, "type": "pd-balanced", "labels": _labels(old_ttl)}]}]
            before_vm["metadata"]["dataforge-weather-cloud-enabled"] = "false"
            before_vm["metadata"]["dataforge-soak-live-schedule"] = "disabled"
            before_vm["metadata"]["soak-r-timestamp"] = old_r
            before_vm["metadata"]["dataforge-soak-start-date"] = "2026-12-05"
            before_vm["metadata"]["soak-e-timestamp"] = "2026-12-20T00:00:00Z"
            before_vm["resource_policies"] = []
            after_vm["labels"] = _labels(new_ttl)
            after_vm["effective_labels"] = _effective(new_ttl)
            after_vm["terraform_labels"] = _effective(new_ttl)
            after_vm["boot_disk"] = [{"auto_delete": True, "initialize_params": [{"size": 20, "type": "pd-balanced", "labels": _labels(new_ttl)}]}]
            item["change"]["before"] = before_vm
        elif address in ("google_compute_disk.soak_data[0]", "google_storage_bucket.soak_data[0]"):
            after_res = item["change"]["after"]
            before_res = deepcopy(after_res)
            before_res["labels"] = _labels(old_ttl)
            before_res["effective_labels"] = _effective(old_ttl)
            before_res["terraform_labels"] = _effective(old_ttl)
            after_res["labels"] = _labels(new_ttl)
            after_res["effective_labels"] = _effective(new_ttl)
            after_res["terraform_labels"] = _effective(new_ttl)
            item["change"]["actions"] = ["update"]
            item["change"]["before"] = before_res
        elif address == "google_cloud_run_v2_job.weather[0]":
            after_job = item["change"]["after"]
            before_job = deepcopy(after_job)
            before_job["labels"] = _labels(old_ttl)
            before_job["effective_labels"] = _effective(old_ttl)
            before_job["terraform_labels"] = _effective(old_ttl)
            before_job["template"][0]["template"][0]["containers"][0]["env"][3]["value"] = old_r
            after_job["labels"] = _labels(new_ttl)
            after_job["effective_labels"] = _effective(new_ttl)
            after_job["terraform_labels"] = _effective(new_ttl)
            after_job["template"][0]["template"][0]["containers"][0]["env"][3]["value"] = new_r
            item["change"]["actions"] = ["update"]
            item["change"]["before"] = before_job
        elif address.startswith("google_monitoring_alert_policy."):
            existing_conditions = deepcopy(item["change"]["after"]["conditions"])
            item["change"]["before"] = {"enabled": False, "notification_channels": [ALLOWED_CHANNEL], "conditions": existing_conditions, "user_labels": _labels(old_ttl)}
            item["change"]["after"]["user_labels"] = _labels(new_ttl)

    for address, extra_attrs, purpose in (
        ('google_bigquery_dataset.soak["m_soak_raw"]', {"dataset_id": "m_soak_raw"}, "soak"),
        ('google_bigquery_dataset.ci_pr["dbt_ci_pr_83"]', {"dataset_id": "dbt_ci_pr_83"}, "ci-pr-scratch"),
        ("google_artifact_registry_repository.soak[0]", {"repository_id": "dataforge-m5-m5token1"}, "soak"),
        ('google_secret_manager_secret.soak["fernet"]', {"secret_id": "m5-m5token1-fernet"}, "soak"),
    ):
        plan["resource_changes"].append(
            {
                "address": address,
                "type": address.split(".", 1)[0],
                "change": {
                    "actions": ["update"],
                    "before": {
                        **extra_attrs,
                        "labels": _labels(old_ttl, purpose=purpose),
                        "effective_labels": _effective(old_ttl, purpose=purpose),
                        "terraform_labels": _effective(old_ttl, purpose=purpose),
                    },
                    "after": {
                        **extra_attrs,
                        "labels": _labels(new_ttl, purpose=purpose),
                        "effective_labels": _effective(new_ttl, purpose=purpose),
                        "terraform_labels": _effective(new_ttl, purpose=purpose),
                    },
                },
            }
        )
    return plan


def test_stage_d_refreeze_t0_and_r_passes_across_vm_disks_job_alerts_and_base_resources() -> None:
    assert _args(_stage_d_refreeze_plan(), stage="d") == []


@pytest.mark.parametrize(
    ("mutation", "target_address", "apply"),
    (
        (
            "effective_labels only non-ttl key injection on dataset",
            'google_bigquery_dataset.soak["m_soak_raw"]',
            lambda ch: ch["after"]["effective_labels"].__setitem__("rogue_default", "injected"),
        ),
        (
            "terraform_labels only team mutation on bucket",
            "google_storage_bucket.soak_data[0]",
            lambda ch: ch["after"]["terraform_labels"].__setitem__("team", "pose"),
        ),
        (
            "effective_labels only goog-terraform-provisioned tampering on data disk",
            "google_compute_disk.soak_data[0]",
            lambda ch: ch["after"]["effective_labels"].__setitem__("goog-terraform-provisioned", "false"),
        ),
        (
            "data disk size change alongside ttl refreeze",
            "google_compute_disk.soak_data[0]",
            lambda ch: ch["after"].__setitem__("size", 200),
        ),
        (
            "Cloud Run job non-R env mutation inside template alongside R refreeze",
            "google_cloud_run_v2_job.weather[0]",
            lambda ch: ch["after"]["template"][0]["template"][0]["containers"][0]["env"][1].__setitem__("value", "silver"),
        ),
        (
            "Cloud Run job terraform_labels mismatch alongside R refreeze",
            "google_cloud_run_v2_job.weather[0]",
            lambda ch: ch["after"]["terraform_labels"].__setitem__("extra", "1"),
        ),
        (
            "VM boot disk non-ttl label change",
            "google_compute_instance.soak_airflow[0]",
            lambda ch: ch["after"]["boot_disk"][0]["initialize_params"][0]["labels"].__setitem__("team", "pose"),
        ),
        (
            "VM boot disk size change",
            "google_compute_instance.soak_airflow[0]",
            lambda ch: ch["after"]["boot_disk"][0]["initialize_params"][0].__setitem__("size", 50),
        ),
        (
            "VM effective_labels only key change",
            "google_compute_instance.soak_airflow[0]",
            lambda ch: ch["after"]["effective_labels"].__setitem__("team", "pose"),
        ),
        (
            "Alert policy user_labels non-ttl change",
            "google_monitoring_alert_policy.deadman[0]",
            lambda ch: ch["after"]["user_labels"].__setitem__("team", "pose"),
        ),
    ),
)
def test_stage_d_refreeze_rejects_confined_effective_labels_boot_disk_and_job_mutations(
    mutation: str,
    target_address: str,
    apply: Callable[[dict[str, Any]], None],
) -> None:
    plan = _stage_d_refreeze_plan()
    change = next(
        item["change"] for item in plan["resource_changes"] if item["address"] == target_address
    )
    apply(change)
    assert _args(plan, stage="d"), mutation


def _valid_c2r_plan() -> dict[str, Any]:
    """Construct a c2 -> c2r rebuild plan transitioning soak_airflow[0] to build mode with temp AR writer and disabled alerts."""
    c2_plan = _valid_c2_plan()
    build_script = subprocess.run(
        ["git", "show", "HEAD:deploy/airflow_vm/m5_soak/build_images.sh"],
        cwd=REPO_ROOT,
        check=True,
        capture_output=True,
        text=True,
    ).stdout
    changes: list[dict[str, Any]] = []
    for item in deepcopy(c2_plan["resource_changes"]):
        address = item["address"]
        if address == "google_compute_instance.soak_airflow[0]":
            before_vm = deepcopy(item["change"]["after"])
            after_vm = deepcopy(before_vm)
            after_meta = {
                k: v
                for k, v in after_vm["metadata"].items()
                if k
                not in {
                    "dataforge-airflow-image",
                    "dataforge-head-sha",
                    "dataforge-weather-cloud-enabled",
                    "dataforge-soak-live-schedule",
                }
            }
            after_meta["dataforge-vm-mode"] = "build"
            after_meta["dataforge-build-bundle-uri"] = "gs://demo-project-dataforge-m5-m5token1/bundles/fix11.bundle"
            after_meta["dataforge-build-bundle-sha256"] = "c" * 64
            after_meta["dataforge-build-commit"] = "d" * 40
            after_meta["dataforge-build-receipt-uri"] = "gs://demo-project-dataforge-m5-m5token1/build_receipts/fix11.json"
            after_meta["startup-script"] = build_script
            after_vm["metadata"] = after_meta
            after_vm["metadata_fingerprint"] = None
            item["change"] = {
                "actions": ["update"],
                "before": before_vm,
                "after": after_vm,
                "after_unknown": {"metadata_fingerprint": True},
            }
        elif address == "google_artifact_registry_repository_iam_member.airflow_ar_temp_writer[0]":
            item["change"] = {
                "actions": ["create"],
                "after": {
                    "role": "roles/artifactregistry.writer",
                    "member": "serviceAccount:airflow-runtime",
                },
            }
        elif address.startswith("google_monitoring_alert_policy."):
            item["change"]["actions"] = ["create"]
        elif address in {
            "google_cloud_run_v2_job.weather[0]",
            "google_project_iam_custom_role.weather_job_runner[0]",
            "google_cloud_run_v2_job_iam_member.airflow_run_weather[0]",
        } or address.startswith("google_logging_metric.soak["):
            after_state = deepcopy(item["change"]["after"])
            item["change"] = {
                "actions": ["no-op"],
                "before": deepcopy(after_state),
                "after": after_state,
            }
        changes.append(item)
    return {"resource_changes": changes}


def test_c2r_checker_accepts_happy_path_and_noop_alerts_and_c2_return_path() -> None:
    c2r_plan = _valid_c2r_plan()
    assert (
        check_plan_safety(
            c2r_plan,
            stage="c2r",
            notification_channel=ALLOWED_CHANNEL,
            ref="HEAD",
        )
        == []
    )
    # Also accept if the 3 alert policies were already created disabled (no-op).
    c2r_existing_alerts = deepcopy(c2r_plan)
    for item in c2r_existing_alerts["resource_changes"]:
        if item["address"].startswith("google_monitoring_alert_policy."):
            item["change"]["actions"] = ["no-op"]
    assert check_plan_safety(c2r_existing_alerts, stage="c2r", notification_channel=ALLOWED_CHANNEL, ref="HEAD") == []

    # Fail-before control: existing c1r stage rejects c2r rebuild plans.
    assert check_plan_safety(c2r_plan, stage="c1r", ref="HEAD")

    # Return path (c2r -> c2): new airflow & weather digests, temp AR writer deleted, alerts no-op OR create disabled.
    new_airflow = "us-central1-docker.pkg.dev/demo-project/dataforge-m5-m5token1/airflow@sha256:" + "11223344" * 8
    new_weather = "us-central1-docker.pkg.dev/demo-project/dataforge-m5-m5token1/weather@sha256:" + "55667788" * 8
    new_head = "e" * 40
    for alert_action in ("no-op", "create"):
        c2_return = _valid_c2_plan()
        for item in c2_return["resource_changes"]:
            addr = item["address"]
            if addr == "google_compute_instance.soak_airflow[0]":
                item["change"]["after"]["metadata"]["dataforge-airflow-image"] = new_airflow
                item["change"]["after"]["metadata"]["dataforge-head-sha"] = new_head
            elif addr == "google_cloud_run_v2_job.weather[0]":
                item["change"]["actions"] = ["update"]
                item["change"]["after"]["template"][0]["template"][0]["containers"][0]["image"] = new_weather
            elif addr.startswith("google_monitoring_alert_policy."):
                item["change"]["actions"] = [alert_action]
        assert (
            check_plan_safety(
                c2_return,
                stage="c2",
                airflow_digest=new_airflow,
                weather_digest=new_weather,
                notification_channel=ALLOWED_CHANNEL,
                compute_service_agent_member="serviceAccount:compute-agent-test",
                head_sha=new_head,
                ref="HEAD",
            )
            == []
        ), alert_action


@pytest.mark.parametrize(
    ("mutation", "mutate"),
    [
        (
            "delete weather custom role",
            lambda p: next(i for i in p["resource_changes"] if i["address"] == "google_project_iam_custom_role.weather_job_runner[0]")["change"].__setitem__("actions", ["delete"]),
        ),
        (
            "replace VM",
            lambda p: next(i for i in p["resource_changes"] if i["address"] == "google_compute_instance.soak_airflow[0]")["change"].__setitem__("actions", ["delete", "create"]),
        ),
        (
            "weather job image update action",
            lambda p: (
                next(i for i in p["resource_changes"] if i["address"] == "google_cloud_run_v2_job.weather[0]")["change"].__setitem__("actions", ["update"]),
                next(i for i in p["resource_changes"] if i["address"] == "google_cloud_run_v2_job.weather[0]")["change"]["after"]["template"][0]["template"][0]["containers"][0].__setitem__("image", WEATHER_IMAGE.replace("b1c2d3e4", "ffffffff")),
            ),
        ),
        (
            "weather job image drift even under no-op",
            lambda p: next(i for i in p["resource_changes"] if i["address"] == "google_cloud_run_v2_job.weather[0]")["change"]["after"]["template"][0]["template"][0]["containers"][0].__setitem__("image", WEATHER_IMAGE.replace("b1c2d3e4", "ffffffff")),
        ),
        (
            "enabled alert policy",
            lambda p: next(i for i in p["resource_changes"] if i["address"] == "google_monitoring_alert_policy.cost_warning[0]")["change"]["after"].__setitem__("enabled", True),
        ),
        (
            "alert missing global filter",
            lambda p: next(i for i in p["resource_changes"] if i["address"] == "google_monitoring_alert_policy.cost_warning[0]")["change"]["after"]["conditions"][0]["condition_threshold"][0].__setitem__("filter", 'metric.type="logging.googleapis.com/user/m5_m5token1_cost"'),
        ),
        (
            "schedule resource added",
            lambda p: p["resource_changes"].append(
                _change("google_compute_resource_policy.soak_window[0]", "google_compute_resource_policy", ["create"], {"name": "m5-m5token1-window"})
            ),
        ),
        (
            "budget resource added",
            lambda p: p["resource_changes"].append(
                _change("google_billing_budget.soak_forecast[0]", "google_billing_budget", ["create"], {"display_name": "m5-m5token1-budget"})
            ),
        ),
        (
            "VM attaches schedule policy",
            lambda p: next(i for i in p["resource_changes"] if i["address"] == "google_compute_instance.soak_airflow[0]")["change"]["after"].__setitem__("resource_policies", ["projects/demo-project/regions/us-central1/resourcePolicies/w"]),
        ),
        (
            "VM stays in runtime mode",
            lambda p: next(i for i in p["resource_changes"] if i["address"] == "google_compute_instance.soak_airflow[0]")["change"]["after"]["metadata"].__setitem__("dataforge-vm-mode", "runtime"),
        ),
        (
            "VM startup script is runtime script instead of build_images.sh",
            lambda p: next(i for i in p["resource_changes"] if i["address"] == "google_compute_instance.soak_airflow[0]")["change"]["after"]["metadata"].__setitem__("startup-script", "#!/usr/bin/env bash\necho wrong\n"),
        ),
        (
            "VM disallowed metadata change",
            lambda p: next(i for i in p["resource_changes"] if i["address"] == "google_compute_instance.soak_airflow[0]")["change"]["after"]["metadata"].__setitem__("enable-oslogin", "FALSE"),
        ),
        (
            "metrics updated instead of no-op",
            lambda p: next(i for i in p["resource_changes"] if i["address"] == 'google_logging_metric.soak["cost"]')["change"].__setitem__("actions", ["update"]),
        ),
    ],
)
def test_c2r_checker_rejects_unsafe_rebuild_mutations(
    mutation: str,
    mutate: Callable[[dict[str, Any]], Any],
) -> None:
    plan = _valid_c2r_plan()
    mutate(plan)
    assert check_plan_safety(plan, stage="c2r", notification_channel=ALLOWED_CHANNEL, ref="HEAD"), mutation


def _c2_weather_job_update_plan(
    *,
    token_overrides: dict[str, Any] | None = None,
    after_unknown: dict[str, Any] | None = None,
) -> dict[str, Any]:
    plan = _valid_c2_plan()
    job_item = next(item for item in plan["resource_changes"] if item["address"] == "google_cloud_run_v2_job.weather[0]")
    before_state = deepcopy(job_item["change"]["after"])
    before_state["run_execution_token"] = ""
    before_state["start_execution_token"] = ""
    after_state = deepcopy(before_state)
    if token_overrides:
        after_state.update(token_overrides)
    change: dict[str, Any] = {
        "actions": ["update"],
        "before": before_state,
        "after": after_state,
    }
    if after_unknown is not None:
        change["after_unknown"] = after_unknown
    job_item["change"] = change
    return plan


def test_c2_checker_accepts_empty_cloud_run_execution_tokens_on_update() -> None:
    plan = _c2_weather_job_update_plan()
    errors = check_plan_safety(
        plan,
        stage="c2",
        airflow_digest=AIRFLOW_IMAGE,
        weather_digest=WEATHER_IMAGE,
        notification_channel=ALLOWED_CHANNEL,
        compute_service_agent_member="serviceAccount:compute-agent-test",
        head_sha="a" * 40,
        ref="HEAD",
    )
    assert errors == []


@pytest.mark.parametrize("token_key", ["run_execution_token", "start_execution_token"])
@pytest.mark.parametrize("bad_value", ["start-now", " ", "\t", 0, False, [""]])
def test_c2_checker_rejects_nonempty_or_whitespace_cloud_run_execution_tokens(
    token_key: str,
    bad_value: str,
) -> None:
    plan = _c2_weather_job_update_plan(token_overrides={token_key: bad_value})
    errors = check_plan_safety(
        plan,
        stage="c2",
        airflow_digest=AIRFLOW_IMAGE,
        weather_digest=WEATHER_IMAGE,
        notification_channel=ALLOWED_CHANNEL,
        compute_service_agent_member="serviceAccount:compute-agent-test",
        head_sha="a" * 40,
        ref="HEAD",
    )
    assert any(f"must not set {token_key}" in error for error in errors), errors


@pytest.mark.parametrize("token_key", ["run_execution_token", "start_execution_token"])
def test_c2_checker_rejects_after_unknown_cloud_run_execution_token(token_key: str) -> None:
    plan = _c2_weather_job_update_plan(after_unknown={token_key: True})
    errors = check_plan_safety(
        plan,
        stage="c2",
        airflow_digest=AIRFLOW_IMAGE,
        weather_digest=WEATHER_IMAGE,
        notification_channel=ALLOWED_CHANNEL,
        compute_service_agent_member="serviceAccount:compute-agent-test",
        head_sha="a" * 40,
        ref="HEAD",
    )
    assert any(f"must not set {token_key}" in error for error in errors), errors


@pytest.mark.parametrize(
    ("mutation", "apply"),
    [
        (
            "dq_p1 alert stays disabled",
            _mutate_resource("google_monitoring_alert_policy.dq_p1[0]", ("enabled",), False),
        ),
        (
            "deadman alert stays disabled",
            _mutate_resource("google_monitoring_alert_policy.deadman[0]", ("enabled",), False),
        ),
        (
            "cost_warning alert stays disabled",
            _mutate_resource("google_monitoring_alert_policy.cost_warning[0]", ("enabled",), False),
        ),
        (
            "deadman PromQL wrong epochs",
            _mutate_resource(
                "google_monitoring_alert_policy.deadman[0]",
                ("conditions", 0, "condition_prometheus_query_language", 0, "query"),
                'absent_over_time(logging_googleapis_com:user_m5_m5token1_heartbeat{monitored_resource="global"}[4h]) and on() (hour(vector(time())) == 3 and minute(vector(time())) >= 5 and vector(time()) >= 1700000000 and vector(time()) < 1800000000)',
            ),
        ),
        (
            "schedule expiration 2027-06-01",
            _mutate_resource(
                "google_compute_resource_policy.soak_window[0]",
                ("instance_schedule_policy", 0, "expiration_time"),
                "2027-06-01T00:00:00Z",
            ),
        ),
        (
            "schedule start cron changed",
            _mutate_resource(
                "google_compute_resource_policy.soak_window[0]",
                ("instance_schedule_policy", 0, "vm_start_schedule", 0, "schedule"),
                "15 9 * * *",
            ),
        ),
        (
            "schedule stop cron 15 23 * * *",
            _mutate_resource(
                "google_compute_resource_policy.soak_window[0]",
                ("instance_schedule_policy", 0, "vm_stop_schedule", 0, "schedule"),
                "15 23 * * *",
            ),
        ),
        (
            "schedule timezone UTC",
            _mutate_resource(
                "google_compute_resource_policy.soak_window[0]",
                ("instance_schedule_policy", 0, "time_zone"),
                "UTC",
            ),
        ),
        (
            "schedule unattached from VM",
            _mutate_resource("google_compute_instance.soak_airflow[0]", ("resource_policies",), []),
        ),
        (
            "budget amount 25000",
            _mutate_resource(
                "google_billing_budget.soak_forecast[0]",
                ("amount", 0, "specified_amount", 0, "units"),
                "25000",
            ),
        ),
        (
            "budget currency EUR",
            _mutate_resource(
                "google_billing_budget.soak_forecast[0]",
                ("amount", 0, "specified_amount", 0, "currency_code"),
                "EUR",
            ),
        ),
        (
            "budget wrong thresholds",
            _mutate_resource(
                "google_billing_budget.soak_forecast[0]",
                ("threshold_rules",),
                [{"threshold_percent": 0.5}, {"threshold_percent": 1.0}],
            ),
        ),
        (
            "budget wrong notification channel",
            _mutate_resource(
                "google_billing_budget.soak_forecast[0]",
                ("all_updates_rule", 0, "monitoring_notification_channels"),
                ["projects/foreign/notificationChannels/999"],
            ),
        ),
        (
            "budget wrong project filter",
            _mutate_resource(
                "google_billing_budget.soak_forecast[0]",
                ("budget_filter", 0, "projects"),
                ["projects/999999999999"],
            ),
        ),
        (
            "VM start date in the past",
            _mutate_resource("google_compute_instance.soak_airflow[0]", ("metadata", "dataforge-soak-start-date"), "2026-12-01"),
        ),
        (
            "VM E timestamp mismatch",
            _mutate_resource("google_compute_instance.soak_airflow[0]", ("metadata", "soak-e-timestamp"), "2026-12-28T00:00:00Z"),
        ),
    ],
)
def test_stage_d_checker_rejects_content_mutations(
    mutation: str,
    apply: Callable[[dict[str, Any]], None],
) -> None:
    plan = _valid_d_plan(include_budget=True)
    apply(plan)
    assert _args(plan, stage="d"), mutation


@pytest.mark.parametrize(
    ("bad_t0", "plan_ts"),
    [
        ("2026-12-11T02:00:00Z", "2026-12-08T06:00:00Z"),
        ("2026-12-11T00:00:01Z", "2026-12-08T06:00:00Z"),
        ("2026-12-08T00:00:00Z", "2026-12-08T06:00:00Z"),
        ("2026-12-01T00:00:00Z", "2026-12-08T06:00:00Z"),
    ],
)
def test_stage_d_checker_rejects_non_midnight_or_non_future_t0(bad_t0: str, plan_ts: str) -> None:
    plan = _valid_d_plan(t0=bad_t0, plan_timestamp=plan_ts, include_budget=True)
    assert _args(plan, stage="d")
