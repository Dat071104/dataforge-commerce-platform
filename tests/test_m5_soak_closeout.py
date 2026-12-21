"""Offline safety tests for the M8.3 M5 soak closeout Terraform mode and plan checker."""

from __future__ import annotations

import json
import re
from copy import deepcopy
from pathlib import Path
from typing import Any

import pytest

from scripts import m5_check_plan_safety
from scripts.m5_check_plan_safety import check_plan_safety

ROOT = Path(__file__).resolve().parents[1]
SOAK_TF = ROOT / "cloud" / "terraform" / "soak"
T0 = "2026-12-10T00:00:00Z"
R = "2026-12-31T00:00:00Z"
LABELS = {
    "managed_by": "terraform",
    "phase": "m5",
    "project": "dataforge",
    "purpose": "soak",
    "synthetic": "true",
    "team": "dataforge",
    "ttl": "2026-12-31",
}

RETAINED_ADDRESSES: tuple[str, ...] = (
    'google_bigquery_dataset.soak["m_soak_raw"]',
    'google_bigquery_dataset.soak["m_soak_core"]',
    'google_bigquery_dataset.soak["m_soak_marts"]',
    'google_bigquery_dataset.soak["m_soak_dq"]',
    'google_bigquery_dataset.ci_pr["dbt_ci_pr_77"]',
    "google_storage_bucket.soak_data[0]",
    "google_compute_disk.soak_data[0]",
)

RETIRED_ADDRESSES: tuple[tuple[str, str], ...] = (
    ("google_artifact_registry_repository.soak[0]", "google_artifact_registry_repository"),
    (
        "google_artifact_registry_repository_iam_member.airflow_ar_reader[0]",
        "google_artifact_registry_repository_iam_member",
    ),
    (
        "google_artifact_registry_repository_iam_member.airflow_ar_temp_writer[0]",
        "google_artifact_registry_repository_iam_member",
    ),
    (
        'google_bigquery_dataset_iam_member.airflow_datasets["m_soak_raw"]',
        "google_bigquery_dataset_iam_member",
    ),
    (
        'google_bigquery_dataset_iam_member.airflow_datasets["m_soak_core"]',
        "google_bigquery_dataset_iam_member",
    ),
    (
        'google_bigquery_dataset_iam_member.airflow_datasets["m_soak_marts"]',
        "google_bigquery_dataset_iam_member",
    ),
    (
        'google_bigquery_dataset_iam_member.airflow_datasets["m_soak_dq"]',
        "google_bigquery_dataset_iam_member",
    ),
    (
        'google_bigquery_dataset_iam_member.weather_datasets["m_soak_raw"]',
        "google_bigquery_dataset_iam_member",
    ),
    (
        'google_bigquery_dataset_iam_member.weather_datasets["m_soak_dq"]',
        "google_bigquery_dataset_iam_member",
    ),
    (
        'google_bigquery_dataset_iam_member.ci_pr_datasets["dbt_ci_pr_77"]',
        "google_bigquery_dataset_iam_member",
    ),
    ("google_billing_budget.soak_forecast[0]", "google_billing_budget"),
    ("google_cloud_run_v2_job.weather[0]", "google_cloud_run_v2_job"),
    (
        "google_cloud_run_v2_job_iam_member.airflow_run_weather[0]",
        "google_cloud_run_v2_job_iam_member",
    ),
    ("google_compute_firewall.allow_iap[0]", "google_compute_firewall"),
    ("google_compute_firewall.deny_public_admin[0]", "google_compute_firewall"),
    ("google_compute_instance.soak_airflow[0]", "google_compute_instance"),
    (
        "google_compute_instance_iam_member.schedule_service_agent[0]",
        "google_compute_instance_iam_member",
    ),
    ("google_compute_network.soak[0]", "google_compute_network"),
    ("google_compute_resource_policy.soak_window[0]", "google_compute_resource_policy"),
    ("google_compute_router.soak[0]", "google_compute_router"),
    ("google_compute_router_nat.soak[0]", "google_compute_router_nat"),
    ("google_compute_subnetwork.soak[0]", "google_compute_subnetwork"),
    ('google_logging_metric.soak["dq_failure"]', "google_logging_metric"),
    ('google_logging_metric.soak["heartbeat"]', "google_logging_metric"),
    ('google_logging_metric.soak["cost"]', "google_logging_metric"),
    ("google_monitoring_alert_policy.dq_p1[0]", "google_monitoring_alert_policy"),
    ("google_monitoring_alert_policy.deadman[0]", "google_monitoring_alert_policy"),
    ("google_monitoring_alert_policy.cost_warning[0]", "google_monitoring_alert_policy"),
    ("google_monitoring_dashboard.soak_slo[0]", "google_monitoring_dashboard"),
    ("google_project_iam_custom_role.schedule_start_stop[0]", "google_project_iam_custom_role"),
    ("google_project_iam_custom_role.weather_job_runner[0]", "google_project_iam_custom_role"),
    ("google_project_iam_member.airflow_job_user[0]", "google_project_iam_member"),
    ("google_project_iam_member.weather_job_user[0]", "google_project_iam_member"),
    ("google_project_iam_member.airflow_log_writer[0]", "google_project_iam_member"),
    ("google_project_iam_member.weather_log_writer[0]", "google_project_iam_member"),
    ("google_project_iam_member.airflow_metric_writer[0]", "google_project_iam_member"),
    ("google_project_iam_member.weather_metric_writer[0]", "google_project_iam_member"),
    ('google_secret_manager_secret.soak["admin_password"]', "google_secret_manager_secret"),
    ('google_secret_manager_secret.soak["fernet"]', "google_secret_manager_secret"),
    ('google_secret_manager_secret.soak["metadata_db_password"]', "google_secret_manager_secret"),
    ('google_secret_manager_secret.soak["source_db_password"]', "google_secret_manager_secret"),
    (
        'google_secret_manager_secret_iam_member.airflow_accessor["admin_password"]',
        "google_secret_manager_secret_iam_member",
    ),
    (
        'google_secret_manager_secret_iam_member.airflow_accessor["fernet"]',
        "google_secret_manager_secret_iam_member",
    ),
    (
        'google_secret_manager_secret_iam_member.airflow_accessor["metadata_db_password"]',
        "google_secret_manager_secret_iam_member",
    ),
    (
        'google_secret_manager_secret_iam_member.airflow_accessor["source_db_password"]',
        "google_secret_manager_secret_iam_member",
    ),
    (
        'google_secret_manager_secret_version.soak["admin_password"]',
        "google_secret_manager_secret_version",
    ),
    (
        'google_secret_manager_secret_version.soak["fernet"]',
        "google_secret_manager_secret_version",
    ),
    (
        'google_secret_manager_secret_version.soak["metadata_db_password"]',
        "google_secret_manager_secret_version",
    ),
    (
        'google_secret_manager_secret_version.soak["source_db_password"]',
        "google_secret_manager_secret_version",
    ),
    ("google_service_account.airflow[0]", "google_service_account"),
    ("google_service_account.weather[0]", "google_service_account"),
    (
        "google_storage_bucket_iam_member.airflow_bucket_object_creator[0]",
        "google_storage_bucket_iam_member",
    ),
    (
        "google_storage_bucket_iam_member.airflow_bucket_object_viewer[0]",
        "google_storage_bucket_iam_member",
    ),
    (
        "google_storage_bucket_iam_member.weather_bucket_object_creator[0]",
        "google_storage_bucket_iam_member",
    ),
    (
        "google_storage_bucket_iam_member.weather_bucket_object_viewer[0]",
        "google_storage_bucket_iam_member",
    ),
)


def _change(
    address: str,
    res_type: str,
    actions: list[str],
    *,
    after: dict[str, Any] | None = None,
    before: dict[str, Any] | None = None,
) -> dict[str, Any]:
    return {
        "address": address,
        "type": res_type,
        "change": {"actions": actions, "before": before, "after": after},
    }


def _retained_noops() -> list[dict[str, Any]]:
    rows = [
        ('google_bigquery_dataset.soak["m_soak_raw"]', "google_bigquery_dataset", LABELS),
        ('google_bigquery_dataset.soak["m_soak_core"]', "google_bigquery_dataset", LABELS),
        ('google_bigquery_dataset.soak["m_soak_marts"]', "google_bigquery_dataset", LABELS),
        ('google_bigquery_dataset.soak["m_soak_dq"]', "google_bigquery_dataset", LABELS),
        (
            'google_bigquery_dataset.ci_pr["dbt_ci_pr_77"]',
            "google_bigquery_dataset",
            {**LABELS, "purpose": "ci-pr-scratch"},
        ),
        ("google_storage_bucket.soak_data[0]", "google_storage_bucket", LABELS),
        ("google_compute_disk.soak_data[0]", "google_compute_disk", LABELS),
    ]
    assert tuple(address for address, _, _ in rows) == RETAINED_ADDRESSES
    return [
        _change(address, res_type, ["no-op"], after={"labels": labels})
        for address, res_type, labels in rows
    ]


def _valid_closeout_plan(*, include_retired: bool = True) -> dict[str, Any]:
    changes = _retained_noops()
    if include_retired:
        changes.extend(
            _change(address, res_type, ["delete"], after=None)
            for address, res_type in RETIRED_ADDRESSES
        )
    return {
        "variables": {
            "enable_closeout": {"value": True},
            "t0_timestamp": {"value": T0},
            "r_timestamp": {"value": R},
            "closeout_destroy_soak_data_disk": {"value": False},
        },
        "resource_changes": changes,
    }


def _item(plan: dict[str, Any], address: str) -> dict[str, Any]:
    return next(row for row in plan["resource_changes"] if row["address"] == address)


def test_closeout_checker_accepts_valid_apply_and_no_changes_plan(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    first = _valid_closeout_plan()
    assert check_plan_safety(first, stage="closeout") == []
    assert check_plan_safety(_valid_closeout_plan(include_retired=False), stage="closeout") == []

    # Every enumerated retired address is in the closeout allowlist.
    plan = _valid_closeout_plan()
    assert len([row for row in plan["resource_changes"] if row["change"]["actions"] == ["delete"]]) == len(
        RETIRED_ADDRESSES
    )

    plan_path = tmp_path / "closeout_plan.json"
    plan_path.write_text(json.dumps(first), encoding="utf-8")
    assert m5_check_plan_safety.main([str(plan_path), "--stage", "closeout"]) == 0
    assert "PLAN_SAFETY_OK" in capsys.readouterr().out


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
    ),
)
@pytest.mark.parametrize(
    "hostile_actions",
    (
        ["delete"],
        ["delete", "create"],
        ["create", "delete"],
        ["forget"],
        ["removed"],
        ["update"],
        ["create"],
    ),
)
def test_closeout_checker_rejects_any_mutation_of_retained_resources(
    address: str, hostile_actions: list[str]
) -> None:
    plan = _valid_closeout_plan()
    _item(plan, address)["change"]["actions"] = hostile_actions
    errors = check_plan_safety(plan, stage="closeout")
    assert errors, (address, hostile_actions)
    assert any("retained" in err or "protected" in err or "must remain no-op" in err for err in errors)


def test_closeout_checker_rejects_unknown_dataset_and_allows_owner_approved_disk_only_with_flag() -> None:
    plan = _valid_closeout_plan()
    plan["resource_changes"].append(
        _change('google_bigquery_dataset.soak["m_soak_extra"]', "google_bigquery_dataset", ["delete"])
    )
    assert check_plan_safety(plan, stage="closeout")

    disk_plan = _valid_closeout_plan()
    disk_plan["variables"]["closeout_destroy_soak_data_disk"]["value"] = True
    _item(disk_plan, "google_compute_disk.soak_data[0]")["change"]["actions"] = ["delete"]
    assert check_plan_safety(disk_plan, stage="closeout")
    assert any(
        "--allow-data-disk-destroy" in err
        for err in check_plan_safety(disk_plan, stage="closeout")
    )
    assert check_plan_safety(disk_plan, stage="closeout", allow_data_disk_destroy=True) == []

    disk_plan["variables"]["closeout_destroy_soak_data_disk"]["value"] = False
    assert check_plan_safety(disk_plan, stage="closeout", allow_data_disk_destroy=True) == []

    replace_plan = _valid_closeout_plan()
    _item(replace_plan, "google_compute_disk.soak_data[0]")["change"]["actions"] = [
        "delete",
        "create",
    ]
    assert check_plan_safety(replace_plan, stage="closeout", allow_data_disk_destroy=True)


def test_closeout_checker_rejects_state_backend_shared_channels_w7_c3_and_metadata() -> None:
    cases = [
        (
            _change("google_storage_bucket.soak_state", "google_storage_bucket", ["delete"]),
            "state backend",
        ),
        (
            _change(
                "google_monitoring_notification_channel.c9_shared",
                "google_monitoring_notification_channel",
                ["delete"],
            ),
            "shared notification channel",
        ),
        (
            _change(
                "google_monitoring_notification_channel.c9_shared",
                "google_monitoring_notification_channel",
                ["update"],
                after={"display_name": "renamed"},
            ),
            "shared notification channel",
        ),
        (
            _change(
                "google_monitoring_alert_policy.w7_c3_shared",
                "google_monitoring_alert_policy",
                ["delete"],
            ),
            "shared/W7/C3 alert policy",
        ),
        (
            _change(
                "google_compute_project_metadata.project_ssh_keys",
                "google_compute_project_metadata",
                ["delete"],
            ),
            "project metadata",
        ),
        (
            _change(
                'google_project_service.soak["iam.googleapis.com"]',
                "google_project_service",
                ["delete"],
            ),
            "shared API",
        ),
    ]
    for extra, expected in cases:
        plan = _valid_closeout_plan()
        plan["resource_changes"].append(extra)
        errors = check_plan_safety(plan, stage="closeout")
        assert errors and any(expected in err for err in errors), (extra["address"], errors)


@pytest.mark.parametrize(
    "extra",
    (
        _change(
            "google_compute_instance.pose_external_vm",
            "google_compute_instance",
            ["delete"],
            after={"labels": {"team": "pose"}},
        ),
        _change(
            "google_compute_instance.external_vm",
            "google_compute_instance",
            ["delete"],
            after={"labels": {"team": "dataforge"}},
        ),
        _change(
            "google_storage_bucket.external_shared_bucket",
            "google_storage_bucket",
            ["delete"],
            after={"labels": {"team": "pose"}},
        ),
    ),
)
def test_closeout_checker_rejects_external_resources(extra: dict[str, Any]) -> None:
    plan = _valid_closeout_plan()
    plan["resource_changes"].append(extra)
    errors = check_plan_safety(plan, stage="closeout")
    assert errors and any("EXTERNAL/team=pose" in err for err in errors), errors


@pytest.mark.parametrize(
    ("extra", "expected"),
    (
        (
            _change("google_pubsub_topic.retained_w7", "google_pubsub_topic", ["delete"]),
            "outside the M5 closeout allowlist",
        ),
        (
            _change("google_compute_instance.soak_airflow[0]", "google_compute_instance", ["update"]),
            "must be explicitly deleted",
        ),
        (
            _change("google_compute_instance.soak_airflow[0]", "google_compute_instance", ["no-op"]),
            "must be explicitly deleted",
        ),
        (
            _change("google_compute_instance.soak_airflow[0]", "google_compute_instance", ["create"]),
            "must be explicitly deleted",
        ),
        (
            _change(
                "google_compute_instance.soak_airflow[0]",
                "google_compute_instance",
                ["delete", "create"],
            ),
            "must be explicitly deleted",
        ),
        (
            _change("google_compute_resource_policy.soak_window[0]", "google_compute_resource_policy", ["create"]),
            "must be explicitly deleted",
        ),
    ),
)
def test_closeout_checker_rejects_create_update_replace_or_unknown_changes(
    extra: dict[str, Any], expected: str
) -> None:
    plan = _valid_closeout_plan()
    matching = [row for row in plan["resource_changes"] if row["address"] == extra["address"]]
    if matching:
        matching[0].clear()
        matching[0].update(extra)
    else:
        plan["resource_changes"].append(extra)
    errors = check_plan_safety(plan, stage="closeout")
    assert errors and any(expected in err for err in errors), errors


def test_closeout_checker_rejects_empty_plan_forget_reason_and_bad_variables() -> None:
    assert check_plan_safety({"resource_changes": []}, stage="closeout")
    plan = _valid_closeout_plan()
    plan["resource_changes"][-1]["action_reason"] = "forget"
    assert any(
        "state removal/forget" in err for err in check_plan_safety(plan, stage="closeout")
    )

    for variables, needle in (
        ({"enable_closeout": {"value": False}, "t0_timestamp": {"value": T0}, "r_timestamp": {"value": R}}, "enable_closeout=true"),
        ({"enable_closeout": {"value": True}, "t0_timestamp": {"value": T0}, "r_timestamp": {"value": "2027-01-01T00:00:00Z"}}, "r_timestamp"),
        ({"enable_closeout": {"value": True}, "t0_timestamp": {"value": "2026-12-11T00:00:00Z"}, "r_timestamp": {"value": R}}, "t0_timestamp"),
    ):
        bad = _valid_closeout_plan()
        bad["variables"] = variables
        errors = check_plan_safety(bad, stage="closeout")
        assert any(needle in err for err in errors), (variables, errors)


def test_closeout_checker_requires_all_seven_retained_noops() -> None:
    plan = _valid_closeout_plan()
    plan["resource_changes"] = [
        row for row in plan["resource_changes"] if row["change"]["actions"] != ["no-op"]
    ]
    assert len(plan["resource_changes"]) == len(RETIRED_ADDRESSES)
    errors = check_plan_safety(plan, stage="closeout")
    missing = [err for err in errors if "the address is missing from resource_changes" in err]
    assert len(missing) == len(RETAINED_ADDRESSES), errors
    for address in RETAINED_ADDRESSES:
        assert any(address in err for err in missing), address


@pytest.mark.parametrize("address", RETAINED_ADDRESSES)
def test_closeout_checker_rejects_a_dropped_retained_noop(address: str) -> None:
    plan = _valid_closeout_plan()
    plan["resource_changes"] = [
        row for row in plan["resource_changes"] if row["address"] != address
    ]
    errors = check_plan_safety(plan, stage="closeout")
    assert any(
        address in err and "the address is missing from resource_changes" in err
        for err in errors
    ), errors


@pytest.mark.parametrize("address", RETAINED_ADDRESSES)
def test_closeout_checker_rejects_duplicate_retained_entries(address: str) -> None:
    plan = _valid_closeout_plan()
    plan["resource_changes"].append(deepcopy(_item(plan, address)))
    errors = check_plan_safety(plan, stage="closeout")
    assert any(address in err and "expected exactly once" in err for err in errors), errors


@pytest.mark.parametrize(
    ("mutate", "needle"),
    (
        (lambda plan: plan.pop("variables"), "root 'variables' mapping"),
        (lambda plan: plan.__setitem__("variables", {}), "missing required intent variable(s)"),
        (lambda plan: plan.__setitem__("variables", []), "root 'variables' mapping"),
        (
            lambda plan: plan["variables"].pop("enable_closeout"),
            "missing required intent variable(s): ['enable_closeout']",
        ),
        (
            lambda plan: plan["variables"].pop("t0_timestamp"),
            "missing required intent variable(s): ['t0_timestamp']",
        ),
        (
            lambda plan: plan["variables"].pop("r_timestamp"),
            "missing required intent variable(s): ['r_timestamp']",
        ),
        (
            lambda plan: plan["variables"].pop("closeout_destroy_soak_data_disk"),
            "missing required intent variable(s): ['closeout_destroy_soak_data_disk']",
        ),
        (
            lambda plan: plan["variables"].__setitem__("enable_closeout", {"value": "true"}),
            "variables.enable_closeout=true",
        ),
        (
            lambda plan: plan["variables"].__setitem__(
                "closeout_destroy_soak_data_disk", {"value": "false"}
            ),
            "closeout_destroy_soak_data_disk must be a boolean",
        ),
    ),
)
def test_closeout_checker_requires_complete_intent_variables(
    mutate: Any, needle: str
) -> None:
    plan = _valid_closeout_plan()
    mutate(plan)
    errors = check_plan_safety(plan, stage="closeout")
    assert any(needle in err for err in errors), (needle, errors)


@pytest.mark.parametrize("address", RETAINED_ADDRESSES)
def test_closeout_checker_requires_retained_label_contract(address: str) -> None:
    for after, needle in (
        ({}, "must include after.labels"),
        ({"labels": None}, "must include after.labels"),
        ({"labels": {"ttl": "2026-12-31"}}, "labels.team must remain dataforge"),
        ({"labels": {"team": "dataforge", "ttl": "2027-01-01"}}, "labels.ttl must remain 2026-12-31"),
        ({"labels": {"team": "dataforge"}}, "labels.ttl must remain 2026-12-31"),
    ):
        plan = _valid_closeout_plan()
        _item(plan, address)["change"]["after"] = after
        errors = check_plan_safety(plan, stage="closeout")
        assert any(address in err and needle in err for err in errors), (address, after, errors)


def test_closeout_terraform_retained_fences_and_static_example() -> None:
    main_tf = (SOAK_TF / "main.tf").read_text(encoding="utf-8")
    variables_tf = (SOAK_TF / "variables.tf").read_text(encoding="utf-8")
    datasets_tf = (SOAK_TF / "datasets.tf").read_text(encoding="utf-8")
    network_tf = (SOAK_TF / "network_vm.tf").read_text(encoding="utf-8")
    storage_tf = (SOAK_TF / "storage.tf").read_text(encoding="utf-8")

    for fragment in (
        "foundation_active          = var.enable_foundation && !var.enable_closeout",
        "iam_active                 = var.enable_iam && !var.enable_closeout",
        "weather_job_active         = var.enable_weather_job && !var.enable_closeout",
        "secret_versions_active     = var.enable_secret_versions && !var.enable_closeout",
        "vm_active                  = var.enable_vm && !var.enable_closeout",
        "schedule_active            = var.enable_schedule && !var.enable_closeout",
        "monitoring_active          = var.enable_monitoring && !var.enable_closeout",
        "budget_active              = var.enable_budget && !var.enable_closeout",
        "apis_active                = var.enable_apis && !var.enable_closeout",
        "retained_containers_active = var.enable_foundation || var.enable_closeout",
        "data_disk_active           = var.enable_closeout ? !var.closeout_destroy_soak_data_disk : var.enable_vm",
    ):
        assert fragment in main_tf
    assert "local.apis_active ? local.soak_apis" in main_tf
    assert "local.retained_containers_active ? local.soak_datasets" in datasets_tf
    assert "local.retained_containers_active ? toset(var.ci_pr_dataset_ids)" in datasets_tf
    assert "local.retained_containers_active ? 1 : 0" in storage_tf
    assert "local.foundation_active ? 1 : 0" in storage_tf
    assert "count   = local.data_disk_active ? 1 : 0" in network_tf
    data_disk_start = network_tf.index('resource "google_compute_disk" "soak_data"')
    data_disk_block = network_tf[data_disk_start : network_tf.index("depends_on", data_disk_start)]
    assert "prevent_destroy = true" in data_disk_block
    assert "count   = local.data_disk_active ? 1 : 0" in data_disk_block

    closeout_var = re.search(r'variable "enable_closeout"\s*\{(.*?)\n\}', variables_tf, re.S)
    disk_var = re.search(
        r'variable "closeout_destroy_soak_data_disk"\s*\{(.*?)\n\}', variables_tf, re.S
    )
    assert closeout_var and "default     = false" in closeout_var.group(1)
    assert disk_var
    assert "default     = false" in disk_var.group(1)
    assert "!var.closeout_destroy_soak_data_disk || var.enable_closeout" in disk_var.group(1)

    # Resource counts/for_each gates must not use legacy enable_* variables after the closeout fence.
    legacy_gate_vars = (
        r"var\.enable_(?:apis|foundation|iam|weather_job|secret_versions|vm|schedule|"
        r"monitoring|budget)\b"
    )
    for path in SOAK_TF.glob("*.tf"):
        if path.name in {"main.tf", "variables.tf", "outputs.tf", "versions.tf"}:
            continue
        text = path.read_text(encoding="utf-8")
        assert re.search(legacy_gate_vars, text) is None, path.name

    example = (SOAK_TF / "closeout.tfvars.example").read_text(encoding="utf-8")
    assert 'enable_closeout                 = true' in example
    assert 'closeout_destroy_soak_data_disk = false' in example
    assert 't0_timestamp = "2026-12-10T00:00:00Z"' in example
    assert 'e_timestamp  = "2026-12-24T00:00:00Z"' in example
    assert 'r_timestamp  = "2026-12-31T00:00:00Z"' in example
    assert 'ci_pr_dataset_ids = ["dbt_ci_pr_77"]' in example
    for flag in (
        "enable_apis",
        "enable_foundation",
        "enable_secret_versions",
        "enable_iam",
        "temporary_ar_writer_enabled",
        "enable_weather_job",
        "enable_vm",
        "enable_schedule",
        "enable_monitoring",
        "enable_alert_policies",
        "enable_budget",
        "airflow_dag_enabled",
    ):
        assert re.search(rf"^{flag}\s*=\s*false$", example, re.M), flag

    # Regular example stays opt-out of closeout.
    regular = (SOAK_TF / "terraform.tfvars.example").read_text(encoding="utf-8")
    assert "enable_closeout" in regular and "closeout_destroy_soak_data_disk" in regular

    # Closeout switch cannot accidentally flip normal data-disk protection.
    assert "lifecycle {\n    prevent_destroy = true\n  }" in network_tf
    untouched = _valid_closeout_plan()
    assert check_plan_safety(deepcopy(untouched), stage="closeout") == []
