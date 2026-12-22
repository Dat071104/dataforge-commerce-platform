"""Offline tests for the DataForge v1.1 Dataproc Spark skew benchmark package."""

from __future__ import annotations

import copy
import json
import re
import shutil
import subprocess
import sys
from pathlib import Path
from typing import Any, Callable

import pytest

from labs.dataproc_skew_v11 import (
    benchmark_skew,
    finops_cost,
    metrics_collector,
    report_renderer,
)
from scripts.v11_check_dataproc_plan import (
    PlanFormatError,
    check_plan_safety,
    evaluate_plan,
)

REPO_ROOT = Path(__file__).resolve().parents[1]
TF_DIR = REPO_ROOT / "cloud" / "terraform" / "dataproc_bench"
SCRIPT_DIR = REPO_ROOT / "scripts"
LAB_DIR = REPO_ROOT / "labs" / "dataproc_skew_v11"
DOC_PATH = REPO_ROOT / "docs" / "perf" / "dataproc_distributed_spark_v11.md"
TEST_PATH = Path(__file__).resolve()

PROJECT_ID = "demo-project"
SA_ID = "dataforge-v11-dataproc-sa"


def _sa_email(account_id: str) -> str:
    # Built by concatenation so committed test source never contains a literal email.
    return account_id + "@" + PROJECT_ID + ".iam.gserviceaccount.com"


SA_EMAIL = _sa_email(SA_ID)
BUCKET_NAME = PROJECT_ID + "-df-v11-dataproc-bench"
CLUSTER_NAME = "dataforge-v11-skew-bench"
LABELS = {
    "team": "dataforge",
    "phase": "v11",
    "purpose": "dataproc-skew-bench",
    "managed_by": "terraform",
}
HEX64_A = "a1b2c3d4" * 8
HEX64_B = "0f1e2d3c" * 8


# ---------------------------------------------------------------------------
# Synthetic Terraform plan fixtures (mirroring `terraform show -json` shape)
# ---------------------------------------------------------------------------


def _cluster_after_unknown() -> dict[str, Any]:
    return {
        "id": True,
        "cluster_config": [
            {
                "gce_cluster_config": [
                    {
                        "instance_names": True,
                        "service_account": True,
                        "service_account_scopes": True,
                    }
                ],
                "master_config": [{"instance_names": True}],
                "worker_config": [{"instance_names": True}],
                "lifecycle_config": [
                    {
                        "auto_delete_time": True,
                        "auto_stop_time": True,
                        "idle_start_time": True,
                        "idle_stop_ttl": True,
                    }
                ],
            }
        ],
    }


def _valid_plan() -> dict[str, Any]:
    labels_with_provisioned = dict(LABELS)
    labels_with_provisioned["goog-terraform-provisioned"] = "true"
    bucket_after = {
        "project": PROJECT_ID,
        "name": BUCKET_NAME,
        "location": "us-central1",
        "storage_class": "STANDARD",
        "uniform_bucket_level_access": True,
        "public_access_prevention": "enforced",
        "force_destroy": True,
        "labels": dict(LABELS),
        "effective_labels": dict(labels_with_provisioned),
        "terraform_labels": dict(labels_with_provisioned),
        "soft_delete_policy": [{"retention_duration_seconds": 0}],
        "lifecycle_rule": [
            {"condition": [{"age": 7}], "action": [{"type": "Delete"}]}
        ],
    }
    cluster_after = {
        "project": PROJECT_ID,
        "name": CLUSTER_NAME,
        "region": "us-central1",
        "labels": dict(LABELS),
        "graceful_decommission_timeout": "3600s",
        "cluster_config": [
            {
                "staging_bucket": BUCKET_NAME,
                "gce_cluster_config": [
                    {
                        "zone": "us-central1-a",
                        "service_account": None,
                        "service_account_scopes": [
                            "https://www.googleapis.com/auth/cloud-platform"
                        ],
                        "internal_ip_only": False,
                        "tags": ["dataforge-v11-dataproc-bench"],
                        "metadata": {
                            "enable-oslogin": "TRUE",
                            "block-project-ssh-keys": "TRUE",
                        },
                        "shielded_instance_config": [
                            {
                                "enable_secure_boot": True,
                                "enable_vtpm": True,
                                "enable_integrity_monitoring": True,
                            }
                        ],
                    }
                ],
                "software_config": [
                    {
                        "image_version": "2.2-debian12",
                        "override_properties": {
                            "dataproc:dataproc.logging.stackdriver.enable": "true",
                            "dataproc:dataproc.monitoring.stackdriver.enable": "true",
                        },
                    }
                ],
                "master_config": [
                    {
                        "num_instances": 1,
                        "machine_type": "n2-standard-4",
                        "disk_config": [
                            {
                                "boot_disk_type": "pd-standard",
                                "boot_disk_size_gb": 50,
                            }
                        ],
                    }
                ],
                "worker_config": [
                    {
                        "num_instances": 2,
                        "machine_type": "n2-standard-4",
                        "disk_config": [
                            {
                                "boot_disk_type": "pd-standard",
                                "boot_disk_size_gb": 50,
                            }
                        ],
                    }
                ],
                "lifecycle_config": [
                    {
                        "idle_delete_ttl": "1800s",
                        "auto_delete_time": None,
                    }
                ],
            }
        ],
    }
    return {
        "format_version": "1.2",
        "terraform_version": "1.17.1",
        "timestamp": "2026-12-22T00:00:00Z",
        "variables": {
            "project_id": {"value": PROJECT_ID},
            "idle_delete_ttl": {"value": "1800s"},
            "auto_delete_ttl": {"value": "7200s"},
        },
        "planned_values": {
            "outputs": {
                "idle_delete_ttl": {"value": "1800s"},
                "auto_delete_ttl": {"value": "7200s"},
                "staging_bucket": {"value": BUCKET_NAME},
                "cluster_name": {"value": CLUSTER_NAME},
            }
        },
        "output_changes": {
            "idle_delete_ttl": {"actions": ["create"], "after": "1800s"},
            "auto_delete_ttl": {"actions": ["create"], "after": "7200s"},
        },
        "configuration": {
            "root_module": {
                "resources": [
                    {
                        "address": "google_storage_bucket_iam_member.dataproc_bucket_object_admin",
                        "expressions": {
                            "bucket": {
                                "references": [
                                    "google_storage_bucket.staging.name",
                                    "google_storage_bucket.staging",
                                ]
                            },
                            "member": {
                                "references": [
                                    "google_service_account.dataproc_worker.email",
                                    "google_service_account.dataproc_worker",
                                ]
                            },
                        },
                    },
                    {
                        "address": "google_project_iam_member.dataproc_worker",
                        "expressions": {
                            "member": {
                                "references": [
                                    "google_service_account.dataproc_worker.email",
                                    "google_service_account.dataproc_worker",
                                ]
                            }
                        },
                    },
                    {
                        "address": "google_dataproc_cluster.skew_bench",
                        "expressions": {
                            "cluster_config": [
                                {
                                    "gce_cluster_config": [
                                        {
                                            "service_account": {
                                                "references": [
                                                    "google_service_account.dataproc_worker.email",
                                                    "google_service_account.dataproc_worker",
                                                ]
                                            }
                                        }
                                    ]
                                }
                            ]
                        },
                    },
                ]
            }
        },
        "resource_changes": [
            {
                "address": "google_service_account.dataproc_worker",
                "mode": "managed",
                "type": "google_service_account",
                "name": "dataproc_worker",
                "change": {
                    "actions": ["create"],
                    "before": None,
                    "after": {
                        "project": PROJECT_ID,
                        "account_id": SA_ID,
                        "display_name": "DataForge v1.1 Dataproc skew benchmark worker",
                        "description": (
                            "Least-privilege ephemeral worker identity for the isolated "
                            "v1.1 Dataproc skew benchmark cluster."
                        ),
                        "email": None,
                    },
                    "after_unknown": {"email": True, "id": True, "member": True},
                },
            },
            {
                "address": "google_storage_bucket.staging",
                "mode": "managed",
                "type": "google_storage_bucket",
                "name": "staging",
                "change": {
                    "actions": ["create"],
                    "before": None,
                    "after": bucket_after,
                    "after_unknown": {"id": True, "self_link": True, "url": True},
                },
            },
            {
                "address": "google_storage_bucket_iam_member.dataproc_bucket_object_admin",
                "mode": "managed",
                "type": "google_storage_bucket_iam_member",
                "name": "dataproc_bucket_object_admin",
                "change": {
                    "actions": ["create"],
                    "before": None,
                    "after": {
                        "bucket": BUCKET_NAME,
                        "role": "roles/storage.objectAdmin",
                        "member": None,
                        "condition": None,
                    },
                    "after_unknown": {"etag": True, "member": True},
                },
            },
            {
                "address": "google_project_iam_member.dataproc_worker",
                "mode": "managed",
                "type": "google_project_iam_member",
                "name": "dataproc_worker",
                "change": {
                    "actions": ["create"],
                    "before": None,
                    "after": {
                        "project": PROJECT_ID,
                        "role": "roles/dataproc.worker",
                        "member": None,
                        "condition": None,
                    },
                    "after_unknown": {"etag": True, "member": True},
                },
            },
            {
                "address": "google_dataproc_cluster.skew_bench",
                "mode": "managed",
                "type": "google_dataproc_cluster",
                "name": "skew_bench",
                "change": {
                    "actions": ["create"],
                    "before": None,
                    "after": cluster_after,
                    "after_unknown": _cluster_after_unknown(),
                },
            },
        ],
    }


def _find_change(plan: dict[str, Any], address: str) -> dict[str, Any]:
    for change in plan["resource_changes"]:
        if change["address"] == address:
            return change
    raise AssertionError(f"missing fixture resource {address}")


def _cluster(plan: dict[str, Any]) -> dict[str, Any]:
    return _find_change(plan, "google_dataproc_cluster.skew_bench")["change"]["after"][
        "cluster_config"
    ][0]


def _cluster_record(plan: dict[str, Any]) -> dict[str, Any]:
    return _find_change(plan, "google_dataproc_cluster.skew_bench")["change"]


def _bucket(plan: dict[str, Any]) -> dict[str, Any]:
    return _find_change(plan, "google_storage_bucket.staging")["change"]["after"]


def _assert_rejected(
    mutator: Callable[[dict[str, Any]], None], expected_fragment: str
) -> None:
    plan = _valid_plan()
    mutator(plan)
    errors = check_plan_safety(plan)
    assert errors, f"hostile mutation was accepted unexpectedly ({expected_fragment})"
    combined = " | ".join(errors).lower()
    assert expected_fragment.lower() in combined, combined


def _remove_lifecycle(plan: dict[str, Any]) -> None:
    _cluster(plan).pop("lifecycle_config")


def _idle_ttl_over(plan: dict[str, Any]) -> None:
    _cluster(plan)["lifecycle_config"][0]["idle_delete_ttl"] = "7200s"


def _auto_time_far_future(plan: dict[str, Any]) -> None:
    _cluster(plan)["lifecycle_config"][0]["auto_delete_time"] = "2026-12-22T04:00:00Z"


def _explicit_auto_ttl_over(plan: dict[str, Any]) -> None:
    _cluster(plan)["lifecycle_config"][0]["auto_delete_ttl"] = "9000s"


def _dual_ttl_far_future_auto_time(plan: dict[str, Any]) -> None:
    lifecycle = _cluster(plan)["lifecycle_config"][0]
    lifecycle["auto_delete_ttl"] = "7200s"
    lifecycle["auto_delete_time"] = "2027-01-01T00:00:00Z"


def _ttl_without_auto_delete_time(plan: dict[str, Any]) -> None:
    lifecycle = _cluster(plan)["lifecycle_config"][0]
    lifecycle["auto_delete_ttl"] = "7200s"
    lifecycle["auto_delete_time"] = None
    lifecycle_unknown = _cluster_record(plan)["after_unknown"]["cluster_config"][0][
        "lifecycle_config"
    ][0]
    lifecycle_unknown.pop("auto_delete_time", None)


def _auto_time_invalid_string(plan: dict[str, Any]) -> None:
    _cluster(plan)["lifecycle_config"][0]["auto_delete_time"] = "not-a-timestamp"


def _auto_time_less_than_idle(plan: dict[str, Any]) -> None:
    _cluster(plan)["lifecycle_config"][0]["auto_delete_time"] = "2026-12-22T00:01:00Z"


def _explicit_auto_ttl_less_than_idle(plan: dict[str, Any]) -> None:
    _cluster(plan)["lifecycle_config"][0]["auto_delete_ttl"] = "600s"


def _budget_less_than_idle(plan: dict[str, Any]) -> None:
    plan["planned_values"]["outputs"]["auto_delete_ttl"]["value"] = "600s"
    plan["output_changes"]["auto_delete_ttl"]["after"] = "600s"
    plan["variables"]["auto_delete_ttl"]["value"] = "600s"


def _budget_output_over(plan: dict[str, Any]) -> None:
    plan["planned_values"]["outputs"]["auto_delete_ttl"]["value"] = "9000s"
    plan["output_changes"]["auto_delete_ttl"]["after"] = "9000s"
    plan["variables"]["auto_delete_ttl"]["value"] = "9000s"


def _budget_removed(plan: dict[str, Any]) -> None:
    plan["planned_values"]["outputs"].pop("auto_delete_ttl")
    plan["output_changes"].pop("auto_delete_ttl")
    plan["variables"].pop("auto_delete_ttl")


def _auto_time_unknown_marker_removed(plan: dict[str, Any]) -> None:
    record = _cluster_record(plan)
    record["after"]
    lifecycle_unknown = record["after_unknown"]["cluster_config"][0]["lifecycle_config"][0]
    lifecycle_unknown.pop("auto_delete_time")


def _missing_label(plan: dict[str, Any]) -> None:
    _cluster_record(plan)["after"]["labels"].pop("phase")


def _wrong_label(plan: dict[str, Any]) -> None:
    _cluster_record(plan)["after"]["labels"]["team"] = "other-team"


def _workers_over_total_cap(plan: dict[str, Any]) -> None:
    cluster = _cluster(plan)
    cluster["worker_config"][0]["num_instances"] = 4
    cluster["preemptible_worker_config"] = [
        {
            "num_instances": 4,
            "preemptibility": "SPOT",
            "disk_config": [{"boot_disk_type": "pd-standard", "boot_disk_size_gb": 50}],
        }
    ]


def _primary_workers_over(plan: dict[str, Any]) -> None:
    _cluster(plan)["worker_config"][0]["num_instances"] = 5


def _spot_workers_over(plan: dict[str, Any]) -> None:
    cluster = _cluster(plan)
    cluster["worker_config"][0]["num_instances"] = 1
    cluster["preemptible_worker_config"] = [{"num_instances": 5, "preemptibility": "SPOT"}]


def _preemptible_not_spot(plan: dict[str, Any]) -> None:
    _cluster(plan)["preemptible_worker_config"] = [
        {"num_instances": 1, "preemptibility": "PREEMPTIBLE"}
    ]


def _disallowed_machine(plan: dict[str, Any]) -> None:
    _cluster(plan)["worker_config"][0]["machine_type"] = "n2-standard-8"


def _disallowed_master_machine(plan: dict[str, Any]) -> None:
    _cluster(plan)["master_config"][0]["machine_type"] = "e2-micro"


def _wrong_image(plan: dict[str, Any]) -> None:
    _cluster(plan)["software_config"][0]["image_version"] = "2.2-debian11"


def _missing_shielded(plan: dict[str, Any]) -> None:
    _cluster(plan)["gce_cluster_config"][0].pop("shielded_instance_config")


def _oslogin_disabled(plan: dict[str, Any]) -> None:
    _cluster(plan)["gce_cluster_config"][0]["metadata"]["enable-oslogin"] = "FALSE"


def _missing_logging(plan: dict[str, Any]) -> None:
    _cluster(plan)["software_config"][0]["override_properties"].pop(
        "dataproc:dataproc.logging.stackdriver.enable"
    )


def _project_role_editor(plan: dict[str, Any]) -> None:
    _find_change(plan, "google_project_iam_member.dataproc_worker")["change"]["after"][
        "role"
    ] = "roles/editor"


def _project_role_owner(plan: dict[str, Any]) -> None:
    _find_change(plan, "google_project_iam_member.dataproc_worker")["change"]["after"][
        "role"
    ] = "roles/owner"


def _bucket_role_storage_admin(plan: dict[str, Any]) -> None:
    _find_change(plan, "google_storage_bucket_iam_member.dataproc_bucket_object_admin")[
        "change"
    ]["after"]["role"] = "roles/storage.admin"


def _wrong_iam_member(plan: dict[str, Any]) -> None:
    change = _find_change(plan, "google_project_iam_member.dataproc_worker")["change"]
    change["after"]["member"] = "serviceAccount:" + _sa_email("other-sa")
    change["after_unknown"].pop("member")


def _bucket_iam_wrong_bucket(plan: dict[str, Any]) -> None:
    _find_change(plan, "google_storage_bucket_iam_member.dataproc_bucket_object_admin")[
        "change"
    ]["after"]["bucket"] = "other-bucket"


def _bucket_missing_lifecycle(plan: dict[str, Any]) -> None:
    _bucket(plan)["lifecycle_rule"] = []


def _bucket_lifecycle_age_30(plan: dict[str, Any]) -> None:
    _bucket(plan)["lifecycle_rule"][0]["condition"][0]["age"] = 30


def _bucket_lifecycle_not_delete(plan: dict[str, Any]) -> None:
    _bucket(plan)["lifecycle_rule"][0]["action"][0]["type"] = "SetStorageClass"


def _bucket_uniform_false(plan: dict[str, Any]) -> None:
    _bucket(plan)["uniform_bucket_level_access"] = False


def _bucket_force_destroy_false(plan: dict[str, Any]) -> None:
    _bucket(plan)["force_destroy"] = False


def _bucket_public_access(plan: dict[str, Any]) -> None:
    _bucket(plan)["public_access_prevention"] = "inherited"


def _bucket_pap_missing(plan: dict[str, Any]) -> None:
    _bucket(plan).pop("public_access_prevention")


def _bucket_pap_none_without_unknown(plan: dict[str, Any]) -> None:
    _bucket(plan)["public_access_prevention"] = None


def _cluster_region_europe(plan: dict[str, Any]) -> None:
    _cluster_record(plan)["after"]["region"] = "europe-west1"
    _cluster(plan)["gce_cluster_config"][0]["zone"] = "europe-west1-b"


def _cluster_zone_wrong_region(plan: dict[str, Any]) -> None:
    _cluster(plan)["gce_cluster_config"][0]["zone"] = "europe-west1-b"


def _staging_bucket_external(plan: dict[str, Any]) -> None:
    _cluster(plan)["staging_bucket"] = "victim-other-bucket"


def _staging_bucket_none_without_unknown(plan: dict[str, Any]) -> None:
    _cluster(plan)["staging_bucket"] = None


def _master_disk_size_over(plan: dict[str, Any]) -> None:
    _cluster(plan)["master_config"][0]["disk_config"][0]["boot_disk_size_gb"] = 2000


def _master_disk_type_ssd(plan: dict[str, Any]) -> None:
    _cluster(plan)["master_config"][0]["disk_config"][0]["boot_disk_type"] = "pd-ssd"


def _worker_disk_size_under(plan: dict[str, Any]) -> None:
    _cluster(plan)["worker_config"][0]["disk_config"][0]["boot_disk_size_gb"] = 49


def _worker_disk_type_ssd(plan: dict[str, Any]) -> None:
    _cluster(plan)["worker_config"][0]["disk_config"][0]["boot_disk_type"] = "pd-ssd"


def _worker_disk_missing(plan: dict[str, Any]) -> None:
    _cluster(plan)["worker_config"][0].pop("disk_config")


def _bucket_project_other(plan: dict[str, Any]) -> None:
    _bucket(plan)["project"] = "other-project"


def _bucket_name_other_project_prefix(plan: dict[str, Any]) -> None:
    _bucket(plan)["name"] = "evilproj-df-v11-dataproc-bench"


def _project_iam_project_missing(plan: dict[str, Any]) -> None:
    _find_change(plan, "google_project_iam_member.dataproc_worker")["change"][
        "after"
    ].pop("project")


def _project_iam_project_other(plan: dict[str, Any]) -> None:
    _find_change(plan, "google_project_iam_member.dataproc_worker")["change"][
        "after"
    ]["project"] = "other-project"


def _cluster_project_missing(plan: dict[str, Any]) -> None:
    _cluster_record(plan)["after"].pop("project")


def _cluster_project_other(plan: dict[str, Any]) -> None:
    _cluster_record(plan)["after"]["project"] = "other-project"


def _sa_project_missing(plan: dict[str, Any]) -> None:
    _find_change(plan, "google_service_account.dataproc_worker")["change"][
        "after"
    ].pop("project")


def _variables_removed(plan: dict[str, Any]) -> None:
    plan.pop("variables")


def _variables_empty(plan: dict[str, Any]) -> None:
    plan["variables"] = {}


def _non_mapping_resource_change(plan: dict[str, Any]) -> None:
    plan["resource_changes"].append("google_bigquery_dataset.evil")


def _forbidden_in_planned_values(plan: dict[str, Any]) -> None:
    plan["planned_values"]["outputs"]["evil"] = {"value": "m5soak"}


def _forbidden_in_configuration(plan: dict[str, Any]) -> None:
    plan["configuration"]["root_module"]["resources"][0]["expressions"]["bucket"][
        "references"
    ].append("google_storage_bucket.m5soak")


def _destructive_action(plan: dict[str, Any]) -> None:
    _cluster_record(plan)["actions"] = ["delete"]


def _soak_resource(plan: dict[str, Any]) -> None:
    plan["resource_changes"].append(
        {
            "address": "google_compute_instance.soak_airflow",
            "mode": "managed",
            "type": "google_compute_instance",
            "name": "soak_airflow",
            "change": {
                "actions": ["create"],
                "before": None,
                "after": {"name": "dataforge-m5-soak"},
                "after_unknown": {},
            },
        }
    )


def _pose_label(plan: dict[str, Any]) -> None:
    _cluster_record(plan)["after"]["labels"]["team"] = "pose"


def _week9_resource(plan: dict[str, Any]) -> None:
    bucket = copy.deepcopy(_bucket(plan))
    bucket["name"] = PROJECT_ID + "-week9-data"
    plan["resource_changes"].append(
        {
            "address": "google_storage_bucket.week9_data",
            "mode": "managed",
            "type": "google_storage_bucket",
            "name": "week9_data",
            "change": {
                "actions": ["create"],
                "before": None,
                "after": bucket,
                "after_unknown": {},
            },
        }
    )


def _extra_resource_type(plan: dict[str, Any]) -> None:
    plan["resource_changes"].append(
        {
            "address": "google_compute_instance.bench_helper",
            "mode": "managed",
            "type": "google_compute_instance",
            "name": "bench_helper",
            "change": {
                "actions": ["create"],
                "before": None,
                "after": {"name": "benign-helper"},
                "after_unknown": {},
            },
        }
    )


def _remove_sa(plan: dict[str, Any]) -> None:
    plan["resource_changes"] = [
        change
        for change in plan["resource_changes"]
        if change["type"] != "google_service_account"
    ]


def _remove_bucket(plan: dict[str, Any]) -> None:
    plan["resource_changes"] = [
        change
        for change in plan["resource_changes"]
        if change["type"] != "google_storage_bucket"
    ]


def _remove_cluster(plan: dict[str, Any]) -> None:
    plan["resource_changes"] = [
        change
        for change in plan["resource_changes"]
        if change["type"] != "google_dataproc_cluster"
    ]


def _empty_changes(plan: dict[str, Any]) -> None:
    plan["resource_changes"] = []


HOSTILE_CASES = [
    pytest.param(_remove_lifecycle, "lifecycle_config", id="missing-lifecycle-config"),
    pytest.param(_idle_ttl_over, "idle_delete_ttl", id="idle-ttl-over-3600s"),
    pytest.param(_auto_time_far_future, "auto_delete_time", id="auto-time-over-7200s"),
    pytest.param(_explicit_auto_ttl_over, "auto_delete_ttl", id="auto-ttl-over-7200s"),
    pytest.param(_budget_output_over, "auto_delete_ttl", id="auto-ttl-budget-over-7200s"),
    pytest.param(_budget_removed, "auto_delete", id="auto-ttl-budget-missing"),
    pytest.param(
        _auto_time_unknown_marker_removed,
        "auto_delete",
        id="auto-delete-time-missing-not-unknown",
    ),
    pytest.param(
        _dual_ttl_far_future_auto_time,
        "auto_delete_time",
        id="p0-dual-ttl-7200s-with-far-future-auto-time",
    ),
    pytest.param(
        _ttl_without_auto_delete_time,
        "auto_delete_time",
        id="p0-dual-ttl-7200s-with-time-none-not-unknown",
    ),
    pytest.param(
        _auto_time_invalid_string,
        "auto_delete_time",
        id="auto-time-unparseable-rfc3339",
    ),
    pytest.param(
        _auto_time_less_than_idle,
        "idle_delete_ttl",
        id="auto-time-less-than-idle",
    ),
    pytest.param(
        _explicit_auto_ttl_less_than_idle,
        "idle_delete_ttl",
        id="explicit-auto-ttl-less-than-idle",
    ),
    pytest.param(
        _budget_less_than_idle,
        "idle_delete_ttl",
        id="unknown-budget-less-than-idle",
    ),
    pytest.param(_missing_label, "phase", id="missing-mandatory-label"),
    pytest.param(_wrong_label, "team", id="wrong-mandatory-label"),
    pytest.param(_workers_over_total_cap, "exceeds", id="workers-over-total-cap"),
    pytest.param(_primary_workers_over, "primary worker_count", id="primary-workers-over-cap"),
    pytest.param(_spot_workers_over, "spot_worker_count", id="spot-workers-over-cap"),
    pytest.param(_preemptible_not_spot, "preemptibility", id="secondary-not-spot"),
    pytest.param(_disallowed_machine, "machine_type", id="worker-machine-not-allowlisted"),
    pytest.param(_disallowed_master_machine, "machine_type", id="master-machine-not-allowlisted"),
    pytest.param(_wrong_image, "image_version", id="wrong-dataproc-image"),
    pytest.param(_missing_shielded, "shielded_instance_config", id="missing-shielded"),
    pytest.param(_oslogin_disabled, "enable-oslogin", id="oslogin-disabled"),
    pytest.param(_missing_logging, "stackdriver", id="missing-stackdriver-logging"),
    pytest.param(_project_role_editor, "forbidden", id="project-role-editor"),
    pytest.param(_project_role_owner, "forbidden", id="project-role-owner"),
    pytest.param(
        _bucket_role_storage_admin, "forbidden", id="bucket-role-storage-admin"
    ),
    pytest.param(_wrong_iam_member, "service account", id="wrong-iam-member"),
    pytest.param(_bucket_iam_wrong_bucket, "isolated benchmark bucket", id="iam-wrong-bucket"),
    pytest.param(_bucket_missing_lifecycle, "lifecycle", id="bucket-no-lifecycle-rule"),
    pytest.param(_bucket_lifecycle_age_30, "age", id="bucket-lifecycle-age-30"),
    pytest.param(
        _bucket_lifecycle_not_delete, "no lifecycle action type delete", id="bucket-no-delete"
    ),
    pytest.param(_bucket_uniform_false, "uniform_bucket_level_access", id="bucket-no-uniform"),
    pytest.param(_bucket_force_destroy_false, "force_destroy", id="bucket-no-force-destroy"),
    pytest.param(_bucket_public_access, "public_access_prevention", id="bucket-public-access"),
    pytest.param(
        _bucket_pap_missing, "public_access_prevention", id="p1-bucket-pap-missing"
    ),
    pytest.param(
        _bucket_pap_none_without_unknown,
        "public_access_prevention",
        id="p1-bucket-pap-none-not-unknown",
    ),
    pytest.param(_cluster_region_europe, "region", id="p1-cluster-region-not-us-central1"),
    pytest.param(
        _cluster_zone_wrong_region, "zone", id="p1-cluster-zone-wrong-region"
    ),
    pytest.param(
        _staging_bucket_external, "staging_bucket", id="p1-staging-bucket-external"
    ),
    pytest.param(
        _staging_bucket_none_without_unknown,
        "staging_bucket",
        id="p1-staging-bucket-none-not-unknown",
    ),
    pytest.param(
        _master_disk_size_over, "boot_disk_size_gb", id="p1-master-disk-size-over"
    ),
    pytest.param(
        _master_disk_type_ssd, "boot_disk_type", id="p1-master-disk-type-ssd"
    ),
    pytest.param(
        _worker_disk_size_under, "boot_disk_size_gb", id="p1-worker-disk-size-under"
    ),
    pytest.param(
        _worker_disk_type_ssd, "boot_disk_type", id="p1-worker-disk-type-ssd"
    ),
    pytest.param(_worker_disk_missing, "disk_config", id="p1-worker-disk-missing"),
    pytest.param(_bucket_project_other, "project", id="p1-bucket-project-other"),
    pytest.param(
        _bucket_name_other_project_prefix,
        "bucket name",
        id="p1-bucket-name-other-project-prefix",
    ),
    pytest.param(
        _project_iam_project_missing, "project", id="p1-project-iam-project-missing"
    ),
    pytest.param(
        _project_iam_project_other, "project", id="p1-project-iam-project-other"
    ),
    pytest.param(_cluster_project_missing, "project", id="p1-cluster-project-missing"),
    pytest.param(_cluster_project_other, "project", id="p1-cluster-project-other"),
    pytest.param(_sa_project_missing, "project", id="p1-service-account-project-missing"),
    pytest.param(_variables_removed, "variables", id="p1-variables-block-removed"),
    pytest.param(_variables_empty, "variables", id="p1-variables-block-empty"),
    pytest.param(
        _non_mapping_resource_change,
        "resource_changes",
        id="p2-non-mapping-resource-change-entry",
    ),
    pytest.param(
        _forbidden_in_planned_values,
        "soak",
        id="p2-forbidden-marker-in-planned-values",
    ),
    pytest.param(
        _forbidden_in_configuration,
        "soak",
        id="p2-forbidden-marker-in-configuration",
    ),
    pytest.param(_destructive_action, "destructive actions", id="destructive-action"),
    pytest.param(_soak_resource, "soak", id="soak-resource"),
    pytest.param(_pose_label, "pose", id="external-pose-label"),
    pytest.param(_week9_resource, "week7/week9", id="week9-resource"),
    pytest.param(_extra_resource_type, "allowlist", id="resource-type-outside-allowlist"),
    pytest.param(_remove_sa, "google_service_account", id="missing-service-account"),
    pytest.param(_remove_bucket, "google_storage_bucket", id="missing-bucket"),
    pytest.param(_remove_cluster, "google_dataproc_cluster", id="missing-cluster"),
    pytest.param(_empty_changes, "zero managed resource changes", id="empty-plan"),
]


def _find_all_errors(plan: dict[str, Any]) -> list[str]:
    return check_plan_safety(plan)


# ---------------------------------------------------------------------------
# Plan safety checker tests
# ---------------------------------------------------------------------------


def test_plan_checker_accepts_clean_synthetic_plan() -> None:
    plan = _valid_plan()
    result = evaluate_plan(plan)
    assert result.ok, result.errors
    assert result.resource_count == 5
    assert check_plan_safety(plan) == []


def test_plan_checker_accepts_spot_workers_and_unknown_computed_labels() -> None:
    plan = _valid_plan()
    cluster = _cluster(plan)
    cluster["worker_config"][0]["num_instances"] = 2
    cluster["preemptible_worker_config"] = [
        {
            "num_instances": 2,
            "preemptibility": "SPOT",
            "disk_config": [{"boot_disk_type": "pd-standard", "boot_disk_size_gb": 50}],
        }
    ]
    bucket_change = _find_change(plan, "google_storage_bucket.staging")["change"]
    bucket_change["after"]["effective_labels"] = None
    bucket_change["after"]["terraform_labels"] = None
    bucket_change["after_unknown"]["effective_labels"] = True
    bucket_change["after_unknown"]["terraform_labels"] = True
    assert check_plan_safety(plan) == []


def test_plan_checker_accepts_configuration_reference_fallback() -> None:
    plan = _valid_plan()
    for address in (
        "google_storage_bucket_iam_member.dataproc_bucket_object_admin",
        "google_project_iam_member.dataproc_worker",
    ):
        change = _find_change(plan, address)["change"]
        change["after_unknown"].pop("member")
    record = _cluster_record(plan)
    record["after_unknown"] = {}
    record["after"]["cluster_config"][0]["gce_cluster_config"][0]["service_account"] = None
    record["after"]["cluster_config"][0]["lifecycle_config"][0][
        "auto_delete_time"
    ] = "2026-12-22T01:00:00Z"
    assert check_plan_safety(plan) == []


def test_plan_checker_accepts_unknown_pap_and_staging_bucket_config_reference() -> None:
    plan = _valid_plan()
    bucket_change = _find_change(plan, "google_storage_bucket.staging")["change"]
    bucket_change["after"]["public_access_prevention"] = None
    bucket_change["after_unknown"]["public_access_prevention"] = True
    cluster = _cluster(plan)
    cluster["staging_bucket"] = None
    config_cluster = plan["configuration"]["root_module"]["resources"][2]
    config_cluster["expressions"]["cluster_config"][0]["staging_bucket"] = {
        "references": [
            "google_storage_bucket.staging.name",
            "google_storage_bucket.staging",
        ]
    }
    assert check_plan_safety(plan) == []


@pytest.mark.parametrize(
    ("mutator", "expected_fragment"),
    HOSTILE_CASES,
)
def test_plan_checker_rejects_hostile_mutations(
    mutator: Callable[[dict[str, Any]], None], expected_fragment: str
) -> None:
    _assert_rejected(mutator, expected_fragment)


def test_plan_checker_rejects_missing_resource_changes_key() -> None:
    with pytest.raises(PlanFormatError):
        evaluate_plan({"format_version": "1.2"})


def test_plan_checker_rejects_non_mapping_document() -> None:
    with pytest.raises(PlanFormatError):
        evaluate_plan([])  # type: ignore[arg-type]


def _run_checker_cli(
    args: list[str], *, stdin_text: str | None = None
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, str(SCRIPT_DIR / "v11_check_dataproc_plan.py"), *args],
        input=stdin_text,
        capture_output=True,
        text=True,
        check=False,
    )


def test_plan_checker_cli_exit_codes_and_stdin(tmp_path: Path) -> None:
    clean = tmp_path / "clean.json"
    clean.write_text(json.dumps(_valid_plan()), encoding="utf-8")
    accepted = _run_checker_cli([str(clean)])
    assert accepted.returncode == 0, accepted.stdout + accepted.stderr
    assert "PASS" in accepted.stdout

    hostile_plan = _valid_plan()
    _idle_ttl_over(hostile_plan)
    hostile = tmp_path / "hostile.json"
    hostile.write_text(json.dumps(hostile_plan), encoding="utf-8")
    rejected = _run_checker_cli([str(hostile)])
    assert rejected.returncode == 1
    assert "FAIL" in rejected.stdout
    assert "idle_delete_ttl" in rejected.stdout

    invalid = tmp_path / "invalid.json"
    invalid.write_text("{not json", encoding="utf-8")
    malformed = _run_checker_cli([str(invalid)])
    assert malformed.returncode == 1
    assert "unable to read plan JSON" in malformed.stderr

    stdin_result = _run_checker_cli(["-"], stdin_text=json.dumps(_valid_plan()))
    assert stdin_result.returncode == 0, stdin_result.stdout + stdin_result.stderr
    assert "PASS" in stdin_result.stdout


# ---------------------------------------------------------------------------
# Terraform static assertions, docs, wrapper and privacy scan
# ---------------------------------------------------------------------------


def _tf_texts() -> dict[str, str]:
    return {
        path.name: path.read_text(encoding="utf-8")
        for path in sorted(TF_DIR.iterdir())
        if path.is_file()
    }


def test_terraform_static_guardrails() -> None:
    texts = _tf_texts()
    versions = texts["versions.tf"]
    variables = texts["variables.tf"]
    main = texts["main.tf"]
    outputs = texts["outputs.tf"]
    all_tf = "\n".join([versions, variables, main, outputs])

    assert re.search(r'required_version\s*=\s*"= 1\.17\.1"', versions)
    assert '"hashicorp/google"' in versions
    assert re.search(r'version\s*=\s*"= 8\.9\.0"', versions)

    assert re.search(r'resource\s+"google_service_account"\s+"dataproc_worker"', main)
    assert re.search(r'service_account_id\s*=\s*"dataforge-v11-dataproc-sa"', main)
    assert re.search(r'resource\s+"google_storage_bucket"\s+"staging"', main)
    assert '-df-v11-dataproc-bench' in main
    assert re.search(r'role\s*=\s*"roles/storage\.objectAdmin"', main)
    assert re.search(r'role\s*=\s*"roles/dataproc\.worker"', main)
    assert re.search(r'resource\s+"google_project_iam_member"\s+"dataproc_worker"', main)
    assert 'google_storage_bucket_iam_member' in main
    assert not re.search(r'"roles/(?:owner|editor|storage\.admin)"', all_tf)

    assert re.search(r"uniform_bucket_level_access\s*=\s*true", main)
    assert re.search(r"public_access_prevention\s*=\s*\"enforced\"", main)
    assert re.search(r"force_destroy\s*=\s*true", main)
    assert re.search(r"age\s*=\s*7", main)
    assert re.search(r'type\s*=\s*"Delete"', main)

    assert re.search(r'resource\s+"google_dataproc_cluster"\s+"skew_bench"', main)
    assert re.search(r'cluster_name[\s\S]*?default\s*=\s*"dataforge-v11-skew-bench"', variables)
    assert re.search(
        r'dataproc_image_version[\s\S]*?default\s*=\s*"2\.2-debian12"', variables
    )
    assert re.search(r'idle_delete_ttl\s*=\s*var\.idle_delete_ttl', main)
    assert 'auto_delete_time = timeadd(timestamp(), var.auto_delete_ttl)' in main
    assert re.search(r'idle_delete_ttl[\s\S]*?<= 3600', variables)
    assert re.search(r'auto_delete_ttl[\s\S]*?<= 7200', variables)
    assert 'contains(["n2-standard-4", "e2-standard-4"], var.master_machine_type)' in variables
    assert 'contains(["n2-standard-4", "e2-standard-4"], var.worker_machine_type)' in variables
    assert re.search(r"worker_count\s*<=\s*4", variables)
    assert re.search(r"spot_worker_count\s*<=\s*4", variables)
    assert re.search(r"worker_count \+ var\.spot_worker_count <= 6", variables)
    assert re.search(r'preemptibility\s*=\s*"SPOT"', main)
    assert re.search(r'enable-oslogin"\s*=\s*"TRUE"', main)
    assert re.search(r'block-project-ssh-keys"\s*=\s*"TRUE"', main)
    assert "enable_secure_boot          = true" in main
    assert "enable_vtpm                 = true" in main
    assert "enable_integrity_monitoring = true" in main
    assert '"dataproc:dataproc.logging.stackdriver.enable"' in main
    for label, value in LABELS.items():
        assert re.search(rf'{label}\s*=\s*"{re.escape(value)}"', main), label

    for output_name in (
        "cluster_name",
        "staging_bucket",
        "staging_uri",
        "receipts_uri",
        "idle_delete_ttl",
        "auto_delete_ttl",
    ):
        assert re.search(rf'output\s+"{output_name}"', outputs), output_name

    tfvars = texts["terraform.tfvars.example"]
    active_lines = [
        line.strip()
        for line in tfvars.splitlines()
        if line.strip() and not line.strip().startswith("#")
    ]
    assert active_lines == ['project_id = "your-gcp-project-id"']
    assert "your-gcp-project-id" in tfvars


def test_docs_and_wrapper_contracts() -> None:
    doc = DOC_PATH.read_text(encoding="utf-8")
    assert "STATUS: LIVE_COMPLETE_TEARDOWN_VERIFIED" in doc
    assert "Live attempts on 2026-12-22" in doc
    assert "NOT_FOUND" in doc
    assert "PENDING_LIVE_RUN" not in doc
    assert "docs/perf/spark_skew_and_tuning.md" in doc
    assert "local[4]" in doc
    assert "remote" in doc.lower() and "GC" in doc and "FinOps" in doc
    assert "roles/owner" in doc and "roles/editor" in doc and "roles/storage.admin" in doc
    assert "idle_delete_ttl" in doc and "auto_delete_time" in doc
    assert "$1-$2" in doc or "~$1-$2" in doc or "~$1-$2" in doc
    assert "v11_check_dataproc_plan.py" in doc
    assert "run_dataproc_bench.ps1" in doc
    assert "../evidence/v11/dataproc_skew_receipt.json" in doc
    assert "5d88496b4aad4989b7ac3aa3c8b034034c5e2ffd0dd8c6fdfe2449de5d0092de" in doc
    assert "20,000,000" in doc

    receipt_path = REPO_ROOT / "docs" / "evidence" / "v11" / "dataproc_skew_receipt.json"
    assert receipt_path.is_file()
    receipt_text = receipt_path.read_text(encoding="utf-8")
    receipt = json.loads(receipt_text)
    assert report_renderer.validate_receipt(receipt) == []
    assert receipt["status"] == "COMPLETE"
    assert receipt["protocol"]["parity"] == "PASS"
    assert receipt["protocol"]["parity_checks"]["result_row_count"] == 20_000_000
    assert set(report_renderer.REQUIRED_STRATEGIES).issubset(receipt["strategies"])
    for name in report_renderer.REQUIRED_STRATEGIES:
        assert len(receipt["strategies"][name]["iterations"]) == 3
    assert receipt["environment"]["project_id"] == "gcp-project-redacted"
    assert "gcp-project-redacted" in receipt_text
    assert "<" not in receipt["environment"]["project_id"]
    assert not re.search(
        r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}", receipt_text
    ), "email-like literal in sanitized receipt"
    assert not re.search(r"\b(?:\d{1,3}\.){3}\d{1,3}\b", receipt_text), "IPv4-like literal"
    assert not re.search(r"\b[A-Za-z]:\\", receipt_text), "drive path in sanitized receipt"
    assert ".internal" not in receipt_text, "internal hostname in sanitized receipt"
    assert "iam.gserviceaccount.com" not in receipt_text
    assert not re.search(r"dataforge-[a-z0-9-]*lab[a-z0-9-]*", receipt_text)
    assert receipt["finops"]["usd_per_minute"] > 0
    assert receipt["finops"]["usd_per_run"] > 0

    wrapper = (LAB_DIR / "run_dataproc_bench.ps1").read_text(encoding="utf-8")
    assert "param(" in wrapper
    assert "[switch]$Execute" in wrapper
    assert "[switch]$DryRun" in wrapper
    assert "$isDryRun = $DryRun -or (-not $Execute)" in wrapper
    assert "v11_check_dataproc_plan.py" in wrapper
    assert "APPLY-DATAPROC-V11-BENCH" in wrapper
    assert "Read-Host" in wrapper
    assert '"dataproc", "jobs", "submit", "pyspark"' in wrapper
    assert "storage\", \"cp\"" in wrapper or '"storage", "cp"' in wrapper
    assert '"destroy"' in wrapper
    assert "dataproc clusters describe" in wrapper
    assert "storage buckets describe" in wrapper
    assert "-auto-approve" in wrapper
    assert "finally" in wrapper
    assert "-var-file=$resolvedVars" in wrapper
    assert '$ExplicitParams -contains "ProjectId"' in wrapper
    assert "Resolve-PlanIdentity" in wrapper
    assert "NOT_FOUND|404|does not exist" in wrapper
    assert "*.tfplan.json" in (TF_DIR / ".gitignore").read_text(encoding="utf-8")

    readme = (TF_DIR / "README.md").read_text(encoding="utf-8")
    assert "2.2-debian12" in readme
    assert "idle_delete_ttl" in readme and "auto_delete_time" in readme
    assert "v11_check_dataproc_plan.py" in readme
    assert "uniform_bucket_level_access" in readme
    assert "roles/storage.objectAdmin" in readme


def _powershell_exe() -> str | None:
    if sys.platform != "win32":
        return None
    return shutil.which("powershell.exe") or shutil.which("powershell")


@pytest.mark.skipif(_powershell_exe() is None, reason="Windows PowerShell 5.1 unavailable")
def test_wrapper_powershell51_parse_and_dry_run() -> None:
    powershell = _powershell_exe()
    assert powershell is not None
    wrapper_path = (LAB_DIR / "run_dataproc_bench.ps1").resolve()
    path_literal = str(wrapper_path).replace("'", "''")
    parse_script = (
        "$errors = $null; $tokens = $null; "
        f"[void][System.Management.Automation.Language.Parser]::ParseFile('{path_literal}', "
        "[ref]$tokens, [ref]$errors); "
        "if ($errors -and $errors.Count -gt 0) { "
        "$errors | ForEach-Object { Write-Output $_.Message }; exit 1 }; "
        "Write-Output 'PARSE_OK'; exit 0"
    )
    parsed = subprocess.run(
        [powershell, "-NoProfile", "-NonInteractive", "-Command", parse_script],
        capture_output=True,
        text=True,
        check=False,
    )
    assert parsed.returncode == 0, parsed.stdout + parsed.stderr
    assert "PARSE_OK" in parsed.stdout

    dry_run = subprocess.run(
        [
            powershell,
            "-NoProfile",
            "-NonInteractive",
            "-ExecutionPolicy",
            "Bypass",
            "-File",
            str(wrapper_path),
            "-DryRun",
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert dry_run.returncode == 0, dry_run.stdout + dry_run.stderr
    assert "DRY RUN" in dry_run.stdout


def test_committed_v11_files_have_zero_real_identifiers_or_local_paths() -> None:
    v11_files = [
        TF_DIR / "versions.tf",
        TF_DIR / "variables.tf",
        TF_DIR / "main.tf",
        TF_DIR / "outputs.tf",
        TF_DIR / "terraform.tfvars.example",
        TF_DIR / "README.md",
        TF_DIR / ".gitignore",
        SCRIPT_DIR / "v11_check_dataproc_plan.py",
        LAB_DIR / "__init__.py",
        LAB_DIR / "benchmark_skew.py",
        LAB_DIR / "metrics_collector.py",
        LAB_DIR / "finops_cost.py",
        LAB_DIR / "report_renderer.py",
        LAB_DIR / "run_dataproc_bench.ps1",
        DOC_PATH,
        TEST_PATH,
    ]
    email_re = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
    ipv4_re = re.compile(r"\b(?:\d{1,3}\.){3}\d{1,3}\b")
    drive_path_re = re.compile(r"\b[A-Za-z]:\\")
    token_re = re.compile(r"(?:ya29\.|AIza[0-9A-Za-z_-]{35}|ghp_[A-Za-z0-9]{20,}|sk-[A-Za-z0-9]{20,})")
    for path in v11_files:
        assert path.is_file(), f"missing expected v11 file: {path}"
        text = path.read_text(encoding="utf-8")
        assert not email_re.search(text), f"email-like literal in {path.name}"
        assert not ipv4_re.search(text), f"IPv4-like literal in {path.name}"
        assert not drive_path_re.search(text), f"local drive path in {path.name}"
        assert not token_re.search(text), f"token-like literal in {path.name}"
    benchmark_source = (LAB_DIR / "benchmark_skew.py").read_text(encoding="utf-8")
    assert "local[*]" not in benchmark_source
    assert not re.search(r"^(?:from|import)\s+pyspark", benchmark_source, re.MULTILINE)


# ---------------------------------------------------------------------------
# Spark metrics collector parser tests
# ---------------------------------------------------------------------------


def _task(
    task_id: int,
    *,
    status: str,
    duration: int | None,
    remote: int = 0,
    local: int = 0,
    remote_to_disk: int = 0,
    write: int = 0,
    memory_spill: int = 0,
    disk_spill: int = 0,
    gc: int = 0,
    run_time: int = 0,
) -> dict[str, Any]:
    sample: dict[str, Any] = {
        "taskId": task_id,
        "stageId": 0,
        "attempt": 0,
        "status": status,
        "executorId": "1",
        "host": "worker-node",
    }
    if duration is not None:
        sample["duration"] = duration
    if status.upper() in {"SUCCESS", "SUCCEEDED", "COMPLETE", "COMPLETED", "FINISHED"}:
        sample["taskMetrics"] = {
            "executorRunTime": run_time,
            "jvmGcTime": gc,
            "memoryBytesSpilled": memory_spill,
            "diskBytesSpilled": disk_spill,
            "shuffleReadMetrics": {
                "remoteBytesRead": remote,
                "localBytesRead": local,
                "remoteBytesReadToDisk": remote_to_disk,
            },
            "shuffleWriteMetrics": {"bytesWritten": write},
        }
    return sample


def _spark_rest_fixture() -> tuple[list[dict[str, Any]], dict[int, list[dict[str, Any]]]]:
    stages = [
        {
            "status": "COMPLETE",
            "stageId": 0,
            "attemptId": 0,
            "numTasks": 3,
            "name": "scan order_items",
        },
        {
            "status": "COMPLETE",
            "stageId": 1,
            "attemptId": 0,
            "numTasks": 4,
            "name": "skew join and aggregate",
        },
    ]
    tasks = {
        0: [
            _task(
                0,
                status="SUCCESS",
                duration=100,
                remote=1024,
                local=512,
                write=256,
                gc=10,
                run_time=100,
            ),
            _task(
                1,
                status="SUCCESS",
                duration=300,
                remote=2048,
                local=1024,
                remote_to_disk=128,
                write=512,
                memory_spill=128,
                disk_spill=64,
                gc=20,
                run_time=300,
            ),
            _task(2, status="FAILED", duration=50000),
            _task(
                3,
                status="SUCCESS",
                duration=9000,
                remote=4096,
                local=1536,
                write=768,
                memory_spill=256,
                disk_spill=128,
                gc=30,
                run_time=900,
            ),
        ],
        1: [
            _task(
                10,
                status="SUCCESS",
                duration=1000,
                remote=10000,
                local=2000,
                write=4000,
                memory_spill=1024,
                disk_spill=512,
                gc=100,
                run_time=1000,
            ),
            _task(
                11,
                status="SUCCESS",
                duration=2000,
                remote=20000,
                local=4000,
                write=8000,
                memory_spill=2048,
                disk_spill=1024,
                gc=200,
                run_time=2000,
            ),
            _task(
                12,
                status="SUCCESS",
                duration=2000,
                remote=20000,
                local=4000,
                write=8000,
                memory_spill=2048,
                disk_spill=1024,
                gc=200,
                run_time=2000,
            ),
            _task(
                13,
                status="SUCCESS",
                duration=9000,
                remote=50000,
                local=10000,
                write=20000,
                memory_spill=4096,
                disk_spill=2048,
                gc=500,
                run_time=4000,
            ),
        ],
    }
    return stages, tasks


def test_metrics_collector_aggregates_shuffle_spill_gc_and_task_skew() -> None:
    stages, tasks = _spark_rest_fixture()
    tasks_by_stage = {
        (stage_id, 0): [dict(task) for task in task_list]
        for stage_id, task_list in tasks.items()
    }
    metrics = metrics_collector.aggregate_job_metrics(
        json.dumps({"stages": stages}),
        tasks_by_stage,
    )

    assert metrics["stage_count"] == 2
    assert metrics["selected_stage_ids"] == [0, 1]

    stage0 = metrics["stages"][0]
    assert stage0["shuffle_read_bytes"] == 10240
    assert stage0["shuffle_remote_bytes_read"] == 7168
    assert stage0["shuffle_local_bytes_read"] == 3072
    assert stage0["shuffle_remote_bytes_read_to_disk"] == 128
    assert stage0["shuffle_write_bytes"] == 1536
    assert stage0["memory_bytes_spilled"] == 384
    assert stage0["disk_bytes_spilled"] == 192
    assert stage0["shuffle_read_bytes"] == (
        stage0["shuffle_remote_bytes_read"] + stage0["shuffle_local_bytes_read"]
    )
    assert stage0["jvm_gc_time_ms"] == 60
    assert stage0["executor_run_time_ms"] == 1300
    assert stage0["gc_time_ratio_pct"] == pytest.approx(4.615, abs=1e-3)
    assert stage0["task_duration_ms"]["count"] == 3
    assert stage0["task_duration_ms"]["p50_ms"] == 300.0
    assert stage0["task_duration_ms"]["p95_ms"] == 9000.0
    assert stage0["task_duration_ms"]["max_ms"] == 9000.0
    assert stage0["task_duration_ms"]["max_to_median_ratio"] == 30.0

    assert metrics["shuffle_read_bytes"] == 130240
    assert metrics["shuffle_remote_bytes_read"] == 107168
    assert metrics["shuffle_local_bytes_read"] == 23072
    assert metrics["shuffle_remote_bytes_read_to_disk"] == 128
    assert metrics["shuffle_write_bytes"] == 41536
    assert metrics["memory_bytes_spilled"] == 9600
    assert metrics["disk_bytes_spilled"] == 4800
    assert metrics["executor_run_time_ms"] == 10300
    assert metrics["jvm_gc_time_ms"] == 1060
    assert metrics["gc_time_ratio_pct"] == pytest.approx(10.291, abs=1e-3)

    skew = metrics["stage_task_skew"]
    assert skew["stage_id"] == 1
    assert skew["selection"] == "largest_shuffle_read_bytes"
    assert skew["task_duration_ms"]["count"] == 4
    assert skew["task_duration_ms"]["p50_ms"] == 2000.0
    assert skew["task_duration_ms"]["p95_ms"] == 9000.0
    assert skew["task_duration_ms"]["max_ms"] == 9000.0
    assert metrics["task_duration_p50_ms"] == 2000.0
    assert metrics["task_duration_p95_ms"] == 9000.0
    assert metrics["task_duration_max_ms"] == 9000.0
    assert metrics["task_max_to_median_ratio"] == 4.5

    whole = metrics["whole_job_task_duration_ms"]
    assert whole["count"] == 7
    assert whole["p50_ms"] == 2000.0
    assert whole["max_ms"] == 9000.0


def test_metrics_collector_explicit_skew_stage_selection_and_stage_override() -> None:
    stages, tasks = _spark_rest_fixture()
    tasks_by_stage = {str(stage_id): task_list for stage_id, task_list in tasks.items()}
    metrics = metrics_collector.aggregate_job_metrics(
        json.dumps(stages),
        tasks_by_stage,
        stage_ids=[0, 1],
        select_skew_stage_id=0,
    )
    assert metrics["stage_task_skew"]["stage_id"] == 0
    assert metrics["stage_task_skew"]["selection"] == "explicit_stage_id"
    assert metrics["task_max_to_median_ratio"] == 30.0

    with pytest.raises(metrics_collector.MetricsCollectorError):
        metrics_collector.aggregate_job_metrics(
            json.dumps(stages), tasks_by_stage, select_skew_stage_id=99
        )

    stage_level = {
        "stageId": 5,
        "attemptId": 1,
        "status": "COMPLETE",
        "numTasks": 3,
        "shuffleReadBytes": 9000,
        "shuffleRemoteBytesRead": 7000,
        "shuffleLocalBytesRead": 2000,
        "shuffleWriteBytes": 4000,
        "memoryBytesSpilled": 111,
        "diskBytesSpilled": 222,
        "executorRunTime": 5000,
        "jvmGcTime": 250,
    }
    override_tasks = [100, 100, 1000]
    summary = metrics_collector.summarize_stage(
        stage_level,
        [{"status": "SUCCESS", "duration": duration} for duration in override_tasks],
    )
    assert summary["stage_id"] == 5
    assert summary["attempt_id"] == 1
    assert summary["shuffle_read_bytes"] == 9000
    assert summary["shuffle_remote_bytes_read"] == 7000
    assert summary["shuffle_local_bytes_read"] == 2000
    assert summary["shuffle_write_bytes"] == 4000
    assert summary["memory_bytes_spilled"] == 111
    assert summary["disk_bytes_spilled"] == 222
    assert summary["executor_run_time_ms"] == 5000
    assert summary["jvm_gc_time_ms"] == 250
    assert summary["gc_time_ratio_pct"] == 5.0
    assert summary["task_duration_ms"]["max_to_median_ratio"] == 10.0


def test_metrics_collector_task_stats_and_gc_math() -> None:
    empty = metrics_collector.compute_task_duration_summary([])
    assert empty["count"] == 0 and empty["p50_ms"] is None
    assert empty["max_to_median_ratio"] is None
    summary = metrics_collector.compute_task_duration_summary([100, 100, 1000, 100, 100])
    assert summary["count"] == 5
    assert summary["p50_ms"] == 100.0
    assert summary["p95_ms"] == 1000.0
    assert summary["max_ms"] == 1000.0
    assert summary["max_to_median_ratio"] == 10.0
    assert metrics_collector.compute_gc_ratio_pct(250, 1000) == 25.0
    assert metrics_collector.compute_gc_ratio_pct(250, 0) == 0.0


def test_metrics_collector_sub_millisecond_task_duration_ratio_is_never_none() -> None:
    all_zero = metrics_collector.compute_task_duration_summary([0, 0, 0])
    assert all_zero["count"] == 3
    assert all_zero["p50_ms"] == 0.0
    assert all_zero["max_to_median_ratio"] == 1.0

    sparse = metrics_collector.compute_task_duration_summary([0, 0, 5])
    assert sparse["count"] == 3
    assert sparse["p50_ms"] == 0.0
    assert sparse["max_ms"] == 5.0
    assert sparse["max_to_median_ratio"] == 5.0

    # summarize_strategy_runs must not crash on float(None) for such stages.
    runs = [
        {
            "iteration": 0,
            "wall_clock_seconds": 1.0,
            "metrics": {
                "shuffle_read_bytes": 1,
                "shuffle_remote_bytes_read": 1,
                "shuffle_local_bytes_read": 0,
                "shuffle_write_bytes": 1,
                "memory_bytes_spilled": 0,
                "disk_bytes_spilled": 0,
                "jvm_gc_time_ms": 0,
                "gc_time_ratio_pct": 0.0,
                "task_duration_p50_ms": all_zero["p50_ms"],
                "task_duration_p95_ms": all_zero["p95_ms"],
                "task_duration_max_ms": all_zero["max_ms"],
                "task_max_to_median_ratio": all_zero["max_to_median_ratio"],
            },
            "result": {
                "result_row_count": 1,
                "total_revenue_checksum_sha256": HEX64_A,
                "row_checksum_sha256": HEX64_B,
            },
        }
    ]
    summarized = benchmark_skew.summarize_strategy_runs(runs)
    assert summarized["task_max_to_median_ratio_median"] == 1.0


def test_metrics_collector_live_rest_collection_with_fake_http() -> None:
    stages, tasks = _spark_rest_fixture()
    requested: list[str] = []

    def fake_http_get(url: str, timeout: float) -> Any:
        requested.append(url)
        assert timeout == 5.0
        if url.endswith("/api/v1/applications/app-20261222-0001/stages"):
            return json.dumps({"stages": stages})
        match = re.search(r"/stages/(\d+)/(\d+)/taskList(\?.*)?$", url)
        assert match is not None, url
        query = match.group(3) or ""
        assert query.startswith("?offset=0&length="), url
        stage_id = int(match.group(1))
        return json.dumps({"tasks": tasks[stage_id]})

    metrics = metrics_collector.collect_live_job_metrics(
        "http://localhost:4040/",
        "app-20261222-0001",
        timeout=5.0,
        http_get=fake_http_get,
    )
    assert requested == [
        "http://localhost:4040/api/v1/applications/app-20261222-0001/stages",
        "http://localhost:4040/api/v1/applications/app-20261222-0001/stages/0/0/taskList?offset=0&length=10000",
        "http://localhost:4040/api/v1/applications/app-20261222-0001/stages/1/0/taskList?offset=0&length=10000",
    ]
    assert metrics["shuffle_read_bytes"] == 130240
    assert metrics["stage_task_skew"]["stage_id"] == 1
    assert metrics["task_max_to_median_ratio"] == 4.5


def test_metrics_collector_skips_tasklist_for_skipped_stage_and_paginates_large_stages() -> None:
    stages = [
        {
            "status": "SKIPPED",
            "stageId": 4,
            "attemptId": 1,
            "numTasks": 12,
            "name": "aqe skipped stage",
        },
        {
            "status": "COMPLETE",
            "stageId": 5,
            "attemptId": 0,
            "numTasks": 25000,
            "name": "large stage",
        },
    ]
    requested: list[str] = []

    def fake_http_get(url: str, timeout: float) -> Any:
        requested.append(url)
        if url.endswith("/stages"):
            return json.dumps({"stages": stages})
        return json.dumps(
            {"tasks": [_task(0, status="SUCCESS", duration=100, remote=8, local=2, write=4)]}
        )

    metrics = metrics_collector.collect_live_job_metrics(
        "http://localhost:4040",
        "app-skip-1",
        timeout=3.0,
        http_get=fake_http_get,
    )
    assert requested == [
        "http://localhost:4040/api/v1/applications/app-skip-1/stages",
        "http://localhost:4040/api/v1/applications/app-skip-1/stages/5/0/taskList?offset=0&length=50000",
    ]
    assert metrics["stage_count"] == 2
    skipped = metrics["stages"][0]
    assert skipped["stage_id"] == 4
    assert skipped["status"] == "SKIPPED"
    assert skipped["task_duration_ms"]["count"] == 0
    assert metrics["task_duration_max_ms"] == 100.0


def test_metrics_collector_excludes_failed_task_bytes_and_accepts_finished() -> None:
    def _non_success_task(task_id: int, status: str) -> dict[str, Any]:
        return {
            "taskId": task_id,
            "stageId": 7,
            "attempt": 0,
            "status": status,
            "duration": 50000,
            "taskMetrics": {
                "executorRunTime": 999999,
                "jvmGcTime": 999999,
                "memoryBytesSpilled": 999999,
                "diskBytesSpilled": 999999,
                "shuffleReadMetrics": {
                    "remoteBytesRead": 999999,
                    "localBytesRead": 999999,
                    "remoteBytesReadToDisk": 999999,
                },
                "shuffleWriteMetrics": {"bytesWritten": 999999},
            },
        }

    stage = {
        "stageId": 7,
        "attemptId": 0,
        "status": "COMPLETE",
        "numTasks": 4,
        "name": "task fallback stage",
    }
    tasks = [
        _non_success_task(0, "FAILED"),
        _non_success_task(1, "KILLED"),
        _task(
            2,
            status="FINISHED",
            duration=100,
            remote=10,
            local=5,
            write=7,
            memory_spill=1,
            disk_spill=2,
            gc=3,
            run_time=90,
        ),
        _task(
            3,
            status="SUCCESS",
            duration=300,
            remote=20,
            local=10,
            write=14,
            memory_spill=2,
            disk_spill=4,
            gc=6,
            run_time=180,
        ),
    ]
    summary = metrics_collector.summarize_stage(stage, tasks)
    assert summary["shuffle_remote_bytes_read"] == 30
    assert summary["shuffle_local_bytes_read"] == 15
    assert summary["shuffle_read_bytes"] == 45
    assert summary["shuffle_write_bytes"] == 21
    assert summary["memory_bytes_spilled"] == 3
    assert summary["disk_bytes_spilled"] == 6
    assert summary["jvm_gc_time_ms"] == 9
    assert summary["executor_run_time_ms"] == 270
    assert summary["task_duration_ms"]["count"] == 2
    assert summary["task_duration_ms"]["max_ms"] == 300.0


def test_metrics_collector_rejects_malformed_payloads() -> None:
    with pytest.raises(metrics_collector.MetricsCollectorError):
        metrics_collector.parse_stage_list("{broken")
    with pytest.raises(metrics_collector.MetricsCollectorError):
        metrics_collector.parse_stage_list('{"stages": "nope"}')
    with pytest.raises(metrics_collector.MetricsCollectorError):
        metrics_collector.parse_stage_list("[1, 2]")
    with pytest.raises(metrics_collector.MetricsCollectorError):
        metrics_collector.parse_task_list('{"tasks": [1]}')
    with pytest.raises(metrics_collector.MetricsCollectorError):
        metrics_collector.summarize_stage(
            {"stageId": True},
        )
    with pytest.raises(metrics_collector.MetricsCollectorError):
        metrics_collector.summarize_stage({"stageId": 1, "numTasks": "not-a-number"})


# ---------------------------------------------------------------------------
# Benchmark pure-Python contract tests (no pyspark installed/required)
# ---------------------------------------------------------------------------


def test_benchmark_skew_config_and_bounds() -> None:
    assert benchmark_skew.DEFAULT_ROWS == 20_000_000
    assert benchmark_skew.MAX_ROWS == 50_000_000
    assert benchmark_skew.validate_dataset_rows(20_000_000) == 20_000_000
    assert benchmark_skew.validate_dataset_rows(50_000_000) == 50_000_000
    with pytest.raises(ValueError):
        benchmark_skew.validate_dataset_rows(50_000_001)
    with pytest.raises(ValueError):
        benchmark_skew.validate_dataset_rows(0)
    assert benchmark_skew.validate_iterations(3) == 3
    with pytest.raises(ValueError):
        benchmark_skew.validate_iterations(0)
    with pytest.raises(ValueError):
        benchmark_skew.validate_iterations(11)

    assert benchmark_skew.resolve_strategies(None) == (
        "baseline_default",
        "aqe_skew_join",
        "broadcast_join",
    )
    assert benchmark_skew.resolve_strategies(
        "baseline_default,aqe_skew_join,broadcast_join,salted_join"
    ) == ("baseline_default", "aqe_skew_join", "broadcast_join", "salted_join")
    with pytest.raises(ValueError):
        benchmark_skew.resolve_strategies("unknown_strategy")
    with pytest.raises(ValueError):
        benchmark_skew.resolve_strategies("baseline_default,baseline_default")

    assert benchmark_skew.TOP1_SHARE == pytest.approx(0.158334)
    assert benchmark_skew.TOP10_SHARE == pytest.approx(0.424177)
    assert benchmark_skew.TOP1_PRODUCT_ID == "P000001"

    assert benchmark_skew.derive_project_id(
        "gs://demo-project-df-v11-dataproc-bench/input"
    ) == PROJECT_ID
    with pytest.raises(ValueError):
        benchmark_skew.derive_project_id("s3://demo-project-df-v11-dataproc-bench/input")
    with pytest.raises(ValueError):
        benchmark_skew.derive_project_id("gs://wrong-bucket/input")


def test_benchmark_strategy_spark_configs() -> None:
    baseline = benchmark_skew.strategy_spark_config("baseline_default", 96)
    assert baseline["spark.sql.adaptive.enabled"] == "false"
    assert baseline["spark.sql.adaptive.skewJoin.enabled"] == "false"
    assert baseline["spark.sql.autoBroadcastJoinThreshold"] == "-1"
    assert baseline["spark.sql.shuffle.partitions"] == "96"
    assert benchmark_skew.STRATEGY_DESCRIPTIONS["baseline_default"]["join_mode"] == "sort_merge"

    aqe = benchmark_skew.strategy_spark_config("aqe_skew_join", 96)
    assert aqe["spark.sql.adaptive.enabled"] == "true"
    assert aqe["spark.sql.adaptive.skewJoin.enabled"] == "true"
    assert aqe["spark.sql.adaptive.skewJoin.skewedPartitionFactor"] == "2.0"
    assert aqe["spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes"] == "16m"
    assert aqe["spark.sql.autoBroadcastJoinThreshold"] == "-1"
    assert benchmark_skew.STRATEGY_DESCRIPTIONS["aqe_skew_join"]["join_mode"] == "sort_merge"

    broadcast = benchmark_skew.strategy_spark_config("broadcast_join", 48)
    assert broadcast["spark.sql.adaptive.enabled"] == "false"
    assert broadcast["spark.sql.autoBroadcastJoinThreshold"] == "-1"
    assert broadcast["spark.sql.shuffle.partitions"] == "48"
    assert benchmark_skew.STRATEGY_DESCRIPTIONS["broadcast_join"]["explicit_broadcast"] is True

    salted = benchmark_skew.strategy_spark_config("salted_join", 96)
    assert salted["spark.sql.adaptive.enabled"] == "false"
    assert benchmark_skew.STRATEGY_DESCRIPTIONS["salted_join"]["join_mode"] == "salted"
    with pytest.raises(ValueError):
        benchmark_skew.strategy_spark_config("not_a_strategy", 96)


def test_benchmark_result_signature_and_parity_protocol() -> None:
    rows = [
        {
            "category": "Fashion",
            "subcategory": "Fashion / Line 1",
            "line_count": 120,
            "total_quantity": 360,
            "gross_revenue": "1234.50",
            "net_revenue": "1100.1250",
            "total_margin": "500.0625",
        },
        {
            "category": "Beauty",
            "subcategory": "Beauty / Line 2",
            "line_count": 30,
            "total_quantity": 75,
            "gross_revenue": "300.00",
            "net_revenue": "280.0000",
            "total_margin": "100.0000",
        },
    ]
    first = benchmark_skew.compute_result_signature(rows)
    second = benchmark_skew.compute_result_signature(list(reversed(rows)))
    assert first == second
    assert first["result_row_count"] == 150
    assert first["group_row_count"] == 2
    assert first["total_gross_revenue"] == "1534.50"
    assert len(first["total_revenue_checksum_sha256"]) == 64
    assert len(first["row_checksum_sha256"]) == 64

    changed_rows = copy.deepcopy(rows)
    changed_rows[0]["gross_revenue"] = "1234.51"
    changed = benchmark_skew.compute_result_signature(changed_rows)
    assert changed["total_revenue_checksum_sha256"] != first["total_revenue_checksum_sha256"]
    assert changed["row_checksum_sha256"] != first["row_checksum_sha256"]

    runs = []
    for iteration, wall in enumerate((10.0, 10.5, 11.5)):
        runs.append(
            {
                "iteration": iteration,
                "wall_clock_seconds": wall,
                "metrics": {
                    "shuffle_read_bytes": 1000 + iteration,
                    "shuffle_remote_bytes_read": 700,
                    "shuffle_local_bytes_read": 300,
                    "shuffle_write_bytes": 500,
                    "memory_bytes_spilled": 0,
                    "disk_bytes_spilled": 0,
                    "jvm_gc_time_ms": 100,
                    "gc_time_ratio_pct": 5.0,
                    "task_duration_p50_ms": 100.0,
                    "task_duration_p95_ms": 300.0,
                    "task_duration_max_ms": 400.0,
                    "task_max_to_median_ratio": 4.0,
                },
                "result": first,
            }
        )
    summary = benchmark_skew.summarize_strategy_runs(runs)
    assert summary["iterations"] == 3
    assert summary["elapsed_seconds_median"] == 10.5
    assert summary["elapsed_seconds_p95"] == 11.5
    assert summary["shuffle_read_bytes_median"] == 1001.0
    assert summary["result_row_count"] == 150
    assert summary["total_revenue_checksum_sha256"] == first["total_revenue_checksum_sha256"]

    strategy_receipts = {
        "baseline_default": {"iterations": runs},
        "aqe_skew_join": {"iterations": runs},
        "broadcast_join": {"iterations": runs},
    }
    protocol = benchmark_skew.build_parity_protocol(
        strategies=("baseline_default", "aqe_skew_join", "broadcast_join"),
        iterations=3,
        warmups=1,
        shuffle_partitions=96,
        strategy_receipts=strategy_receipts,
    )
    assert protocol["parity"] == "PASS"
    assert protocol["cache_cleared_between_runs"] is True
    assert protocol["parity_checks"]["result_row_count"] == 150

    bad_receipts = copy.deepcopy(strategy_receipts)
    bad_receipts["aqe_skew_join"]["iterations"][0]["result"] = changed
    failed_protocol = benchmark_skew.build_parity_protocol(
        strategies=("baseline_default", "aqe_skew_join", "broadcast_join"),
        iterations=3,
        warmups=1,
        shuffle_partitions=96,
        strategy_receipts=bad_receipts,
    )
    assert failed_protocol["parity"] == "FAIL"


# ---------------------------------------------------------------------------
# Live-only run_timed_iteration regressions (fake Spark, no local pyspark)
# ---------------------------------------------------------------------------


class _FakeResultRow:
    def __init__(self, record: dict[str, Any]) -> None:
        self._record = record

    def asDict(self, recursive: bool = True) -> dict[str, Any]:
        return dict(self._record)


class _FakeJobInfo:
    stageIds = [7]


class _FakeStatusTracker:
    def getJobIdsForGroup(self, group: str) -> list[int]:
        return [3]

    def getJobInfo(self, job_id: int) -> _FakeJobInfo:
        return _FakeJobInfo()


class _FakeSparkContext:
    """Mirrors real PySpark 3.5: setJobGroup returns None (not a context
    manager), there is no Python clearJobGroup or removeLocalProperty, and
    job-group local properties are cleared via setLocalProperty(key, None)."""

    def __init__(self) -> None:
        self.groups: list[tuple[str, str, bool]] = []
        self.local_properties: list[tuple[str, Any]] = []
        self.uiWebUrl = "http://master-node:4040"
        self.applicationId = "app-test-1"

    def setJobGroup(
        self, group: str, description: str, interruptOnCancel: bool = False
    ) -> None:
        self.groups.append((group, description, interruptOnCancel))
        return None

    def setLocalProperty(self, key: str, value: Any) -> None:
        self.local_properties.append((key, value))

    def statusTracker(self) -> _FakeStatusTracker:
        return _FakeStatusTracker()


def test_fake_spark_context_mirrors_real_pyspark_35_surface() -> None:
    context = _FakeSparkContext()
    assert not hasattr(context, "clearJobGroup")
    assert not hasattr(context, "removeLocalProperty")
    assert hasattr(context, "setLocalProperty")


class _FakeCatalog:
    def clearCache(self) -> None:
        return None


class _FakeRead:
    def parquet(self, uri: str) -> object:
        return object()


class _FakeSpark:
    def __init__(self) -> None:
        self.sparkContext = _FakeSparkContext()
        self.catalog = _FakeCatalog()
        self.read = _FakeRead()


class _FakeQuery:
    def collect(self) -> list[_FakeResultRow]:
        return [
            _FakeResultRow(
                {
                    "category": "Fashion",
                    "subcategory": "Fashion / Line 1",
                    "line_count": 150,
                    "total_quantity": 450,
                    "gross_revenue": "1534.50",
                    "net_revenue": "1400.1250",
                    "total_margin": "600.0625",
                }
            )
        ]


def test_rest_base_url_candidates_localhost_fallback() -> None:
    assert benchmark_skew._rest_base_url_candidates("http://master-node:4040") == [
        "http://master-node:4040",
        "http://localhost:4040",
    ]
    assert benchmark_skew._rest_base_url_candidates("http://master-node:4041/") == [
        "http://master-node:4041",
        "http://localhost:4041",
    ]
    assert benchmark_skew._rest_base_url_candidates("http://master-node") == [
        "http://master-node",
        "http://localhost:4040",
    ]
    assert benchmark_skew._rest_base_url_candidates("http://localhost:4040") == [
        "http://localhost:4040"
    ]


def test_run_timed_iteration_job_group_and_rest_fallback(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        benchmark_skew, "apply_strategy_spark_config", lambda *a, **k: None
    )
    monkeypatch.setattr(
        benchmark_skew, "build_join_aggregate", lambda *a, **k: _FakeQuery()
    )
    seen_urls: list[str] = []

    def fake_collect(base_url: str, app_id: str, stage_ids: Any, timeout: float = 30.0) -> dict[str, Any]:
        seen_urls.append(base_url)
        if "master-node" in base_url:
            raise benchmark_skew.MetricsCollectorError("proxy UI unreachable")
        return {"stage_count": 1}

    monkeypatch.setattr(benchmark_skew, "_collect_metrics_with_retry", fake_collect)
    spark = _FakeSpark()
    run = benchmark_skew.run_timed_iteration(
        spark,
        {"order_items_uri": "gs://bucket/input/items", "dim_products_uri": "gs://bucket/input/dim"},
        "baseline_default",
        0,
        shuffle_partitions=96,
        salt_factor=16,
        rest_base_url=None,
    )
    assert spark.sparkContext.groups == [
        (
            "dataforge-v11-baseline_default-iter-0",
            "DataForge v1.1 baseline_default iteration 0",
            False,
        )
    ]
    assert spark.sparkContext.local_properties == [
        ("spark.jobGroup.id", None),
        ("spark.jobGroup.description", None),
        ("spark.jobGroup.interruptOnCancel", None),
    ]
    assert seen_urls[0].startswith("http://master-node:4040")
    assert seen_urls[-1] == "http://localhost:4040"
    assert run["metrics"] == {"stage_count": 1}
    assert run["result"]["result_row_count"] == 150


class _FakeHadoopPath:
    def __init__(self, uri: str) -> None:
        self._uri = uri

    def getFileSystem(self, conf: Any) -> "_FakeHadoopFS":
        return _FakeHadoopFS()


class _FakeHadoopStream:
    def __init__(self) -> None:
        self.data: bytes | None = None
        self.flushed = False
        self.closed = False

    def write(self, payload: Any) -> None:
        self.data = payload

    def flush(self) -> None:
        self.flushed = True

    def close(self) -> None:
        self.closed = True


class _FakeHadoopFS:
    stream = _FakeHadoopStream()

    def create(self, path: _FakeHadoopPath, overwrite: bool) -> _FakeHadoopStream:
        assert overwrite is True
        return _FakeHadoopFS.stream


class _FakeJvmFsModule:
    Path = _FakeHadoopPath


class _FakeJvmHadoop:
    fs = _FakeJvmFsModule()


class _FakeJvmApache:
    hadoop = _FakeJvmHadoop()


class _FakeJvmOrg:
    apache = _FakeJvmApache()


class _FakeJvm:
    org = _FakeJvmOrg()


class _FakeJsc:
    def hadoopConfiguration(self) -> object:
        return object()


class _FakeWriteSparkContext:
    _jvm = _FakeJvm()
    _jsc = _FakeJsc()


class _FakeWriteSpark:
    sparkContext = _FakeWriteSparkContext()


def test_write_text_uri_gs_writes_bytes_and_flushes() -> None:
    _FakeHadoopFS.stream = _FakeHadoopStream()
    benchmark_skew.write_text_uri(
        _FakeWriteSpark(), "gs://bucket/receipts/r.json", '{"a": 1}'
    )
    stream = _FakeHadoopFS.stream
    assert stream.data == b'{"a": 1}'
    assert isinstance(stream.data, bytes)
    assert stream.flushed is True
    assert stream.closed is True


# ---------------------------------------------------------------------------
# FinOps exact math tests
# ---------------------------------------------------------------------------


N2_HOURLY = 4 * 0.031611 + 16 * 0.004237
E2_HOURLY = 4 * 0.021811 + 16 * 0.002923


def test_finops_default_shape_exact_math_and_ceiling_envelope() -> None:
    assert N2_HOURLY == pytest.approx(0.194236, abs=1e-12)
    result = finops_cost.calculate_run_cost(runtime_minutes=15.0, rows=20_000_000)
    expected_hour = N2_HOURLY * 3 + 12 * 0.01 + (150 * 0.04 / 730.0)
    assert result["components_usd_per_hour"]["master_compute"] == pytest.approx(
        N2_HOURLY, abs=1e-7
    )
    assert result["components_usd_per_hour"]["primary_workers_compute"] == pytest.approx(
        N2_HOURLY * 2, abs=1e-7
    )
    assert result["components_usd_per_hour"]["dataproc_surcharge"] == pytest.approx(
        0.12, abs=1e-7
    )
    assert result["components_usd_per_hour"]["total"] == pytest.approx(
        expected_hour, abs=1e-7
    )
    assert result["hourly_rate_usd"] == pytest.approx(expected_hour, abs=1e-7)
    assert result["usd_per_minute"] == pytest.approx(expected_hour / 60.0, abs=1e-7)
    assert result["usd_per_run"] == pytest.approx(expected_hour * 0.25, abs=1e-7)
    assert result["usd_per_10m_rows"] == pytest.approx(
        expected_hour * 0.25 * 0.5, abs=1e-7
    )
    assert result["usd_per_10m_rows"] * 2 == pytest.approx(result["usd_per_run"], abs=1e-6)
    assert result["currency"] == "USD"
    assert result["cluster_shape"]["total_vcpus"] == 12
    assert result["cluster_shape"]["total_disk_gb"] == 150

    two_hour_ceiling = expected_hour * 2.0
    assert 1.0 <= two_hour_ceiling <= 2.0
    assert 0.10 <= result["usd_per_run"] <= 0.30


def test_finops_spot_workers_discount_and_surcharge() -> None:
    result = finops_cost.calculate_run_cost(
        runtime_minutes=15.0,
        rows=20_000_000,
        worker_count=2,
        spot_worker_count=2,
    )
    spot_on_demand = N2_HOURLY * 2
    spot_compute = spot_on_demand * 0.40
    expected_hour = N2_HOURLY + N2_HOURLY * 2 + spot_compute + 20 * 0.01 + (
        250 * 0.04 / 730.0
    )
    components = result["components_usd_per_hour"]
    assert result["cluster_shape"]["total_vcpus"] == 20
    assert result["cluster_shape"]["total_disk_gb"] == 250
    assert components["spot_workers_on_demand_compute"] == pytest.approx(
        spot_on_demand, abs=1e-7
    )
    assert components["spot_workers_compute"] == pytest.approx(spot_compute, abs=1e-7)
    assert components["spot_savings_vs_on_demand"] == pytest.approx(
        spot_on_demand - spot_compute, abs=1e-7
    )
    assert components["compute_total"] == pytest.approx(
        N2_HOURLY + N2_HOURLY * 2 + spot_compute, abs=1e-7
    )
    assert components["dataproc_surcharge"] == pytest.approx(0.20, abs=1e-7)
    assert result["dataproc_surcharge"]["usd_per_run"] == pytest.approx(
        0.20 * 0.25, abs=1e-7
    )
    assert components["total"] == pytest.approx(expected_hour, abs=1e-7)
    assert result["spot_savings"]["savings_pct_vs_on_demand_spot_workers"] == 60.0
    assert result["spot_savings"]["savings_pct_vs_all_on_demand_compute"] == pytest.approx(
        24.0, abs=1e-6
    )
    assert result["usd_per_minute"] == pytest.approx(expected_hour / 60.0, abs=1e-7)


def test_finops_e2_shape_validation_and_cli(capsys: pytest.CaptureFixture[str]) -> None:
    assert E2_HOURLY == pytest.approx(0.134012, abs=1e-12)
    e2 = finops_cost.calculate_run_cost(
        runtime_minutes=10.0,
        rows=50_000_000,
        master_machine_type="e2-standard-4",
        worker_machine_type="e2-standard-4",
        staging_gb=20.0,
    )
    expected_hour = E2_HOURLY * 3 + 12 * 0.01 + 150 * 0.04 / 730.0 + 20 * 0.02 / 730.0
    assert e2["hourly_rate_usd"] == pytest.approx(expected_hour, abs=1e-6)
    assert e2["components_usd_per_hour"]["gcs_standard_staging"] == pytest.approx(
        20 * 0.02 / 730.0, abs=1e-7
    )

    for kwargs in (
        {"runtime_minutes": 0.0, "rows": 100},
        {"runtime_minutes": 15.0, "rows": 0},
        {"runtime_minutes": 15.0, "rows": 100, "worker_count": 4, "spot_worker_count": 3},
        {"runtime_minutes": 15.0, "rows": 100, "worker_count": 0, "spot_worker_count": 0},
        {"runtime_minutes": 15.0, "rows": 100, "worker_count": 1, "spot_discount": 1.0},
        {
            "runtime_minutes": 15.0,
            "rows": 100,
            "worker_count": 1,
            "worker_machine_type": "n2-standard-8",
        },
    ):
        with pytest.raises(ValueError):
            finops_cost.calculate_run_cost(**kwargs)

    exit_code = finops_cost.main(
        ["--runtime-minutes", "15", "--rows", "20000000", "--worker-count", "2"]
    )
    assert exit_code == 0
    output = json.loads(capsys.readouterr().out)
    assert output["usd_per_10m_rows"] == pytest.approx(0.0888659, abs=1e-7)


# ---------------------------------------------------------------------------
# Report renderer fail-closed tests
# ---------------------------------------------------------------------------


def _complete_receipt() -> dict[str, Any]:
    metrics = {
        "stage_count": 3,
        "shuffle_read_bytes": 130240,
        "shuffle_remote_bytes_read": 107168,
        "shuffle_local_bytes_read": 23072,
        "shuffle_write_bytes": 41536,
        "memory_bytes_spilled": 9600,
        "disk_bytes_spilled": 4800,
        "executor_run_time_ms": 10300,
        "jvm_gc_time_ms": 1060,
        "gc_time_ratio_pct": 10.291,
        "task_duration_p50_ms": 2000.0,
        "task_duration_p95_ms": 9000.0,
        "task_duration_max_ms": 9000.0,
        "task_max_to_median_ratio": 4.5,
    }
    result = {
        "result_row_count": 20_000_000,
        "group_row_count": 5,
        "total_gross_revenue": "123456.78",
        "total_net_revenue": "111111.12",
        "total_margin": "55555.56",
        "total_revenue_checksum_sha256": HEX64_A,
        "row_checksum_sha256": HEX64_B,
    }
    runs = [
        {
            "iteration": iteration,
            "wall_clock_seconds": 10.0 + iteration * 0.5,
            "metrics": copy.deepcopy(metrics),
            "result": copy.deepcopy(result),
        }
        for iteration in range(3)
    ]
    summary = {
        "iterations": 3,
        "elapsed_seconds_median": 10.5,
        "elapsed_seconds_p95": 11.0,
        "shuffle_read_bytes_median": metrics["shuffle_read_bytes"],
        "shuffle_remote_bytes_read_median": metrics["shuffle_remote_bytes_read"],
        "shuffle_local_bytes_read_median": metrics["shuffle_local_bytes_read"],
        "shuffle_write_bytes_median": metrics["shuffle_write_bytes"],
        "memory_bytes_spilled_median": metrics["memory_bytes_spilled"],
        "disk_bytes_spilled_median": metrics["disk_bytes_spilled"],
        "jvm_gc_time_ms_median": metrics["jvm_gc_time_ms"],
        "gc_time_ratio_pct_median": metrics["gc_time_ratio_pct"],
        "task_duration_p50_ms_median": metrics["task_duration_p50_ms"],
        "task_duration_p95_ms_median": metrics["task_duration_p95_ms"],
        "task_duration_max_ms_median": metrics["task_duration_max_ms"],
        "task_max_to_median_ratio_median": metrics["task_max_to_median_ratio"],
        "result_row_count": result["result_row_count"],
        "total_revenue_checksum_sha256": result["total_revenue_checksum_sha256"],
        "row_checksum_sha256": result["row_checksum_sha256"],
    }
    strategies: dict[str, Any] = {}
    for name in report_renderer.REQUIRED_STRATEGIES:
        strategies[name] = {
            "config": {
                "description": benchmark_skew.STRATEGY_DESCRIPTIONS[name]["description"],
                "aqe_enabled": benchmark_skew.STRATEGY_DESCRIPTIONS[name]["aqe_enabled"],
            },
            "iterations": copy.deepcopy(runs),
            "summary": copy.deepcopy(summary),
        }
    finops = finops_cost.calculate_run_cost(runtime_minutes=15.0, rows=20_000_000)
    return {
        "schema_version": report_renderer.SCHEMA_VERSION,
        "status": "COMPLETE",
        "generated_at_utc": "2026-12-22T00:15:00Z",
        "environment": {
            "cluster_name": CLUSTER_NAME,
            "project_id": PROJECT_ID,
            "region": "us-central1",
            "image_version": "2.2-debian12",
            "spark_version": "3.5.9",
            "application_id": "app-20261222-0001",
            "master": "yarn",
        },
        "dataset": {
            "staging_uri": "gs://" + BUCKET_NAME,
            "rows": 20_000_000,
            "products": 5_000,
            "seed": 42,
            "top1_product_id": "P000001",
            "expected_top1_share": 0.158334,
            "expected_top10_share": 0.424177,
            "distribution": "deterministic_m6_skew_profile_5k_products",
        },
        "protocol": {
            "iterations": 3,
            "warmups": 1,
            "strategies": list(report_renderer.REQUIRED_STRATEGIES),
            "shuffle_partitions": 96,
            "cache_cleared_between_runs": True,
            "parity": "PASS",
            "parity_checks": {
                "result_row_count": result["result_row_count"],
                "total_revenue_checksum_sha256": result["total_revenue_checksum_sha256"],
                "row_checksum_sha256": result["row_checksum_sha256"],
            },
        },
        "strategies": strategies,
        "finops": finops,
    }


def test_report_renderer_accepts_complete_receipt_and_final_markdown() -> None:
    receipt = _complete_receipt()
    assert report_renderer.validate_receipt(receipt) == []
    markdown = report_renderer.render_markdown(receipt, final=True)
    assert "STATUS:** COMPLETE" in markdown
    assert "DataForge v1.1 Distributed Dataproc Spark Skew Benchmark" in markdown
    for name in report_renderer.REQUIRED_STRATEGIES:
        assert name in markdown
    assert "FinOps cost estimate" in markdown
    assert "USD per minute" in markdown
    assert "PENDING_LIVE_RUN" not in markdown
    assert HEX64_A[:16] in markdown


def test_report_renderer_fails_closed_on_missing_and_placeholder_data() -> None:
    missing = _complete_receipt()
    del missing["finops"]["usd_per_run"]
    errors = report_renderer.validate_receipt(missing)
    assert any("finops.usd_per_run is missing" in error for error in errors)
    with pytest.raises(report_renderer.ReportValidationError):
        report_renderer.render_markdown(missing, final=True)
    draft = report_renderer.render_markdown(missing, final=False)
    assert "DRAFT / INCOMPLETE" in draft

    placeholder = _complete_receipt()
    placeholder["environment"]["spark_version"] = "TBD"
    placeholder["dataset"]["staging_uri"] = "ready_for_post_d14_live_run"
    placeholder_errors = report_renderer.validate_receipt(placeholder)
    assert any("placeholder" in error for error in placeholder_errors)
    with pytest.raises(report_renderer.ReportValidationError):
        report_renderer.render_markdown(placeholder, final=True)

    parity_fail = _complete_receipt()
    parity_fail["protocol"]["parity"] = "FAIL"
    parity_fail["strategies"]["broadcast_join"]["iterations"][0]["result"][
        "result_row_count"
    ] = 19_999_999
    parity_errors = report_renderer.validate_receipt(parity_fail)
    assert any("parity" in error for error in parity_errors)
    assert any("result_row_count mismatch" in error for error in parity_errors)
    with pytest.raises(report_renderer.ReportValidationError):
        report_renderer.render_markdown(parity_fail, final=True)

    bad_checksum = _complete_receipt()
    bad_checksum["strategies"]["baseline_default"]["summary"][
        "total_revenue_checksum_sha256"
    ] = "not-a-sha256"
    checksum_errors = report_renderer.validate_receipt(bad_checksum)
    assert any("sha256" in error for error in checksum_errors)
    with pytest.raises(report_renderer.ReportValidationError):
        report_renderer.render_markdown(bad_checksum, final=True)


def _tamper_iteration_row_checksum(receipt: dict[str, Any]) -> None:
    receipt["strategies"]["baseline_default"]["iterations"][0]["result"][
        "row_checksum_sha256"
    ] = "b" * 64


def _tamper_summary_revenue_checksum(receipt: dict[str, Any]) -> None:
    receipt["strategies"]["baseline_default"]["summary"][
        "total_revenue_checksum_sha256"
    ] = "c" * 64


def _tamper_summary_result_row_count(receipt: dict[str, Any]) -> None:
    receipt["strategies"]["baseline_default"]["summary"]["result_row_count"] = 999999


def _tamper_summary_row_checksum(receipt: dict[str, Any]) -> None:
    receipt["strategies"]["baseline_default"]["summary"]["row_checksum_sha256"] = "d" * 64


def _tamper_parity_row_checksum(receipt: dict[str, Any]) -> None:
    receipt["protocol"]["parity_checks"]["row_checksum_sha256"] = "e" * 64


@pytest.mark.parametrize(
    ("mutator", "expected_fragment"),
    [
        pytest.param(
            _tamper_iteration_row_checksum,
            "row_checksum_sha256",
            id="iteration-row-checksum-flip",
        ),
        pytest.param(
            _tamper_summary_revenue_checksum,
            "summary.total_revenue_checksum_sha256",
            id="summary-revenue-checksum",
        ),
        pytest.param(
            _tamper_summary_result_row_count,
            "summary.result_row_count",
            id="summary-result-row-count",
        ),
        pytest.param(
            _tamper_summary_row_checksum,
            "summary.row_checksum_sha256",
            id="summary-row-checksum",
        ),
        pytest.param(
            _tamper_parity_row_checksum,
            "parity_checks.row_checksum_sha256",
            id="parity-row-checksum",
        ),
    ],
)
def test_report_renderer_rejects_row_checksum_and_summary_tampering(
    mutator: Callable[[dict[str, Any]], None], expected_fragment: str
) -> None:
    receipt = _complete_receipt()
    mutator(receipt)
    errors = report_renderer.validate_receipt(receipt)
    assert errors
    assert any(expected_fragment in error for error in errors), errors
    with pytest.raises(report_renderer.ReportValidationError):
        report_renderer.render_markdown(receipt, final=True)


def test_report_renderer_cli_final_exit_codes(tmp_path: Path) -> None:
    renderer_script = LAB_DIR / "report_renderer.py"
    complete_path = tmp_path / "complete_receipt.json"
    complete_path.write_text(json.dumps(_complete_receipt()), encoding="utf-8")
    out_path = tmp_path / "final.md"
    completed = subprocess.run(
        [
            sys.executable,
            str(renderer_script),
            "--receipt",
            str(complete_path),
            "--out",
            str(out_path),
            "--final",
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert completed.returncode == 0, completed.stdout + completed.stderr
    assert "PASS: final Markdown report rendered" in completed.stdout
    assert out_path.is_file()
    assert "STATUS:** COMPLETE" in out_path.read_text(encoding="utf-8")

    incomplete = _complete_receipt()
    del incomplete["strategies"]["aqe_skew_join"]
    incomplete_path = tmp_path / "incomplete_receipt.json"
    incomplete_path.write_text(json.dumps(incomplete), encoding="utf-8")
    rejected_out = tmp_path / "should_not_exist.md"
    rejected = subprocess.run(
        [
            sys.executable,
            str(renderer_script),
            "--receipt",
            str(incomplete_path),
            "--out",
            str(rejected_out),
            "--final",
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert rejected.returncode == 1
    assert "FAIL" in rejected.stderr
    assert not rejected_out.exists()
