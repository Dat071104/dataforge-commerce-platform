"""Offline static and bootstrap tests for M5.1 soak Terraform and VM overlay."""

from __future__ import annotations

import base64
import json
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch
from zoneinfo import ZoneInfo

import pytest

from deploy.airflow_vm.m5_soak import bootstrap_soak, secret_command_soak

ROOT = Path(__file__).resolve().parents[2]
SOAK_TF = ROOT / "cloud" / "terraform" / "soak"
AIRFLOW_VM_TF = ROOT / "cloud" / "terraform" / "airflow_vm"
SOAK_DEPLOY = ROOT / "deploy" / "airflow_vm" / "m5_soak"


def _extract_resource_block(tf_text: str, resource_type: str, resource_name: str) -> str:
    pattern = re.compile(
        rf'resource\s+"{re.escape(resource_type)}"\s+"{re.escape(resource_name)}"\s*\{{',
        re.MULTILINE,
    )
    match = pattern.search(tf_text)
    assert match is not None, f"missing {resource_type}.{resource_name}"
    depth = 1
    pos = match.end()
    while pos < len(tf_text) and depth > 0:
        if tf_text[pos] == "{":
            depth += 1
        elif tf_text[pos] == "}":
            depth -= 1
        pos += 1
    return tf_text[match.start() : pos]


def _parse_tfvars_strings(path: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        match = re.match(r'^\s*([a-z0-9_]+)\s*=\s*"([^"]*)"', line)
        if match:
            values[match.group(1)] = match.group(2)
    return values


def _count_ict_starts(t0_utc: str, e_utc: str, hour_ict: int = 8, minute_ict: int = 15) -> int:
    start = datetime.fromisoformat(t0_utc.replace("Z", "+00:00"))
    end = datetime.fromisoformat(e_utc.replace("Z", "+00:00"))
    tz = ZoneInfo("Asia/Ho_Chi_Minh")
    day = start.astimezone(tz).date() - timedelta(days=1)
    end_day = end.astimezone(tz).date() + timedelta(days=1)
    count = 0
    while day <= end_day:
        candidate_utc = datetime(
            day.year, day.month, day.day, hour_ict, minute_ict, tzinfo=tz
        ).astimezone(timezone.utc)
        if start <= candidate_utc < end:
            count += 1
        day += timedelta(days=1)
    return count


def test_f1_iap_allow_firewall_outranks_deny_rule_in_both_roots() -> None:
    soak_net = (SOAK_TF / "network_vm.tf").read_text(encoding="utf-8")
    allow_block = _extract_resource_block(soak_net, "google_compute_firewall", "allow_iap")
    deny_block = _extract_resource_block(soak_net, "google_compute_firewall", "deny_public_admin")
    allow_prio = int(re.search(r"priority\s*=\s*(\d+)", allow_block).group(1))  # type: ignore[union-attr]
    deny_prio = int(re.search(r"priority\s*=\s*(\d+)", deny_block).group(1))  # type: ignore[union-attr]
    assert allow_prio < deny_prio
    assert '"22"' in allow_block and '"8080"' in allow_block
    assert '"22"' in deny_block and '"8080"' in deny_block

    w7_main = (AIRFLOW_VM_TF / "main.tf").read_text(encoding="utf-8")
    w7_allow = _extract_resource_block(w7_main, "google_compute_firewall", "airflow_iap")
    w7_deny = _extract_resource_block(w7_main, "google_compute_firewall", "airflow_deny_public_admin")
    w7_allow_prio = int(re.search(r"priority\s*=\s*(\d+)", w7_allow).group(1))  # type: ignore[union-attr]
    w7_deny_prio = int(re.search(r"priority\s*=\s*(\d+)", w7_deny).group(1))  # type: ignore[union-attr]
    assert w7_allow_prio < w7_deny_prio


def test_f3_example_schedule_has_exact_14_starts_and_derived_r_and_budget() -> None:
    tfvars = _parse_tfvars_strings(SOAK_TF / "terraform.tfvars.example")
    t0 = tfvars["t0_timestamp"]
    e = tfvars["e_timestamp"]
    r = tfvars["r_timestamp"]
    assert _count_ict_starts(t0, e) == 14

    t0_dt = datetime.fromisoformat(t0.replace("Z", "+00:00"))
    e_dt = datetime.fromisoformat(e.replace("Z", "+00:00"))
    r_dt = datetime.fromisoformat(r.replace("Z", "+00:00"))
    assert e_dt - t0_dt == timedelta(days=14)
    assert r_dt - t0_dt == timedelta(days=21)
    assert tfvars["ttl_label"] == r_dt.date().isoformat()

    soak_main = (SOAK_TF / "main.tf").read_text(encoding="utf-8")
    assert 'timeadd(var.t0_timestamp, "336h")' in soak_main
    assert 'timeadd(var.t0_timestamp, "504h")' in soak_main
    soak_budget = (SOAK_TF / "budget.tf").read_text(encoding="utf-8")
    assert "local.budget_period_start_date" in soak_budget
    assert "local.budget_period_end_date" in soak_budget

    w7_example = (AIRFLOW_VM_TF / "terraform.tfvars.example").read_text(encoding="utf-8")
    exp_match = re.search(r'schedule_expiration_time\s*=\s*"([^"]+)"', w7_example)
    assert exp_match is not None
    assert _count_ict_starts("2026-12-05T00:00:00Z", exp_match.group(1)) == 14


def test_f4_f8_f10_f11_f12_soak_terraform_hardening() -> None:
    iam_tf = (SOAK_TF / "iam.tf").read_text(encoding="utf-8")
    assert "roles/run.developer" not in iam_tf
    assert "roles/storage.objectUser" not in iam_tf
    assert "roles/storage.objectCreator" in iam_tf
    assert "roles/storage.objectViewer" in iam_tf
    assert '"run.jobs.run"' in iam_tf
    assert '"run.executions.get"' in iam_tf
    assert "var.enable_weather_overrides_for_drill" in iam_tf

    net_tf = (SOAK_TF / "network_vm.tf").read_text(encoding="utf-8")
    nat_block = _extract_resource_block(net_tf, "google_compute_router_nat", "soak")
    assert 'name                               = "dataforge-m5-${var.run_token}"' in nat_block
    vm_block = _extract_resource_block(net_tf, "google_compute_instance", "soak_airflow")
    assert "labels = local.common_labels" in vm_block
    assert "initialize_params {\n      image  = var.boot_image\n      size   = 20\n      type   = \"pd-balanced\"\n      labels = local.common_labels" in vm_block

    mon_tf = (SOAK_TF / "monitoring.tf").read_text(encoding="utf-8")
    assert 'duration = "93600s"' in mon_tf
    assert 'duration = "86400s"' not in mon_tf

    soak_vars = (SOAK_TF / "variables.tf").read_text(encoding="utf-8")
    assert "ephemeral   = true" in soak_vars
    w7_vars = (AIRFLOW_VM_TF / "variables.tf").read_text(encoding="utf-8")
    assert "ephemeral   = true" in w7_vars


def test_f2_soak_vm_overlay_startup_and_bootstrap_contracts(tmp_path: Path) -> None:
    soak_main = (SOAK_TF / "main.tf").read_text(encoding="utf-8")
    assert "deploy/airflow_vm/m5_soak/startup_soak.sh" in soak_main

    startup_sh = (SOAK_DEPLOY / "startup_soak.sh").read_text(encoding="utf-8")
    assert "/dev/disk/by-id/google-dataforge-soak-data" in startup_sh
    assert "mkfs.ext4" in startup_sh
    assert "/mnt/disks/dataforge-soak-data" in startup_sh
    assert "dataforge-week7" not in startup_sh

    compose_yaml = (SOAK_DEPLOY / "compose.soak.yaml").read_text(encoding="utf-8")
    assert "DATAFORGE_PG_DATA_DIR:-/mnt/disks/dataforge-soak-data/pgdata" in compose_yaml
    assert "init_pg_dbs.py" in compose_yaml
    assert "source_db_password" in compose_yaml

    assert bootstrap_soak.secret_ids_for_token("m5token1") == {
        "AIRFLOW_FERNET_KEY": "m5-m5token1-fernet",
        "POSTGRES_PASSWORD": "m5-m5token1-metadata-db-password",
        "AIRFLOW_ADMIN_PASSWORD": "m5-m5token1-admin-password",
        "SOURCE_DB_PASSWORD": "m5-m5token1-source-db-password",
    }

    valid_img = "us-central1-docker.pkg.dev/demo-project/dataforge-m5-m5token1/airflow@sha256:" + ("a" * 64)
    bootstrap_soak.validate_soak_image(valid_img, "demo-project", "m5token1")
    with pytest.raises(bootstrap_soak.SoakBootstrapError):
        bootstrap_soak.validate_soak_image(
            valid_img.replace("dataforge-m5-m5token1", "dataforge-week7"),
            "demo-project",
            "m5token1",
        )

    assert bootstrap_soak._is_mountpoint(
        "/dev/sdb /mnt/disks/dataforge-soak-data ext4 rw 0 0\ntmpfs /run tmpfs rw 0 0",
        "/mnt/disks/dataforge-soak-data",
    )
    assert not bootstrap_soak._is_mountpoint(
        "tmpfs /run tmpfs rw 0 0",
        "/mnt/disks/dataforge-soak-data",
    )

    secret_values = {
        "AIRFLOW_FERNET_KEY": base64.urlsafe_b64encode(b"s" * 32).decode("ascii"),
        "POSTGRES_PASSWORD": "pg_secret_payload_" + ("p" * 30),
        "AIRFLOW_ADMIN_PASSWORD": "adm_secret_payload_" + ("x" * 29),
        "SOURCE_DB_PASSWORD": "src_secret_payload_" + ("d" * 29),
    }
    bootstrap_soak._validate_secrets(secret_values)
    secret_dir = tmp_path / "secrets"
    bootstrap_soak._write_secret_files(secret_values, secret_dir)
    assert {p.name for p in secret_dir.iterdir()} == {
        "fernet_key",
        "metadata_db_password",
        "admin_password",
        "source_db_password",
    }
    env = bootstrap_soak._compose_environment(
        project_id="demo-project",
        email="dataforge-m5-airflow-m5token1@demo-project.iam.gserviceaccount.com",
        image=valid_img,
        run_token="m5token1",
        cloud_enabled="false",
    )
    assert env["DATAFORGE_PG_DATA_DIR"] == "/mnt/disks/dataforge-soak-data/pgdata"
    assert all(val not in json.dumps(env) for val in secret_values.values())
    bootstrap_soak._remove_secret_files(secret_dir)
    assert not secret_dir.exists()

    with patch.object(secret_command_soak, "SECRET_ROOT", secret_dir):
        secret_dir.mkdir()
        (secret_dir / "source_db_password").write_text(
            "mySecretSourcePass1234567890abcdef", encoding="utf-8"
        )
        assert (
            secret_command_soak._read_secret("source-db-password")
            == "mySecretSourcePass1234567890abcdef"
        )
