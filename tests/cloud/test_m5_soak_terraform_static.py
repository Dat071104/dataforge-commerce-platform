"""Offline static and bootstrap tests for M5.1 soak Terraform and VM overlay."""

from __future__ import annotations

import base64
import json
import os
import re
import shutil
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch
from zoneinfo import ZoneInfo

import pytest
import yaml
from psycopg import sql

from deploy.airflow_vm.m5_soak import bootstrap_soak, init_pg_dbs, secret_command_soak
from scripts import m5_check_plan_safety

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
    tf_vars_text = (SOAK_TF / "variables.tf").read_text(encoding="utf-8")
    assert 'default     = false' in tf_vars_text
    assert 'variable "enable_schedule"' in tf_vars_text
    assert 'variable "enable_alert_policies"' in tf_vars_text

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


def test_m5_r_expiration_is_required_and_never_falls_back_to_runtime_time() -> None:
    main_tf = (SOAK_TF / "main.tf").read_text(encoding="utf-8")
    variables_tf = (SOAK_TF / "variables.tf").read_text(encoding="utf-8")
    r_block = re.search(r'variable "r_timestamp"\s*\{(?P<body>.*?)\n\}', variables_tf, re.DOTALL)
    assert r_block is not None
    body = r_block.group("body")
    assert "default" not in body
    assert "nullable    = false" in body
    assert 'r_timestamp     = var.r_timestamp' in main_tf
    assert 'coalesce(var.r_timestamp' not in main_tf
    assert "timeadd(var.t0_timestamp, \"504h\")" in body
    for source in (
        (ROOT / "src" / "dataforge" / "soak" / "live.py").read_text(encoding="utf-8"),
        (ROOT / "cloud" / "jobs" / "m5_weather" / "weather_job.py").read_text(encoding="utf-8"),
    ):
        assert "now() + timedelta(days=21)" not in source


def test_f4_f8_f10_f11_f12_soak_terraform_hardening() -> None:
    iam_tf = (SOAK_TF / "iam.tf").read_text(encoding="utf-8")
    assert "roles/run.developer" not in iam_tf
    assert "roles/storage.objectUser" not in iam_tf
    assert "roles/storage.objectCreator" in iam_tf
    assert "roles/storage.objectViewer" in iam_tf
    assert '"run.jobs.run"' in iam_tf
    assert '"run.executions.get"' in iam_tf
    assert '"run.executions.list"' not in iam_tf
    assert '"run.operations.get"' not in iam_tf
    assert "run.jobs.runWithOverrides" not in iam_tf
    assert "enable_weather_overrides_for_drill" not in (SOAK_TF / "variables.tf").read_text(encoding="utf-8")

    net_tf = (SOAK_TF / "network_vm.tf").read_text(encoding="utf-8")
    nat_block = _extract_resource_block(net_tf, "google_compute_router_nat", "soak")
    assert 'name                               = "dataforge-m5-${var.run_token}"' in nat_block
    vm_block = _extract_resource_block(net_tf, "google_compute_instance", "soak_airflow")
    assert "labels = local.common_labels" in vm_block
    assert "initialize_params {\n      image  = var.boot_image\n      size   = 20\n      type   = \"pd-balanced\"\n      labels = local.common_labels" in vm_block

    mon_tf = (SOAK_TF / "monitoring.tf").read_text(encoding="utf-8")
    assert "condition_prometheus_query_language" in mon_tf
    assert "absent_over_time" in mon_tf
    assert "SOAK_DEADLINE_MISSED" in mon_tf
    assert "t0_epoch_seconds" in mon_tf and "e_epoch_seconds" in mon_tf
    assert 'resource "google_monitoring_alert_policy" "freshness"' not in mon_tf
    assert '"freshness"' not in mon_tf
    assert 'duration = "86400s"' not in mon_tf
    assert 'duration = "93600s"' not in mon_tf
    assert mon_tf.count("enabled      = var.enable_alert_policies") == 3
    assert "enabled      = true" not in mon_tf
    assert "10:05-10:59 Asia/Ho_Chi_Minh" in mon_tf
    assert "FRESHNESS_BREACH.md" in mon_tf

    # Offline VM-off / window-gating simulation against extracted dead-man PromQL semantics.
    t0_dt = datetime(2026, 12, 5, 0, 0, tzinfo=timezone.utc)
    e_dt = t0_dt + timedelta(hours=336)
    ict = ZoneInfo("Asia/Ho_Chi_Minh")

    def _deadman_fires(eval_utc: datetime, heartbeats_utc: list[datetime]) -> bool:
        t = eval_utc.timestamp()
        in_soak = t0_dt.timestamp() <= t < e_dt.timestamp()
        in_window = eval_utc.hour == 3 and eval_utc.minute >= 5
        recent_hb = any(eval_utc - timedelta(hours=4) <= hb <= eval_utc for hb in heartbeats_utc)
        return in_soak and in_window and not recent_hb

    # Inside window on Day D2 at 10:15 ICT with VM off (last heartbeat D1 09:40 ICT): FIRES.
    d1_hb = datetime(2026, 12, 6, 9, 40, tzinfo=ict).astimezone(timezone.utc)
    d2_vm_off_window = datetime(2026, 12, 7, 10, 15, tzinfo=ict).astimezone(timezone.utc)
    assert _deadman_fires(d2_vm_off_window, [d1_hb]) is True
    # Inside window on Day D2 with healthy D2 heartbeat at 09:45 ICT: SILENT.
    d2_hb = datetime(2026, 12, 7, 9, 45, tzinfo=ict).astimezone(timezone.utc)
    assert _deadman_fires(d2_vm_off_window, [d1_hb, d2_hb]) is False
    # Off-hours with VM off (20:00 ICT or 11:30 ICT): SILENT.
    assert _deadman_fires(datetime(2026, 12, 7, 11, 30, tzinfo=ict).astimezone(timezone.utc), []) is False
    assert _deadman_fires(datetime(2026, 12, 7, 20, 0, tzinfo=ict).astimezone(timezone.utc), []) is False
    # After E (D14 10:15 ICT) with VM off: AUTO-INERT with no manual flag change.
    assert _deadman_fires(datetime(2026, 12, 19, 10, 15, tzinfo=ict).astimezone(timezone.utc), []) is False

    datasets_tf = (SOAK_TF / "datasets.tf").read_text(encoding="utf-8")
    soak_ds_block = _extract_resource_block(datasets_tf, "google_bigquery_dataset", "soak")
    assert "prevent_destroy = true" in soak_ds_block
    data_disk_block = _extract_resource_block(net_tf, "google_compute_disk", "soak_data")
    assert "prevent_destroy = true" in data_disk_block
    assert "desired_status" not in vm_block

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
    assert env["DBT_DATAFORGE_PROJECT_ID"] == "demo-project"
    assert env["DBT_DATAFORGE_LOCATION"] == "us-central1"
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


def test_r1_all_deploy_compose_images_valid_sha256_and_soak_pg_matches_w7() -> None:
    compose_files = sorted(
        p for p in (ROOT / "deploy").rglob("*compose*.y*ml") if p.is_file()
    )
    assert len(compose_files) >= 2
    sha_pattern = re.compile(r".+@sha256:[0-9a-f]{64}$")

    parsed_by_name: dict[str, dict[str, object]] = {}
    for path in compose_files:
        doc = yaml.safe_load(path.read_text(encoding="utf-8"))
        assert isinstance(doc, dict)
        parsed_by_name[path.name] = doc
        services = doc.get("services")
        assert isinstance(services, dict)
        for svc_name, svc_cfg in services.items():
            assert isinstance(svc_cfg, dict)
            image = svc_cfg.get("image")
            if not isinstance(image, str):
                continue
            if image.startswith("${AIRFLOW_IMAGE"):
                continue
            assert sha_pattern.fullmatch(image), (
                f"{path}:{svc_name} has invalid digest pin: {image!r}"
            )

    w7_pg = parsed_by_name["compose.yaml"]["services"]["postgres"]["image"]  # type: ignore[index]
    soak_pg = parsed_by_name["compose.soak.yaml"]["services"]["postgres"]["image"]  # type: ignore[index]
    assert soak_pg == w7_pg
    assert len(str(soak_pg).split("@sha256:", 1)[1]) == 64


def test_r2_init_pg_dbs_uses_psycopg_sql_literals_without_server_placeholders() -> None:
    pyproject_text = (ROOT / "pyproject.toml").read_text(encoding="utf-8")
    assert '"psycopg[' in pyproject_text or '"psycopg>=' in pyproject_text

    init_source = (SOAK_DEPLOY / "init_pg_dbs.py").read_text(encoding="utf-8")
    assert "PASSWORD %s" not in init_source
    assert "f\"host={host}" not in init_source

    secret_plain = "Secr3t_Pass_Value_99!"
    for exists in (False, True):
        stmt = init_pg_dbs.build_role_ddl("commerce_app", secret_plain, exists=exists)
        assert isinstance(stmt, sql.Composed)
        rendered = stmt.as_string(None)
        assert "$1" not in rendered
        assert "%s" not in rendered
        assert '"commerce_app"' in rendered
        assert f"'{secret_plain}'" in rendered

    stmt_quoted = init_pg_dbs.build_role_ddl("commerce_app", "ab'cd", exists=True)
    rendered_quoted = stmt_quoted.as_string(None)
    assert "'ab''cd'" in rendered_quoted


def _find_bash_executable() -> str | None:
    for candidate in (
        shutil.which("bash"),
        r"C:\Program Files\Git\bin\bash.exe",
        "/bin/bash",
        "/usr/bin/bash",
    ):
        if candidate and Path(candidate).is_file() and "system32" not in candidate.lower():
            return candidate
    return None


def _write_lf_script(path: Path, content: str) -> None:
    path.write_bytes(content.replace("\r\n", "\n").encode("utf-8"))
    path.chmod(0o755)


def _git_show_text(path: Path, ref: str = "HEAD") -> str:
    relative = path.relative_to(ROOT).as_posix()
    result = subprocess.run(
        ["git", "show", f"{ref}:{relative}"],
        cwd=ROOT,
        check=True,
        capture_output=True,
        text=True,
    )
    return result.stdout


def test_r3_r4_r5_startup_soak_disk_guard_container_cleanup_and_pkg_check(
    tmp_path: Path,
) -> None:
    startup_path = SOAK_DEPLOY / "startup_soak.sh"
    startup_text = startup_path.read_text(encoding="utf-8")
    assert "mkfs.ext4 -F" not in startup_text
    assert " -F " not in startup_text
    assert "blkid -p" in startup_text
    assert "wipefs -n" in startup_text
    assert "blkid_rc -eq 2" in startup_text
    assert "docker rm -f" in startup_text
    assert "command -v docker" in startup_text

    bash_exe = _find_bash_executable()
    if bash_exe is None:
        pytest.skip("bash executable unavailable on this host for startup_soak.sh runtime test")

    shim_dir = tmp_path / "shims"
    shim_dir.mkdir()
    state_dir = tmp_path / "state"
    state_dir.mkdir()
    data_mount = tmp_path / "mnt_soak_data"
    fstab_file = tmp_path / "fstab"

    # Build POSIX-safe command shims that record calls and enforce guard logic.
    _write_lf_script(
        shim_dir / "blkid",
        "#!/usr/bin/env bash\n"
        "echo \"$*\" >> \"$TEST_STATE_DIR/blkid.log\"\n"
        "exit \"${FAKE_BLKID_RC:-0}\"\n",
    )
    _write_lf_script(
        shim_dir / "wipefs",
        "#!/usr/bin/env bash\n"
        "echo \"$*\" >> \"$TEST_STATE_DIR/wipefs.log\"\n"
        "if [[ -n \"${FAKE_WIPEFS_OUT:-}\" ]]; then\n"
        "  printf '%s\\n' \"$FAKE_WIPEFS_OUT\"\n"
        "fi\n"
        "exit \"${FAKE_WIPEFS_RC:-0}\"\n",
    )
    _write_lf_script(
        shim_dir / "mkfs.ext4",
        "#!/usr/bin/env bash\n"
        "echo \"$*\" >> \"$TEST_STATE_DIR/mkfs.log\"\n"
        "exit 0\n",
    )
    _write_lf_script(
        shim_dir / "mountpoint",
        "#!/usr/bin/env bash\n"
        "if [[ -f \"$TEST_STATE_DIR/mounted\" ]]; then exit 0; fi\n"
        "exit 1\n",
    )
    _write_lf_script(
        shim_dir / "mount",
        "#!/usr/bin/env bash\n"
        "echo \"$*\" >> \"$TEST_STATE_DIR/mount.log\"\n"
        "if [[ \"${FAKE_MOUNT_RC:-0}\" -ne 0 ]]; then exit \"$FAKE_MOUNT_RC\"; fi\n"
        "touch \"$TEST_STATE_DIR/mounted\"\n"
        "exit 0\n",
    )
    _write_lf_script(
        shim_dir / "install",
        "#!/usr/bin/env bash\n"
        "last=\"${!#}\"\n"
        "mkdir -p \"$last\"\n",
    )
    _write_lf_script(
        shim_dir / "docker",
        "#!/usr/bin/env bash\n"
        "echo \"docker $*\" >> \"$TEST_STATE_DIR/calls.log\"\n"
        "if [[ \"$1\" = cp && \"${FAIL_CP:-0}\" = 1 ]]; then exit 23; fi\n"
        "exit 0\n",
    )
    for noop_bin in ("curl", "python3", "gpg"):
        _write_lf_script(
            shim_dir / noop_bin,
            "#!/usr/bin/env bash\n"
            f"echo \"{noop_bin} $*\" >> \"$TEST_STATE_DIR/calls.log\"\n"
            "exit 0\n",
        )
    _write_lf_script(
        shim_dir / "dpkg-query",
        "#!/usr/bin/env bash\n"
        "pkg=\"${!#}\"\n"
        "case \"$pkg\" in\n"
        "  containerd|runc) exit 1 ;;\n"
        "  docker-ce) version='5:28.5.2-1~debian.12~bookworm' ;;\n"
        "  docker-ce-cli) version='5:28.5.2-1~debian.12~bookworm' ;;\n"
        "  containerd.io) version='1.7.29-1~debian.12~bookworm' ;;\n"
        "  docker-buildx-plugin) version='0.29.1-1~debian.12~bookworm' ;;\n"
        "  docker-compose-plugin) version='2.40.3-1~debian.12~bookworm' ;;\n"
        "  *) exit 1 ;;\n"
        "esac\n"
        "if [[ \"$*\" == *Version* ]]; then printf 'install ok installed\\t%s\\n' \"$version\"; else printf 'install ok installed\\n'; fi\n",
    )
    _write_lf_script(
        shim_dir / "apt-get",
        "#!/usr/bin/env bash\n"
        "echo \"apt-get $*\" >> \"$TEST_STATE_DIR/apt.log\"\n"
        "exit 0\n",
    )

    def _run_guard(
        *,
        blkid_rc: int,
        wipefs_out: str = "",
        mount_rc: int = 0,
        fail_cp: int = 0,
        fn_call: str = 'ensure_data_disk_ready "/dev/disk/by-id/google-dataforge-soak-data" "$TEST_MOUNT" "$TEST_FSTAB"',
    ) -> subprocess.CompletedProcess[str]:
        for log_name in ("blkid.log", "wipefs.log", "mkfs.log", "mount.log", "mounted", "apt.log", "calls.log"):
            (state_dir / log_name).unlink(missing_ok=True)
        fstab_file.write_text("", encoding="utf-8")
        if data_mount.exists():
            shutil.rmtree(data_mount)
        env = os.environ.copy()
        env.update(
            {
                "DATAFORGE_SOAK_SOURCE_ONLY": "1",
                "TEST_STATE_DIR": state_dir.as_posix(),
                "TEST_MOUNT": data_mount.as_posix(),
                "TEST_FSTAB": fstab_file.as_posix(),
                "TEST_SHIM_DIR": str(shim_dir),
                "TEST_SCRIPT": str(startup_path),
                "FAKE_BLKID_RC": str(blkid_rc),
                "FAKE_WIPEFS_OUT": wipefs_out,
                "FAKE_WIPEFS_RC": "0",
                "FAKE_MOUNT_RC": str(mount_rc),
                "FAIL_CP": str(fail_cp),
            }
        )
        bash_cmd = (
            "if command -v cygpath >/dev/null 2>&1; then "
            "  export PATH=\"$(cygpath -u \"$TEST_SHIM_DIR\"):$PATH\"; "
            "  export TEST_STATE_DIR=\"$(cygpath -u \"$TEST_STATE_DIR\")\"; "
            "  export TEST_MOUNT=\"$(cygpath -u \"$TEST_MOUNT\")\"; "
            "  export TEST_FSTAB=\"$(cygpath -u \"$TEST_FSTAB\")\"; "
            "  SCRIPT_U=\"$(cygpath -u \"$TEST_SCRIPT\")\"; "
            "else "
            "  export PATH=\"$TEST_SHIM_DIR:$PATH\"; "
            "  SCRIPT_U=\"$TEST_SCRIPT\"; "
            "fi; "
            f"source \"$SCRIPT_U\"; {fn_call}"
        )
        return subprocess.run(
            [bash_exe, "-c", bash_cmd],
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )

    # Case 1: blkid rc=2 and empty wipefs -> formats without -F and mounts by by-id path
    res1 = _run_guard(blkid_rc=2, wipefs_out="")
    assert res1.returncode == 0, res1.stderr + res1.stdout
    mkfs_calls = (state_dir / "mkfs.log").read_text(encoding="utf-8").strip().splitlines()
    assert len(mkfs_calls) == 1
    assert "-F" not in mkfs_calls[0]
    assert "/dev/disk/by-id/google-dataforge-soak-data" in mkfs_calls[0]
    mount_calls = (state_dir / "mount.log").read_text(encoding="utf-8").strip()
    assert "/dev/disk/by-id/google-dataforge-soak-data" in mount_calls
    assert "/dev/disk/by-id/google-dataforge-soak-data" in fstab_file.read_text(encoding="utf-8")

    # Case 2: blkid rc=0 -> already formatted, must NOT format
    res2 = _run_guard(blkid_rc=0, wipefs_out="")
    assert res2.returncode == 0, res2.stderr + res2.stdout
    assert not (state_dir / "mkfs.log").exists()

    # Case 3: blkid rc=2 but wipefs detects signature -> abort without formatting
    res3 = _run_guard(
        blkid_rc=2,
        wipefs_out="/dev/sdb 0x438 ext4 1234",
    )
    assert res3.returncode != 0
    assert not (state_dir / "mkfs.log").exists()
    assert "wipefs" in (res3.stdout + res3.stderr).lower()

    # Case 4: blkid probe error (e.g. rc=8 ambivalent) -> abort without formatting
    res4 = _run_guard(blkid_rc=8, wipefs_out="")
    assert res4.returncode != 0
    assert not (state_dir / "mkfs.log").exists()

    # Case 5: mount fails -> abort non-zero
    res5 = _run_guard(blkid_rc=0, wipefs_out="", mount_rc=1)
    assert res5.returncode != 0

    # R4 & R5 checks: apt-get skipped when commands exist; docker rm -f precedes docker create
    res_pkg = _run_guard(blkid_rc=0, fn_call="ensure_runtime_packages")
    assert res_pkg.returncode == 0
    assert not (state_dir / "apt.log").exists()

    service_dest = tmp_path / "service_unit"
    res_bundle = _run_guard(
        blkid_rc=0,
        fn_call=(
            'extract_runtime_bundle "img@sha256:' + ("a" * 64) + '" '
            f'"{(tmp_path / "install_dir").as_posix()}" "bundle-name" "{service_dest.as_posix()}"'
        ),
    )
    assert res_bundle.returncode == 0, res_bundle.stderr + res_bundle.stdout
    docker_calls = (state_dir / "calls.log").read_text(encoding="utf-8").splitlines()
    assert docker_calls[0].startswith("docker rm -f bundle-name")
    assert docker_calls[1].startswith("docker create --name bundle-name")

    # D1 regression: failed docker cp must invoke EXIT trap cleanup cleanly with no unbound variable error
    res_fail_cp = _run_guard(
        blkid_rc=0,
        fail_cp=1,
        fn_call=(
            'wrapper() { local bundle_container="bundle-name"; trap cleanup_runtime_bootstrap EXIT; '
            'extract_runtime_bundle "img@sha256:' + ("a" * 64) + '" '
            f'"{(tmp_path / "install_dir").as_posix()}" "$bundle_container" "{service_dest.as_posix()}"; '
            "}; wrapper"
        ),
    )
    assert res_fail_cp.returncode == 23
    assert "unbound variable" not in (res_fail_cp.stderr + res_fail_cp.stdout).lower()
    fail_calls = (state_dir / "calls.log").read_text(encoding="utf-8").splitlines()
    assert sum(c.startswith("docker rm -f bundle-name") for c in fail_calls) == 2


def test_d2_terraform_and_bootstrap_propagate_soak_start_date() -> None:
    soak_main = (SOAK_TF / "main.tf").read_text(encoding="utf-8")
    assert 'soak_start_date = formatdate("YYYY-MM-DD", timeadd(var.t0_timestamp, "7h"))' in soak_main
    soak_net = (SOAK_TF / "network_vm.tf").read_text(encoding="utf-8")
    assert "dataforge-soak-start-date       = local.soak_start_date" in soak_net
    w7_main = (AIRFLOW_VM_TF / "main.tf").read_text(encoding="utf-8")
    assert "dataforge-soak-start-date" in w7_main

    env = bootstrap_soak._compose_environment(
        project_id="demo-project",
        email="dataforge-m5-airflow-m5token1@demo-project.iam.gserviceaccount.com",
        image="us-central1-docker.pkg.dev/demo-project/dataforge-m5-m5token1/airflow@sha256:" + ("a" * 64),
        run_token="m5token1",
        cloud_enabled="false",
        soak_start_date="2026-12-01",
    )
    assert env["DATAFORGE_SOAK_START_DATE"] == "2026-12-01"
    with pytest.raises(bootstrap_soak.SoakBootstrapError):
        bootstrap_soak.validate_soak_start_date("2026-02-30")


def test_r7_soak_dockerfile_packages_m5_dag_src_dbt_and_keeps_w7_base() -> None:
    w7_dockerfile = (ROOT / "deploy" / "airflow_vm" / "Dockerfile").read_text(encoding="utf-8")
    soak_dockerfile = (SOAK_DEPLOY / "Dockerfile.soak").read_text(encoding="utf-8")
    w7_from = next(line for line in w7_dockerfile.splitlines() if line.startswith("FROM "))
    soak_from = next(line for line in soak_dockerfile.splitlines() if line.startswith("FROM "))
    assert soak_from == w7_from

    for required in (
        "dags/dataforge_daily_platform.py",
        "src/ /opt/dataforge/src/",
        "dbt/dataforge/ /opt/dataforge/dbt/dataforge/",
        "deploy/airflow_vm/ /opt/dataforge/airflow_vm/",
        "PYTHONPATH=/opt/dataforge/src",
        "python -m venv /opt/dataforge/dbtenv",
        "cloud/jobs/week7/requirements.lock /tmp/requirements-dbt.lock",
        "/opt/dataforge/dbtenv/bin/pip install --no-cache-dir -r /tmp/requirements-dbt.txt -c /tmp/requirements-dbt.lock",
        "/opt/dataforge/dbtenv/bin/pip freeze",
        "pip install --no-cache-dir -r /tmp/requirements-soak.txt",
        "pip freeze",
        "DATAFORGE_DBT_BIN=/opt/dataforge/dbtenv/bin/dbt",
        "version('dbt-core') == '1.11.17'",
        "version('dbt-bigquery') == '1.11.3'",
        "version('psycopg') == '3.3.6'",
        "version('psycopg_binary') == '3.3.6'",
        "version('pandas') == '3.1.0'",
        "version('pyarrow') == '25.0.1'",
        "version('requests') == '2.34.2'",
    ):
        assert required in soak_dockerfile

    req_soak = (SOAK_DEPLOY / "requirements-soak.txt").read_text(encoding="utf-8")
    assert "dbt-core" not in req_soak and "dbt-bigquery" not in req_soak
    assert ">=" not in req_soak
    for pkg_line in (
        "psycopg==3.3.6",
        "psycopg-binary==3.3.6",
        "pandas==3.1.0",
        "pyarrow==25.0.1",
        "requests==2.34.2",
    ):
        assert pkg_line in req_soak

    req_dbt = (SOAK_DEPLOY / "requirements-dbt.txt").read_text(encoding="utf-8")
    assert "dbt-core==1.11.17" in req_dbt
    assert "dbt-bigquery==1.11.3" in req_dbt

    compose_doc = yaml.safe_load((SOAK_DEPLOY / "compose.soak.yaml").read_text(encoding="utf-8"))
    for svc in ("airflow-scheduler", "airflow-dag-processor", "airflow-triggerer"):
        env = compose_doc["services"][svc]["environment"]
        assert env["PYTHONPATH"] == "/opt/dataforge/src"
        assert env["DATAFORGE_DBT_BIN"] == "/opt/dataforge/dbtenv/bin/dbt"


def test_r1_r2_r3_plan_safety_rejects_placeholder_digests_and_data_disk_or_dataset_destroy() -> None:
    vars_text = (SOAK_TF / "variables.tf").read_text(encoding="utf-8")
    assert "length(toset(split(" in vars_text

    real_digest = "a1b2c3d4" * 8
    real_airflow = f"us-central1-docker.pkg.dev/demo-project/dataforge-m5-m5token1/airflow@sha256:{real_digest}"
    real_weather = f"us-central1-docker.pkg.dev/demo-project/dataforge-m5-m5token1/weather@sha256:{real_digest}"
    assert m5_check_plan_safety.is_placeholder_digest(real_airflow) is False
    for bad in (
        None,
        "",
        "us-central1-docker.pkg.dev/demo-project/dataforge-m5-m5token1/airflow@sha256:" + ("0" * 64),
        "us-central1-docker.pkg.dev/demo-project/dataforge-m5-m5token1/weather@sha256:" + ("1" * 64),
        "us-central1-docker.pkg.dev/demo-project/dataforge-m5-m5token1/airflow:latest",
    ):
        assert m5_check_plan_safety.is_placeholder_digest(bad) is True

    # Valid stage (b) plan: foundation resources only
    stage_b_ok = {
        "resource_changes": [
            {
                "address": 'google_bigquery_dataset.soak["m_soak_raw"]',
                "type": "google_bigquery_dataset",
                "change": {"actions": ["create"], "after": {"dataset_id": "m_soak_raw"}},
            },
            {
                "address": "google_storage_bucket.soak_data[0]",
                "type": "google_storage_bucket",
                "change": {"actions": ["create"], "after": {"name": "demo-project-dataforge-m5-m5token1"}},
            },
        ]
    }
    assert m5_check_plan_safety.check_plan_safety(stage_b_ok, stage="b") == []

    build_script_text = _git_show_text(SOAK_DEPLOY / "build_images.sh")
    runtime_script_text = _git_show_text(SOAK_DEPLOY / "startup_soak.sh")

    # build_receipt_gcs_uri Terraform validation must match build_images.sh's build_receipts/*.json restriction.
    receipt_var_match = re.search(r'variable "build_receipt_gcs_uri"\s*\{(.*?)\n\}', vars_text, re.S)
    assert receipt_var_match is not None
    receipt_var_block = receipt_var_match.group(1)
    assert r"/build_receipts/[A-Za-z0-9._/-]+\\.json$" in receipt_var_block
    assert r"/build_receipts/[A-Za-z0-9._/-]+\.json$" in build_script_text
    tf_receipt_re = re.compile(r"^gs://demo-project-dataforge-m5-m5token1/build_receipts/[A-Za-z0-9._/-]+\.json$")
    assert tf_receipt_re.fullmatch("gs://demo-project-dataforge-m5-m5token1/build_receipts/abc-attempt1.json")
    assert tf_receipt_re.fullmatch("gs://demo-project-dataforge-m5-m5token1/other/abc.json") is None
    assert tf_receipt_re.fullmatch("gs://demo-project-dataforge-m5-m5token1/build_receipts/abc.txt") is None
    assert tf_receipt_re.fullmatch("gs://wrong-bucket/build_receipts/abc.json") is None

    # Valid stage (c1) build-only VM + temporary AR writer, no schedule or weather job
    stage_c1_ok = {
        "resource_changes": [
            {
                "address": "google_compute_disk.soak_data[0]",
                "type": "google_compute_disk",
                "change": {"actions": ["create"], "after": {"size": 40}},
            },
            {
                "address": "google_compute_instance.soak_airflow[0]",
                "type": "google_compute_instance",
                "change": {
                    "actions": ["create"],
                    "after": {
                        "metadata": {
                            "dataforge-vm-mode": "build",
                            "startup-script": build_script_text,
                        },
                        "resource_policies": [],
                    },
                },
            },
            {
                "address": "google_artifact_registry_repository_iam_member.airflow_ar_temp_writer[0]",
                "type": "google_artifact_registry_repository_iam_member",
                "change": {"actions": ["create"], "after": {"role": "roles/artifactregistry.writer"}},
            },
        ]
    }
    assert m5_check_plan_safety.check_plan_safety(stage_c1_ok, stage="c1") == []

    # Valid stage (c2) runtime with real digests, disabled alerts, temp writer explicitly deleted, no schedule
    data_disk_link = "https://www.googleapis.com/compute/v1/projects/demo-project/zones/us-central1-a/disks/dataforge-m5-data-m5token1"
    r_timestamp = "2027-01-01T00:00:00Z"
    m5_labels = {
        "managed_by": "terraform",
        "phase": "m5",
        "project": "dataforge",
        "purpose": "soak",
        "synthetic": "true",
        "team": "dataforge",
        "ttl": "2027-01-01",
    }
    stage_c2_ok = {
        "resource_changes": [
            {
                "address": "google_service_account.airflow[0]",
                "type": "google_service_account",
                "change": {"actions": ["no-op"], "after": {"email": "airflow-test-service-account"}},
            },
            {
                "address": "google_service_account.weather[0]",
                "type": "google_service_account",
                "change": {"actions": ["no-op"], "after": {"email": "weather-test-service-account"}},
            },
            {
                "address": "google_compute_disk.soak_data[0]",
                "type": "google_compute_disk",
                "change": {"actions": ["no-op"], "after": {"size": 40, "self_link": data_disk_link, "labels": m5_labels}},
            },
            {
                "address": "google_storage_bucket.soak_data[0]",
                "type": "google_storage_bucket",
                "change": {"actions": ["no-op"], "after": {"force_destroy": False, "name": "demo-project-dataforge-m5-m5token1", "labels": m5_labels}},
            },
            {
                "address": "google_compute_instance.soak_airflow[0]",
                "type": "google_compute_instance",
                "change": {
                    "actions": ["update"],
                    "after": {
                        "machine_type": "e2-standard-2",
                        "labels": m5_labels,
                        "tags": ["dataforge-m5-m5token1"],
                        "can_ip_forward": False,
                        "attached_disk": [{"device_name": "dataforge-soak-data", "source": data_disk_link}],
                        "shielded_instance_config": [{"enable_secure_boot": True, "enable_vtpm": True, "enable_integrity_monitoring": True}],
                        "metadata": {
                            "block-project-ssh-keys": "TRUE",
                            "enable-oslogin": "TRUE",
                            "dataforge-vm-mode": "runtime",
                            "dataforge-airflow-image": real_airflow,
                            "dataforge-head-sha": "b" * 40,
                            "dataforge-soak-token": "m5token1",
                            "dataforge-soak-live-schedule": "disabled",
                            "soak-r-timestamp": r_timestamp,
                            "dataforge-weather-cloud-enabled": "false",
                            "startup-script": runtime_script_text,
                        },
                        "resource_policies": [],
                        "desired_status": None,
                        "network_interface": [{"access_config": []}],
                        "service_account": [{"email": "airflow-test-service-account"}],
                        "scheduling": [{"instance_termination_action": "STOP", "max_run_duration": [{"seconds": 14400}]}],
                    },
                },
            },
            {
                "address": "google_artifact_registry_repository_iam_member.airflow_ar_temp_writer[0]",
                "type": "google_artifact_registry_repository_iam_member",
                "change": {"actions": ["delete"], "after": None},
            },
            {
                "address": "google_cloud_run_v2_job.weather[0]",
                "type": "google_cloud_run_v2_job",
                "change": {
                    "actions": ["create"],
                    "after": {
                        "project": "demo-project",
                        "labels": m5_labels,
                        "run_execution_token": None,
                        "start_execution_token": None,
                        "template": [{"task_count": 1, "parallelism": 1, "template": [{
                                "max_retries": 1,
                                "timeout": "600s",
                                "service_account": "weather-test-service-account",
                                "containers": [{"image": real_weather, "env": [
                                    {"name": "DATAFORGE_SOAK_BUCKET", "value": "demo-project-dataforge-m5-m5token1", "value_source": []},
                                    {"name": "DATAFORGE_SOAK_RAW_DATASET", "value": "m_soak_raw", "value_source": []},
                                    {"name": "DATAFORGE_SOAK_DQ_DATASET", "value": "m_soak_dq", "value_source": []},
                                    {"name": "DATAFORGE_SOAK_R_TIMESTAMP", "value": r_timestamp, "value_source": []},
                                ], "resources": [{"limits": {"cpu": "1", "memory": "1Gi"}}]}],
                            }]}],
                    },
                },
            },
            {
                "address": "google_project_iam_custom_role.weather_job_runner[0]",
                "type": "google_project_iam_custom_role",
                "change": {
                    "actions": ["create"],
                    "after": {
                        "name": "projects/demo-project/roles/m5WeatherRunm5token1",
                        "role_id": "m5WeatherRunm5token1",
                        "project": "demo-project",
                        "permissions": ["run.jobs.run", "run.executions.get"],
                    },
                },
            },
            {
                "address": "google_cloud_run_v2_job_iam_member.airflow_run_weather[0]",
                "type": "google_cloud_run_v2_job_iam_member",
                "change": {
                    "actions": ["create"],
                    "after": {
                        "role": "projects/demo-project/roles/m5WeatherRunm5token1",
                        "member": "serviceAccount:airflow-test-service-account",
                        "project": "demo-project",
                    },
                },
            },
            {
                "address": "google_monitoring_alert_policy.deadman[0]",
                "type": "google_monitoring_alert_policy",
                "change": {
                    "actions": ["create"],
                    "after": {
                        "enabled": False,
                        "notification_channels": ["projects/example/notificationChannels/123"],
                        "conditions": [
                            {
                                "condition_prometheus_query_language": [
                                    {"query": 'absent_over_time(logging_googleapis_com:user_m5_m5token1_heartbeat{monitored_resource="global"}[4h])'}
                                ]
                            }
                        ],
                    },
                },
            },
            {
                "address": 'google_logging_metric.soak["dq_failure"]',
                "type": "google_logging_metric",
                "change": {"actions": ["create"], "after": {"project": "demo-project", "name": "m5_m5token1_dq_failure", "filter": 'logName="projects/demo-project/logs/dataforge-m5-m5token1"\nAND (jsonPayload.event_type="DQ_GATE_FAILED" OR jsonPayload.event_type="SOAK_DEADLINE_MISSED")\nAND jsonPayload.phase="m5"'}},
            },
            {
                "address": 'google_logging_metric.soak["heartbeat"]',
                "type": "google_logging_metric",
                "change": {"actions": ["create"], "after": {"project": "demo-project", "name": "m5_m5token1_heartbeat", "filter": 'logName="projects/demo-project/logs/dataforge-m5-m5token1"\nAND jsonPayload.event_type="SOAK_HEARTBEAT"\nAND jsonPayload.phase="m5"'}},
            },
            {
                "address": 'google_logging_metric.soak["cost"]',
                "type": "google_logging_metric",
                "change": {"actions": ["create"], "after": {"project": "demo-project", "name": "m5_m5token1_cost", "filter": 'logName="projects/demo-project/logs/dataforge-m5-m5token1"\nAND jsonPayload.event_type="SOAK_COST_EVENT"\nAND jsonPayload.phase="m5"'}},
            },
            {
                "address": "google_monitoring_alert_policy.dq_p1[0]",
                "type": "google_monitoring_alert_policy",
                "change": {
                    "actions": ["create"],
                    "after": {
                        "enabled": False,
                        "notification_channels": ["projects/example/notificationChannels/123"],
                        "conditions": [
                            {
                                "condition_threshold": [
                                    {"filter": 'metric.type="logging.googleapis.com/user/m5_m5token1_dq_failure" AND resource.type="global" AND metric.label.severity="P1"'}
                                ]
                            }
                        ],
                    },
                },
            },
        ]
    }
    assert m5_check_plan_safety.check_plan_safety(
        stage_c2_ok,
        stage="c2",
        airflow_digest=real_airflow,
        weather_digest=real_weather,
        notification_channel="projects/example/notificationChannels/123",
        head_sha="b" * 40,
    ) == []
    # F6: Legacy 4th freshness metric/policy is outside the approved Part X allowlist.
    for unapproved_addr, rtype in (
        ('google_logging_metric.soak["freshness"]', "google_logging_metric"),
        ("google_monitoring_alert_policy.freshness[0]", "google_monitoring_alert_policy"),
    ):
        errs = m5_check_plan_safety.check_plan_safety(
            {"resource_changes": [{"address": unapproved_addr, "type": rtype, "change": {"actions": ["create"], "after": {}}}]},
            stage="c2",
        )
        assert errs and any("explicit allowlist" in msg for msg in errs), (unapproved_addr, errs)

    # Positive test: sanitized complete 39-resource Stage (b) foundation plan + real local Stage (b) JSON when present
    stage_b_39_addresses = [
        ('google_bigquery_dataset.soak["m_soak_raw"]', "google_bigquery_dataset"),
        ('google_bigquery_dataset.soak["m_soak_core"]', "google_bigquery_dataset"),
        ('google_bigquery_dataset.soak["m_soak_marts"]', "google_bigquery_dataset"),
        ('google_bigquery_dataset.soak["m_soak_dq"]', "google_bigquery_dataset"),
        ('google_bigquery_dataset.ci_pr["dbt_ci_pr_77"]', "google_bigquery_dataset"),
        ("google_storage_bucket.soak_data[0]", "google_storage_bucket"),
        ("google_artifact_registry_repository.soak[0]", "google_artifact_registry_repository"),
        ("google_service_account.airflow[0]", "google_service_account"),
        ("google_service_account.weather[0]", "google_service_account"),
        ('google_secret_manager_secret.soak["fernet"]', "google_secret_manager_secret"),
        ('google_secret_manager_secret.soak["metadata_db_password"]', "google_secret_manager_secret"),
        ('google_secret_manager_secret.soak["admin_password"]', "google_secret_manager_secret"),
        ('google_secret_manager_secret.soak["source_db_password"]', "google_secret_manager_secret"),
        ('google_secret_manager_secret_version.soak["fernet"]', "google_secret_manager_secret_version"),
        ('google_secret_manager_secret_version.soak["metadata_db_password"]', "google_secret_manager_secret_version"),
        ('google_secret_manager_secret_version.soak["admin_password"]', "google_secret_manager_secret_version"),
        ('google_secret_manager_secret_version.soak["source_db_password"]', "google_secret_manager_secret_version"),
        ('google_bigquery_dataset_iam_member.airflow_datasets["m_soak_raw"]', "google_bigquery_dataset_iam_member"),
        ('google_bigquery_dataset_iam_member.airflow_datasets["m_soak_core"]', "google_bigquery_dataset_iam_member"),
        ('google_bigquery_dataset_iam_member.airflow_datasets["m_soak_marts"]', "google_bigquery_dataset_iam_member"),
        ('google_bigquery_dataset_iam_member.airflow_datasets["m_soak_dq"]', "google_bigquery_dataset_iam_member"),
        ('google_bigquery_dataset_iam_member.weather_datasets["m_soak_raw"]', "google_bigquery_dataset_iam_member"),
        ('google_bigquery_dataset_iam_member.weather_datasets["m_soak_dq"]', "google_bigquery_dataset_iam_member"),
        ('google_bigquery_dataset_iam_member.ci_pr_datasets["dbt_ci_pr_77"]', "google_bigquery_dataset_iam_member"),
        ("google_storage_bucket_iam_member.airflow_bucket_object_creator[0]", "google_storage_bucket_iam_member"),
        ("google_storage_bucket_iam_member.airflow_bucket_object_viewer[0]", "google_storage_bucket_iam_member"),
        ("google_storage_bucket_iam_member.weather_bucket_object_creator[0]", "google_storage_bucket_iam_member"),
        ("google_storage_bucket_iam_member.weather_bucket_object_viewer[0]", "google_storage_bucket_iam_member"),
        ("google_artifact_registry_repository_iam_member.airflow_ar_reader[0]", "google_artifact_registry_repository_iam_member"),
        ('google_secret_manager_secret_iam_member.airflow_accessor["fernet"]', "google_secret_manager_secret_iam_member"),
        ('google_secret_manager_secret_iam_member.airflow_accessor["metadata_db_password"]', "google_secret_manager_secret_iam_member"),
        ('google_secret_manager_secret_iam_member.airflow_accessor["admin_password"]', "google_secret_manager_secret_iam_member"),
        ('google_secret_manager_secret_iam_member.airflow_accessor["source_db_password"]', "google_secret_manager_secret_iam_member"),
        ("google_project_iam_member.airflow_job_user[0]", "google_project_iam_member"),
        ("google_project_iam_member.weather_job_user[0]", "google_project_iam_member"),
        ("google_project_iam_member.airflow_log_writer[0]", "google_project_iam_member"),
        ("google_project_iam_member.weather_log_writer[0]", "google_project_iam_member"),
        ("google_project_iam_member.airflow_metric_writer[0]", "google_project_iam_member"),
        ("google_project_iam_member.weather_metric_writer[0]", "google_project_iam_member"),
    ]
    assert len(stage_b_39_addresses) == 39
    assert (
        m5_check_plan_safety.check_plan_safety(
            {
                "resource_changes": [
                    {"address": addr, "type": rtype, "change": {"actions": ["create"], "after": {}}}
                    for addr, rtype in stage_b_39_addresses
                ]
            },
            stage="b",
        )
        == []
    )
    actual_stage_b_json = ROOT / "codex" / "runs" / "M5" / "soak_stage_b_plan.json"
    if actual_stage_b_json.is_file():
        assert (
            m5_check_plan_safety.check_plan_safety(
                json.loads(actual_stage_b_json.read_text(encoding="utf-8")), stage="b"
            )
            == []
        )

    # B1: Hostile tests for EVERY M5 stateful or identity class across delete, both replace orders, and forget/removed
    protected_targets = [
        ('google_bigquery_dataset.soak["m_soak_marts"]', "google_bigquery_dataset"),
        ('google_bigquery_dataset.ci_pr["dbt_ci_pr_77"]', "google_bigquery_dataset"),
        ("google_compute_disk.soak_data[0]", "google_compute_disk"),
        ("google_compute_instance.soak_airflow[0]", "google_compute_instance"),
        ("google_compute_network.soak[0]", "google_compute_network"),
        ("google_compute_subnetwork.soak[0]", "google_compute_subnetwork"),
        ("google_compute_router.soak[0]", "google_compute_router"),
        ("google_compute_router_nat.soak[0]", "google_compute_router_nat"),
        ("google_compute_firewall.allow_iap[0]", "google_compute_firewall"),
        ("google_compute_firewall.deny_public_admin[0]", "google_compute_firewall"),
        ("google_compute_instance_iam_member.schedule_service_agent[0]", "google_compute_instance_iam_member"),
        ("google_service_account.airflow[0]", "google_service_account"),
        ("google_service_account.weather[0]", "google_service_account"),
        ('google_secret_manager_secret.soak["fernet"]', "google_secret_manager_secret"),
        ('google_secret_manager_secret_version.soak["fernet"]', "google_secret_manager_secret_version"),
        ("google_storage_bucket.soak_data[0]", "google_storage_bucket"),
        ("google_storage_bucket.soak_state", "google_storage_bucket"),
        ("google_artifact_registry_repository.soak[0]", "google_artifact_registry_repository"),
        ("google_project_iam_custom_role.weather_job_runner[0]", "google_project_iam_custom_role"),
        ("google_project_iam_custom_role.schedule_start_stop[0]", "google_project_iam_custom_role"),
    ]
    for addr, rtype in protected_targets:
        for hostile_actions in (["delete"], ["delete", "create"], ["create", "delete"], ["forget"], ["removed"]):
            errs = m5_check_plan_safety.check_plan_safety(
                {
                    "resource_changes": [
                        {"address": addr, "type": rtype, "change": {"actions": hostile_actions, "after": {}}}
                    ]
                }
            )
            assert any("protected stateful/identity resource" in e for e in errs), (addr, hostile_actions, errs)

    # B1: Stage allowlist, non-create Stage (b), placeholder, active alerts, and temp writer constraints
    bad_plans = [
        (
            {
                "resource_changes": [
                    {
                        "address": "google_compute_instance.soak_airflow[0]",
                        "type": "google_compute_instance",
                        "change": {
                            "actions": ["create"],
                            "after": {
                                "metadata": {
                                    "dataforge-airflow-image": "us-central1-docker.pkg.dev/demo-project/dataforge-m5-m5token1/airflow@sha256:"
                                    + ("0" * 64)
                                },
                                "resource_policies": [],
                            },
                        },
                    }
                ]
            },
            "c2",
            "placeholder",
        ),
        (
            {
                "resource_changes": [
                    {
                        "address": "google_monitoring_alert_policy.deadman[0]",
                        "type": "google_monitoring_alert_policy",
                        "change": {"actions": ["create"], "after": {"enabled": True}},
                    }
                ]
            },
            "c2",
            "enabled=false",
        ),
        (
            {
                "resource_changes": [
                    {
                        "address": "google_compute_instance.soak_airflow[0]",
                        "type": "google_compute_instance",
                        "change": {"actions": ["create"], "after": {}},
                    }
                ]
            },
            "b",
            "explicit allowlist",
        ),
        (
            {
                "resource_changes": [
                    {
                        "address": "google_cloud_run_v2_job.weather[0]",
                        "type": "google_cloud_run_v2_job",
                        "change": {"actions": ["create"], "after": {"template": [{"template": [{"containers": [{"image": real_weather}]}]}]}},
                    }
                ]
            },
            "c1",
            "explicit allowlist",
        ),
        (
            {
                "resource_changes": [
                    {
                        "address": "google_compute_resource_policy.soak_window[0]",
                        "type": "google_compute_resource_policy",
                        "change": {"actions": ["create"], "after": {}},
                    }
                ]
            },
            "c2",
            "explicit allowlist",
        ),
        (
            {
                "resource_changes": [
                    {
                        "address": "google_artifact_registry_repository_iam_member.airflow_ar_temp_writer[0]",
                        "type": "google_artifact_registry_repository_iam_member",
                        "change": {"actions": ["no-op"], "after": {}},
                    }
                ]
            },
            "c2",
            "forbids active temporary AR writer",
        ),
        (
            {
                "resource_changes": [
                    {
                        "address": "google_project_iam_member.extra_broad[0]",
                        "type": "google_project_iam_member",
                        "change": {"actions": ["create"], "after": {}},
                    }
                ]
            },
            "d",
            "explicit allowlist",
        ),
        (
            {
                "resource_changes": [
                    {
                        "address": "google_project_iam_member.airflow_job_user[0]",
                        "type": "google_project_iam_member",
                        "change": {"actions": ["delete"], "after": {}},
                    }
                ]
            },
            "b",
            "create/no-op only",
        ),
    ]
    for plan_doc, st, expected_err in bad_plans:
        errs = m5_check_plan_safety.check_plan_safety(plan_doc, stage=st)
        assert errs and any(expected_err in msg for msg in errs), (st, errs)


def test_c1_terraform_build_mode_and_plan_safety_synthetic_json(tmp_path: Path) -> None:
    """Stage (c1) build mode matches exact c1 allowlist, omits image metadata, and passes CLI safety check."""
    vars_text = (SOAK_TF / "variables.tf").read_text(encoding="utf-8")
    main_tf = (SOAK_TF / "main.tf").read_text(encoding="utf-8")
    net_tf = (SOAK_TF / "network_vm.tf").read_text(encoding="utf-8")
    iam_tf = (SOAK_TF / "iam.tf").read_text(encoding="utf-8")

    assert 'variable "vm_mode"' in vars_text
    assert 'default     = "runtime"' in vars_text
    assert 'contains(["build", "runtime"], var.vm_mode)' in vars_text
    assert "c1_build_mode_guard" not in main_tf
    assert vars_text.count('vm_mode != "build"') >= 6
    assert "deploy/airflow_vm/m5_soak/build_images.sh" in main_tf
    assert "metadata_startup_script" not in net_tf
    assert "startup-script                  = local.airflow_startup_script" in net_tf
    assert 'var.vm_mode == "build"' in net_tf
    assert "dataforge-build-bundle-uri" in net_tf
    assert "dataforge-build-bundle-sha256" in net_tf
    assert "dataforge-build-commit" in net_tf
    assert "dataforge-build-receipt-uri" in net_tf
    assert 'serial-port-logging-enable      = "TRUE"' in net_tf
    for tf_file in SOAK_TF.glob("*.tf"):
        assert "google_compute_project_metadata" not in tf_file.read_text(encoding="utf-8")
    assert 'instance_termination_action = "STOP"' in net_tf
    assert "seconds = 14400" in net_tf

    # Verify temporary AR writer is strictly repo-scoped to dataforge-m5-<U>.
    temp_writer_block = _extract_resource_block(
        iam_tf, "google_artifact_registry_repository_iam_member", "airflow_ar_temp_writer"
    )
    assert "repository = google_artifact_registry_repository.soak[0].repository_id" in temp_writer_block
    assert 'role       = "roles/artifactregistry.writer"' in temp_writer_block
    assert "var.temporary_ar_writer_enabled" in temp_writer_block

    build_script_text = _git_show_text(SOAK_DEPLOY / "build_images.sh")
    runtime_script_text = _git_show_text(SOAK_DEPLOY / "startup_soak.sh")

    # build_receipt_gcs_uri Terraform validation must match build_images.sh's build_receipts/*.json restriction.
    receipt_var_match = re.search(r'variable "build_receipt_gcs_uri"\s*\{(.*?)\n\}', vars_text, re.S)
    assert receipt_var_match is not None
    receipt_var_block = receipt_var_match.group(1)
    assert r"/build_receipts/[A-Za-z0-9._/-]+\\.json$" in receipt_var_block
    assert r"/build_receipts/[A-Za-z0-9._/-]+\.json$" in build_script_text
    tf_receipt_re = re.compile(r"^gs://demo-project-dataforge-m5-m5token1/build_receipts/[A-Za-z0-9._/-]+\.json$")
    assert tf_receipt_re.fullmatch("gs://demo-project-dataforge-m5-m5token1/build_receipts/abc-attempt1.json")
    assert tf_receipt_re.fullmatch("gs://demo-project-dataforge-m5-m5token1/other/abc.json") is None
    assert tf_receipt_re.fullmatch("gs://demo-project-dataforge-m5-m5token1/build_receipts/abc.txt") is None
    assert tf_receipt_re.fullmatch("gs://wrong-bucket/build_receipts/abc.json") is None
    real_airflow = (
        "us-central1-docker.pkg.dev/demo-project/dataforge-m5-m5token1/airflow@sha256:"
        + ("a1b2c3d4" * 8)
    )

    # Full synthetic Stage (c1) plan JSON matching exact Stage (b) no-op + all 11 c1 resources.
    c1_changes = [
        {"address": addr, "type": rtype, "change": {"actions": ["no-op"], "after": {}}}
        for addr, rtype in (
            ('google_bigquery_dataset.soak["m_soak_raw"]', "google_bigquery_dataset"),
            ('google_bigquery_dataset.soak["m_soak_core"]', "google_bigquery_dataset"),
            ('google_bigquery_dataset.soak["m_soak_marts"]', "google_bigquery_dataset"),
            ('google_bigquery_dataset.soak["m_soak_dq"]', "google_bigquery_dataset"),
            ("google_storage_bucket.soak_data[0]", "google_storage_bucket"),
            ("google_artifact_registry_repository.soak[0]", "google_artifact_registry_repository"),
            ("google_service_account.airflow[0]", "google_service_account"),
            ("google_service_account.weather[0]", "google_service_account"),
            ("google_artifact_registry_repository_iam_member.airflow_ar_reader[0]", "google_artifact_registry_repository_iam_member"),
        )
    ]
    c1_changes.extend(
        [
            {"address": "google_compute_network.soak[0]", "type": "google_compute_network", "change": {"actions": ["create"], "after": {}}},
            {"address": "google_compute_subnetwork.soak[0]", "type": "google_compute_subnetwork", "change": {"actions": ["create"], "after": {}}},
            {"address": "google_compute_router.soak[0]", "type": "google_compute_router", "change": {"actions": ["create"], "after": {}}},
            {"address": "google_compute_router_nat.soak[0]", "type": "google_compute_router_nat", "change": {"actions": ["create"], "after": {}}},
            {"address": "google_compute_firewall.allow_iap[0]", "type": "google_compute_firewall", "change": {"actions": ["create"], "after": {"priority": 800}}},
            {"address": "google_compute_firewall.deny_public_admin[0]", "type": "google_compute_firewall", "change": {"actions": ["create"], "after": {"priority": 2000}}},
            {"address": "google_compute_disk.soak_data[0]", "type": "google_compute_disk", "change": {"actions": ["create"], "after": {"size": 40}}},
            {
                "address": "google_compute_instance.soak_airflow[0]",
                "type": "google_compute_instance",
                "change": {
                    "actions": ["create"],
                    "after": {
                        "metadata": {
                            "enable-oslogin": "TRUE",
                            "block-project-ssh-keys": "TRUE",
                            "startup-script": build_script_text,
                            "dataforge-vm-mode": "build",
                            "dataforge-soak-token": "m5token1",
                            "dataforge-build-bundle-uri": "gs://demo-project-dataforge-m5-m5token1/bundles/main.bundle",
                            "dataforge-build-bundle-sha256": "a" * 64,
                            "dataforge-build-commit": "b" * 40,
                        },
                        "resource_policies": [],
                        "scheduling": [{"instance_termination_action": "STOP", "max_run_duration": [{"seconds": 14400}]}],
                    },
                },
            },
            {"address": "google_project_iam_custom_role.schedule_start_stop[0]", "type": "google_project_iam_custom_role", "change": {"actions": ["create"], "after": {}}},
            {"address": "google_compute_instance_iam_member.schedule_service_agent[0]", "type": "google_compute_instance_iam_member", "change": {"actions": ["create"], "after": {}}},
            {
                "address": "google_artifact_registry_repository_iam_member.airflow_ar_temp_writer[0]",
                "type": "google_artifact_registry_repository_iam_member",
                "change": {"actions": ["create"], "after": {"role": "roles/artifactregistry.writer"}},
            },
        ]
    )
    c1_json = tmp_path / "synthetic_c1_plan.json"
    c1_json.write_text(json.dumps({"resource_changes": c1_changes}), encoding="utf-8")
    assert m5_check_plan_safety.check_plan_safety({"resource_changes": c1_changes}, stage="c1") == []
    assert m5_check_plan_safety.main([str(c1_json), "--stage", "c1", "--ref", "HEAD"]) == 0

    # F2 & F4 negative tests: VM/network replace in c2, runtime/update/bad-script in c1, build keys in c2.
    c2_replace_vm = {
        "resource_changes": [
            {
                "address": "google_compute_instance.soak_airflow[0]",
                "type": "google_compute_instance",
                "action_reason": "replace_because_cannot_update",
                "change": {
                    "actions": ["delete", "create"],
                    "after": {
                        "metadata": {
                            "dataforge-vm-mode": "runtime",
                            "dataforge-airflow-image": real_airflow,
                            "startup-script": runtime_script_text,
                        },
                        "resource_policies": [],
                    },
                },
            }
        ]
    }
    errs_c2_rep = m5_check_plan_safety.check_plan_safety(c2_replace_vm, stage="c2")
    assert any("protected stateful/identity resource" in e for e in errs_c2_rep)

    c1_runtime_mode = {
        "resource_changes": [
            {
                "address": "google_compute_instance.soak_airflow[0]",
                "type": "google_compute_instance",
                "change": {
                    "actions": ["create"],
                    "after": {
                        "metadata": {"dataforge-vm-mode": "runtime", "startup-script": runtime_script_text},
                        "metadata_startup_script": runtime_script_text,
                        "resource_policies": [],
                    },
                },
            },
            {
                "address": "google_storage_bucket_iam_member.airflow_bucket_object_creator[0]",
                "type": "google_storage_bucket_iam_member",
                "change": {"actions": ["update"], "after": {}},
            },
        ]
    }
    errs_c1_rt = m5_check_plan_safety.check_plan_safety(c1_runtime_mode, stage="c1")
    assert any("create/no-op only" in e for e in errs_c1_rt)
    assert any("dataforge-vm-mode" in e for e in errs_c1_rt)
    assert any("metadata_startup_script" in e for e in errs_c1_rt)

    c2_leftover_build_keys = {
        "resource_changes": [
            {
                "address": "google_compute_instance.soak_airflow[0]",
                "type": "google_compute_instance",
                "change": {
                    "actions": ["update"],
                    "after": {
                        "metadata": {
                            "dataforge-vm-mode": "runtime",
                            "dataforge-airflow-image": real_airflow,
                            "dataforge-build-commit": "b" * 40,
                            "startup-script": runtime_script_text,
                        },
                        "resource_policies": [],
                    },
                },
            }
        ]
    }
    assert any(
        "forbids stage c1 build metadata keys" in e
        for e in m5_check_plan_safety.check_plan_safety(c2_leftover_build_keys, stage="c2")
    )

    # Any c2/d resource or attached schedule MUST fail c1 safety check.
    for extra in (
        {"address": "google_monitoring_alert_policy.deadman[0]", "type": "google_monitoring_alert_policy", "change": {"actions": ["create"], "after": {"enabled": False}}},
        {"address": "google_logging_metric.soak[\"heartbeat\"]", "type": "google_logging_metric", "change": {"actions": ["create"], "after": {}}},
        {"address": "google_compute_resource_policy.soak_window[0]", "type": "google_compute_resource_policy", "change": {"actions": ["create"], "after": {}}},
        {"address": "google_billing_budget.soak_forecast[0]", "type": "google_billing_budget", "change": {"actions": ["create"], "after": {}}},
    ):
        assert m5_check_plan_safety.check_plan_safety({"resource_changes": [*c1_changes, extra]}, stage="c1")

    # Write-only secret_version emits a zero-diff update (before == after) in Terraform 1.17; allow zero-diff, reject real change.
    secret_wo_noop = {
        "address": 'google_secret_manager_secret_version.soak["fernet"]',
        "type": "google_secret_manager_secret_version",
        "change": {
            "actions": ["update"],
            "before": {"secret_data_wo_version": "1"},
            "after": {"secret_data_wo_version": "1"},
            "after_unknown": {},
        },
    }
    assert m5_check_plan_safety.check_plan_safety({"resource_changes": [*c1_changes, secret_wo_noop]}, stage="c1") == []
    secret_wo_real_change = {
        "address": 'google_secret_manager_secret_version.soak["fernet"]',
        "type": "google_secret_manager_secret_version",
        "change": {
            "actions": ["update"],
            "before": {"secret_data_wo_version": "1"},
            "after": {"secret_data_wo_version": "2"},
            "after_unknown": {},
        },
    }
    assert any(
        "allows create/no-op only" in e
        for e in m5_check_plan_safety.check_plan_safety({"resource_changes": [*c1_changes, secret_wo_real_change]}, stage="c1")
    )

    # Stage c1r (c1 retry): ONLY 1 update-in-place on soak_airflow[0] limited to allowed metadata keys; everything else no-op.
    c1r_noop_others = [
        {"address": ch["address"], "type": ch["type"], "change": {"actions": ["no-op"], "after": {}}}
        for ch in c1_changes
        if ch["address"] != "google_compute_instance.soak_airflow[0]"
    ]
    vm_before = {
        "machine_type": "e2-standard-2",
        "metadata_startup_script": None,
        "metadata_fingerprint": "old-fp-abc==",
        "resource_policies": [],
        "metadata": {
            "enable-oslogin": "TRUE",
            "block-project-ssh-keys": "TRUE",
            "dataforge-vm-mode": "build",
            "dataforge-soak-token": "m5token1",
            "dataforge-build-bundle-uri": "gs://demo-project-dataforge-m5-m5token1/bundles/old.bundle",
            "dataforge-build-bundle-sha256": "a" * 64,
            "dataforge-build-commit": "a" * 40,
            "dataforge-build-receipt-uri": "gs://demo-project-dataforge-m5-m5token1/build_receipts/old-attempt1.json",
            "startup-script": "#!/usr/bin/env bash\necho old\n",
        },
    }
    vm_after_ok = {
        **vm_before,
        "metadata_fingerprint": None,
        "metadata": {
            **vm_before["metadata"],
            "serial-port-logging-enable": "TRUE",
            "dataforge-build-bundle-uri": "gs://demo-project-dataforge-m5-m5token1/bundles/new.bundle",
            "dataforge-build-bundle-sha256": "b" * 64,
            "dataforge-build-commit": "b" * 40,
            "dataforge-build-receipt-uri": "gs://demo-project-dataforge-m5-m5token1/build_receipts/new-attempt2.json",
            "startup-script": build_script_text,
        },
    }
    c1r_ok = {
        "resource_changes": [
            *c1r_noop_others,
            {
                "address": "google_compute_instance.soak_airflow[0]",
                "type": "google_compute_instance",
                "change": {
                    "actions": ["update"],
                    "before": vm_before,
                    "after": vm_after_ok,
                    "after_unknown": {"metadata_fingerprint": True},
                },
            },
        ]
    }
    assert m5_check_plan_safety.check_plan_safety(c1r_ok, stage="c1r") == []

    # c1r negative tests:
    # 1) 0 VM updates (no-op) fails
    c1r_no_vm_update = {
        "resource_changes": [
            *c1r_noop_others,
            {
                "address": "google_compute_instance.soak_airflow[0]",
                "type": "google_compute_instance",
                "change": {"actions": ["no-op"], "before": vm_before, "after": vm_before},
            },
        ]
    }
    assert m5_check_plan_safety.check_plan_safety(c1r_no_vm_update, stage="c1r")
    # 2) create, delete, or replace on VM fails
    for bad_vm_actions in (["create"], ["delete"], ["delete", "create"]):
        assert m5_check_plan_safety.check_plan_safety(
            {
                "resource_changes": [
                    *c1r_noop_others,
                    {
                        "address": "google_compute_instance.soak_airflow[0]",
                        "type": "google_compute_instance",
                        "change": {"actions": bad_vm_actions, "before": vm_before, "after": vm_after_ok},
                    },
                ]
            },
            stage="c1r",
        )
    # 3) disallowed metadata key change fails
    vm_bad_meta_key = {**vm_after_ok, "metadata": {**vm_after_ok["metadata"], "enable-oslogin": "FALSE"}}
    assert any(
        "outside allowed keys" in e
        for e in m5_check_plan_safety.check_plan_safety(
            {
                "resource_changes": [
                    *c1r_noop_others,
                    {
                        "address": "google_compute_instance.soak_airflow[0]",
                        "type": "google_compute_instance",
                        "change": {"actions": ["update"], "before": vm_before, "after": vm_bad_meta_key, "after_unknown": {}},
                    },
                ]
            },
            stage="c1r",
        )
    )
    # 4) non-metadata VM attribute change fails
    vm_bad_machine = {**vm_after_ok, "machine_type": "e2-standard-4"}
    assert any(
        "non-metadata attribute changes" in e
        for e in m5_check_plan_safety.check_plan_safety(
            {
                "resource_changes": [
                    *c1r_noop_others,
                    {
                        "address": "google_compute_instance.soak_airflow[0]",
                        "type": "google_compute_instance",
                        "change": {"actions": ["update"], "before": vm_before, "after": vm_bad_machine, "after_unknown": {}},
                    },
                ]
            },
            stage="c1r",
        )
    )
    # 5) vm_mode changed to runtime fails
    vm_bad_mode = {**vm_after_ok, "metadata": {**vm_after_ok["metadata"], "dataforge-vm-mode": "runtime"}}
    assert m5_check_plan_safety.check_plan_safety(
        {
            "resource_changes": [
                *c1r_noop_others,
                {
                    "address": "google_compute_instance.soak_airflow[0]",
                    "type": "google_compute_instance",
                    "change": {"actions": ["update"], "before": vm_before, "after": vm_bad_mode, "after_unknown": {}},
                },
            ]
        },
        stage="c1r",
    )
    # 6) stale startup-script fails
    vm_bad_script = {**vm_after_ok, "metadata": {**vm_after_ok["metadata"], "startup-script": "#!/usr/bin/env bash\necho tampered\n"}}
    assert any(
        "startup-script sha256" in e
        for e in m5_check_plan_safety.check_plan_safety(
            {
                "resource_changes": [
                    *c1r_noop_others,
                    {
                        "address": "google_compute_instance.soak_airflow[0]",
                        "type": "google_compute_instance",
                        "change": {"actions": ["update"], "before": vm_before, "after": vm_bad_script, "after_unknown": {}},
                    },
                ]
            },
            stage="c1r",
        )
    )
    # 7) any update or create on another resource fails
    c1r_bad_other = {
        "resource_changes": [
            *[
                {"address": ch["address"], "type": ch["type"], "change": {"actions": ["update"], "after": {}}}
                if ch["address"] == "google_compute_disk.soak_data[0]"
                else ch
                for ch in c1r_noop_others
            ],
            {
                "address": "google_compute_instance.soak_airflow[0]",
                "type": "google_compute_instance",
                "change": {"actions": ["update"], "before": vm_before, "after": vm_after_ok, "after_unknown": {}},
            },
        ]
    }
    assert any(
        "no-op only outside soak_airflow[0]" in e
        for e in m5_check_plan_safety.check_plan_safety(c1r_bad_other, stage="c1r")
    )


def test_c1_build_images_script_static_exit_trap_bounded_selftest_and_behavior(tmp_path: Path) -> None:
    """build_images.sh builds/pushes images, runs the authorized bounded B+ self-test, and shuts down in EXIT trap."""
    script_path = SOAK_DEPLOY / "build_images.sh"
    raw = script_path.read_bytes()
    assert b"\r" not in raw, "build_images.sh must use LF line endings"
    text = raw.decode("utf-8")

    # The B+ self-test and validate-secrets calls use bootstrap_soak.py bounded helpers, never live start.
    for forbidden_cmd in (
        "dataforge-airflow-soak.service",
        "bootstrap_soak.py up",
        "init_pg_dbs.py",
        "mkfs.ext4 -F",
        "dbt parse",
        "dbt build",
        "dbt run",
    ):
        assert forbidden_cmd not in text, f"build_images.sh must not invoke runtime tool: {forbidden_cmd}"

    bootstrap_text = (SOAK_DEPLOY / "bootstrap_soak.py").read_text(encoding="utf-8")
    compose_text = (SOAK_DEPLOY / "compose.soak.yaml").read_text(encoding="utf-8")
    assert "DATAFORGE_HEAD_SHA: ${DATAFORGE_HEAD_SHA:-}" in compose_text
    assert "DATAFORGE_IMAGE_DIGEST: ${DATAFORGE_IMAGE_DIGEST:-}" in compose_text

    assert "trap cleanup_and_shutdown EXIT" in text
    assert "shutdown -h now" in text
    assert "trap - EXIT" not in text
    assert "blkid -p" in text and "wipefs -n" in text and "blkid_rc -eq 2" in text
    assert "command -v docker" in text
    assert "Dockerfile.soak" in text
    assert "cloud/jobs/m5_weather/Dockerfile" in text
    assert 'bootstrap_soak.py" validate-secrets' in text
    assert 'bootstrap_soak.py' in text and 'selftest' in text
    validate_call = 'run_validate_secrets "$repo_dir"'
    selftest_call = 'run_build_self_test \\'
    assert validate_call in text
    assert selftest_call in text
    assert text.index('run_step_logged "docker_push_weather"') < text.index(validate_call)
    assert text.index(validate_call) < text.index(selftest_call)
    assert 'airflow db migrate && airflow dags test dataforge_daily_platform' in bootstrap_text
    assert "dry_run" in bootstrap_text
    assert '"down", "--remove-orphans", "--volumes"' in bootstrap_text
    assert 'docker compose -p "$project_name" -f "$compose_file" -f "$override_file" --project-directory "$compose_dir" down --remove-orphans --volumes' in text
    assert '"self_test": "PASS" if st_rc == 0 else "FAIL"' in text
    assert '"secrets_validation": "SECRETS_FORMAT_OK" if vs_rc == 0 else "SECRETS_FORMAT_FAIL"' in text
    assert '"status": "BUILD_SUCCEEDED" if overall_ok else "SELF_TEST_FAILED"' in text
    # F1, F5, F6, N3, N4 static checks
    assert "'+refs/*:refs/bundle/*'" in text
    assert "cat-file -e" in text
    assert "/dev/console" in text
    assert "BUILD_SUCCEEDED" in text and "BUILD_FAILED" in text
    assert ".failed.json" in text
    assert "timeout " in text and "--max-time " in text
    assert text.count('docker_registry_login "$registry"') == 2  # fresh login before each push
    assert '-H "@${header_file}"' in text
    assert "org.opencontainers.image.revision=${commit_sha}" in text
    # Observability + BuildKit + official pinned Docker Engine (bookworm zstd layer fix) + explicit pinned FROM pulls
    assert "exec > >(tee /dev/console) 2>&1" in text
    assert ">/dev/console" not in text
    assert "export DOCKER_BUILDKIT=1" in text
    assert "docker version" in text and "docker buildx version" in text and "docker info" in text
    assert "docker_pull_airflow_base" in text and "docker_pull_weather_base" in text
    assert "docker_build_with_fallback" in text
    assert "https://mirror.gcr.io" in text and "/etc/docker/daemon.json" in text
    assert "systemctl restart docker" in text
    # Official Docker apt repo pinned by full GPG fingerprint + pinned package versions + legacy docker.io removal
    assert 'DOCKER_APT_KEY_FINGERPRINT="9DC858229FC7DD38854AE2D88D81803C0EBFCD88"' in text
    assert 'DOCKER_APT_REPO_URL="https://download.docker.com/linux/debian"' in text
    assert 'DOCKER_APT_SUITE="bookworm"' in text and 'DOCKER_APT_COMPONENT="stable"' in text
    assert 'DOCKER_COMPOSE_PLUGIN_VERSION="2.40.3-1~debian.12~bookworm"' in text
    assert re.search(r'^DOCKER_CE_VERSION="5:28\.[0-9]+\.[0-9]+-1~debian\.12~bookworm"$', text, re.M)
    assert re.search(r'^DOCKER_CE_CLI_VERSION="5:28\.[0-9]+\.[0-9]+-1~debian\.12~bookworm"$', text, re.M)
    assert re.search(r'^CONTAINERD_IO_VERSION="1\.[0-9]+\.[0-9]+-1~debian\.12~bookworm"$', text, re.M)
    assert re.search(r'^DOCKER_BUILDX_PLUGIN_VERSION="0\.[0-9]+\.[0-9]+-1~debian\.12~bookworm"$', text, re.M)
    assert ":latest" not in text
    assert '"docker-ce=${DOCKER_CE_VERSION}"' in text
    assert '"docker-ce-cli=${DOCKER_CE_CLI_VERSION}"' in text
    assert '"containerd.io=${CONTAINERD_IO_VERSION}"' in text
    assert '"docker-buildx-plugin=${DOCKER_BUILDX_PLUGIN_VERSION}"' in text
    assert '"docker-compose-plugin=${DOCKER_COMPOSE_PLUGIN_VERSION}"' in text
    assert not re.search(r'apt-get\s+install[^\n]*\b(docker-ce|docker-ce-cli|containerd\.io|docker-buildx-plugin)(?!=)', text)
    assert 'legacy_docker_pkg+=".io"' in text
    assert 'for legacy_pkg in "$legacy_docker_pkg" containerd runc;' in text
    assert 'apt-get remove --yes "${legacy_pkgs[@]}"' in text
    assert text.index("verify_and_install_docker_apt_key") < text.index("write_docker_apt_source_list")
    key_fn_body = text.split("verify_and_install_docker_apt_key() {", 1)[1].split("\n}\n", 1)[0]
    assert "--show-keys --with-colons" in key_fn_body
    assert key_fn_body.index("if primary_fprs != [expected]:") < key_fn_body.index("--dearmor")
    ensure_fn_body = text.split("ensure_build_packages() {", 1)[1].split("\n}\n", 1)[0]
    assert 'is_pkg_version_installed "docker-buildx-plugin" "$DOCKER_BUILDX_PLUGIN_VERSION"' in ensure_fn_body
    assert 'apt-get remove --yes "${legacy_pkgs[@]}"' in ensure_fn_body
    assert ensure_fn_body.index('apt-get remove --yes "${legacy_pkgs[@]}"') < ensure_fn_body.index('"docker-ce=${DOCKER_CE_VERSION}"')
    for timed_cmd in (
        "timeout 60 curl",
        "timeout 30 gpg",
        "timeout 60 systemctl",
        "timeout 5m apt-get remove",
        "timeout 5m apt-get update",
        "timeout 10m apt-get install",
    ):
        assert timed_cmd in text, f"missing bounded timeout on {timed_cmd}"
    # D1: the bundle is verified from inside the freshly initialized repo, never from the startup cwd.
    unpack_body = text.split("unpack_verified_bundle() {", 1)[1].split("\n}\n", 1)[0]
    assert "git bundle verify" not in unpack_body
    init_pos = unpack_body.index('git init --quiet "$repo_dir"')
    verify_pos = unpack_body.index('git -C "$repo_dir" bundle verify "$bundle_file"')
    fetch_pos = unpack_body.index('git -C "$repo_dir" fetch --quiet "$bundle_file"')
    assert init_pos < verify_pos < fetch_pos
    # D4: header file is also removed by the EXIT trap; receipt URI recorded only after validation.
    trap_body = text.split("cleanup_and_shutdown() {", 1)[1].split("\n}\n", 1)[0]
    assert 'rm -f -- "${_CLEANUP_HEADER_FILE}"' in trap_body
    assert text.index('"${expected_bucket}build_receipts/"') < text.index('_BUILD_RECEIPT_URI="$receipt_uri"')

    bash_exe = _find_bash_executable()
    if bash_exe is None:
        pytest.skip("bash executable unavailable on this host for build_images.sh runtime test")

    # Syntax check with bash -n (both scripts) and N2 runtime mode check in startup_soak.sh.
    syntax = subprocess.run([bash_exe, "-n", script_path.as_posix()], capture_output=True, text=True, check=False)
    assert syntax.returncode == 0, syntax.stderr
    startup_text = (SOAK_DEPLOY / "startup_soak.sh").read_text(encoding="utf-8")
    assert '"$vm_mode" != "runtime"' in startup_text

    # Behavioral check: SHA mismatch failure STILL runs cleanup + failure receipt upload + shutdown -h now via EXIT trap.
    shim_dir = tmp_path / "shims"
    shim_dir.mkdir()
    state_dir = tmp_path / "state"
    state_dir.mkdir()
    bundle_src = tmp_path / "sample.bundle"
    bundle_src.write_bytes(b"fake-git-bundle-bytes")
    real_digest = "d" * 64
    wrong_digest = "e" * 64
    commit_sha = "c" * 40

    for name, body in {
        "apt-get": "#!/usr/bin/env bash\necho 'apt-get should not run when tools present' >&2\nexit 99\n",
        "blkid": "#!/usr/bin/env bash\nexit 0\n",
        "wipefs": "#!/usr/bin/env bash\nexit 0\n",
        "mkfs.ext4": "#!/usr/bin/env bash\nexit 0\n",
        "mountpoint": "#!/usr/bin/env bash\nexit 0\n",
        "mount": "#!/usr/bin/env bash\nexit 0\n",
        "systemctl": "#!/usr/bin/env bash\nexit 0\n",
        "gpg": "#!/usr/bin/env bash\nexit 0\n",
        "dpkg-query": (
            "#!/usr/bin/env bash\n"
            'pkg="${@: -1}"\n'
            'case "$pkg" in\n'
            '  docker-ce) printf "install ok installed\\t5:28.5.2-1~debian.12~bookworm\\n"; exit 0 ;;\n'
            '  docker-ce-cli) printf "install ok installed\\t5:28.5.2-1~debian.12~bookworm\\n"; exit 0 ;;\n'
            '  containerd.io) printf "install ok installed\\t1.7.29-1~debian.12~bookworm\\n"; exit 0 ;;\n'
            '  docker-buildx-plugin) printf "install ok installed\\t0.29.1-1~debian.12~bookworm\\n"; exit 0 ;;\n'
            '  docker-compose-plugin) printf "install ok installed\\t2.40.3-1~debian.12~bookworm\\n"; exit 0 ;;\n'
            "  *) exit 1 ;;\n"
            "esac\n"
        ),
        "sha256sum": f"#!/usr/bin/env bash\necho \"{real_digest}  $1\"\n",
        "shutdown": "#!/usr/bin/env bash\necho \"shutdown $*\" >> \"$TEST_STATE_DIR/shutdown.log\"\n",
        "docker": "#!/usr/bin/env bash\necho \"docker $*\" >> \"$TEST_STATE_DIR/docker.log\"\nexit 0\n",
        "curl": (
            "#!/usr/bin/env bash\n"
            "args=\"$*\"\n"
            "echo \"curl $args\" >> \"$TEST_STATE_DIR/curl.log\"\n"
            "prev=\"\"\n"
            "for a in \"$@\"; do\n"
            "  if [[ \"$prev\" == \"--data-binary\" ]]; then cp \"${a#@}\" \"$TEST_STATE_DIR/uploaded.json\" 2>/dev/null || true; fi\n"
            "  prev=\"$a\"\n"
            "done\n"
            "if [[ \"$args\" == *\"upload/storage/v1\"* ]]; then cat \"${@: -2:1}\" >/dev/null 2>&1 || true; fi\n"
            "if [[ \"$args\" == *\"project/project-id\"* ]]; then printf 'demo-project'; exit 0; fi\n"
            "if [[ \"$args\" == *\"service-accounts/default/email\"* ]]; then printf 'dataforge-m5-airflow-m5token1@demo-project.iam.gserviceaccount.com'; exit 0; fi\n"
            "if [[ \"$args\" == *\"dataforge-soak-token\"* ]]; then printf 'm5token1'; exit 0; fi\n"
            "if [[ \"$args\" == *\"dataforge-vm-mode\"* ]]; then printf 'build'; exit 0; fi\n"
            f"if [[ \"$args\" == *\"dataforge-build-bundle-uri\"* ]]; then printf 'gs://demo-project-dataforge-m5-m5token1/bundles/main.bundle'; exit 0; fi\n"
            f"if [[ \"$args\" == *\"dataforge-build-bundle-sha256\"* ]]; then printf '{wrong_digest}'; exit 0; fi\n"
            f"if [[ \"$args\" == *\"dataforge-build-commit\"* ]]; then printf '{commit_sha}'; exit 0; fi\n"
            f"if [[ \"$args\" == *\"dataforge-build-receipt-uri\"* ]]; then printf 'gs://demo-project-dataforge-m5-m5token1/build_receipts/{commit_sha}.json'; exit 0; fi\n"
            "if [[ \"$args\" == *\"service-accounts/default/token\"* ]]; then printf '{\"access_token\":\"secret-bearer-value-999\"}'; exit 0; fi\n"
            "exit 0\n"
        ),
    }.items():
        _write_lf_script(shim_dir / name, body)
    if os.name == "nt":
        py_win = Path(sys.executable).as_posix()
        _write_lf_script(
            shim_dir / "python3",
            "#!/usr/bin/env bash\n"
            "converted=()\n"
            "for a in \"$@\"; do\n"
            "  if [[ \"$a\" =~ ^/[a-zA-Z]/ ]] && command -v cygpath >/dev/null 2>&1; then\n"
            "    converted+=(\"$(cygpath -w \"$a\")\")\n"
            "  else\n"
            "    converted+=(\"$a\")\n"
            "  fi\n"
            "done\n"
            f"exec \"{py_win}\" \"${{converted[@]}}\"\n",
        )

    shim_env = {
        **os.environ,
        "DATAFORGE_SOAK_SOURCE_ONLY": "1",
        "TEST_SHIM_DIR": str(shim_dir),
        "TEST_STATE_DIR": str(state_dir),
        "TEST_SCRIPT": str(script_path),
        "TEST_BUNDLE": str(bundle_src),
    }
    path_setup = (
        "if command -v cygpath >/dev/null 2>&1; then "
        '  export PATH="$(cygpath -u "$TEST_SHIM_DIR"):$PATH"; '
        '  export TEST_STATE_DIR="$(cygpath -u "$TEST_STATE_DIR")"; '
        '  SCRIPT_U="$(cygpath -u "$TEST_SCRIPT")"; '
        '  BUNDLE_U="$(cygpath -u "$TEST_BUNDLE")"; '
        "else "
        '  export PATH="$TEST_SHIM_DIR:$PATH"; '
        '  SCRIPT_U="$TEST_SCRIPT"; '
        '  BUNDLE_U="$TEST_BUNDLE"; '
        "fi; "
    )
    res = subprocess.run(
        [
            bash_exe,
            "-c",
            path_setup
            + 'source "$SCRIPT_U"; trap cleanup_and_shutdown EXIT; '
            + '_CURRENT_STEP="verify_bundle"; '
            + '_BUILD_RECEIPT_URI="gs://demo-project-dataforge-m5-m5token1/build_receipts/test.json"; '
            + f'_BUILD_COMMIT_SHA="{commit_sha}"; '
            + f'verify_sha256 "$BUNDLE_U" "{wrong_digest}"',
        ],
        env=shim_env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode == 1
    assert "SHA-256 mismatch" in (res.stdout + res.stderr)
    assert "BUILD_FAILED" in (res.stdout + res.stderr)
    shutdown_log = (state_dir / "shutdown.log").read_text(encoding="utf-8")
    assert "shutdown -h now" in shutdown_log
    curl_log = (state_dir / "curl.log").read_text(encoding="utf-8")
    assert "test.failed.json" in curl_log
    assert "secret-bearer-value-999" not in curl_log  # N3: bearer token never on curl argv
    docker_log = (state_dir / "docker.log").read_text(encoding="utf-8") if (state_dir / "docker.log").exists() else ""
    assert "build" not in docker_log and "push" not in docker_log

    # Failure receipt log_tail + token/header redaction + stdout preservation check:
    log_state_dir = tmp_path / "log_state"
    log_state_dir.mkdir()
    log_env = {**shim_env, "TEST_STATE_DIR": str(log_state_dir)}
    fake_gcp_tok = "ya" + "29.fake-gcp-oauth-token-12345"
    fail_step_res = subprocess.run(
        [
            bash_exe,
            "-c",
            path_setup
            + 'source "$SCRIPT_U"; trap cleanup_and_shutdown EXIT; '
            + '_BUILD_RECEIPT_URI="gs://demo-project-dataforge-m5-m5token1/build_receipts/test2.json"; '
            + f'_BUILD_COMMIT_SHA="{commit_sha}"; '
            + 'header_tmp="$(mktemp)"; '
            + 'write_auth_header_file "$header_tmp"; '
            + 'header_secret="$(cat "$header_tmp")"; '
            + 'rm -f -- "$header_tmp"; '
            + 'failing_build() { '
            + '  for n in $(seq -w 1 160); do echo "Step failure line $n"; done; '
            + '  echo "leaked header=${header_secret}"; '
            + f'  echo "Bearer {fake_gcp_tok}"; '
            + '  echo \'{"access_token":"secret-json-tok-888"}\'; '
            + '  return 1; '
            + '}; '
            + 'run_step_logged "docker_build_airflow" failing_build',
        ],
        env=log_env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert fail_step_res.returncode == 1
    assert "Step failure line 160" in fail_step_res.stdout  # stdout flows to metadata runner, not swallowed
    assert "BUILD_FAILED step=docker_build_airflow" in (fail_step_res.stdout + fail_step_res.stderr)
    uploaded_fail = json.loads((log_state_dir / "uploaded.json").read_text(encoding="utf-8"))
    assert uploaded_fail["status"] == "BUILD_FAILED"
    assert uploaded_fail["failed_step"] == "docker_build_airflow"
    log_tail = uploaded_fail.get("log_tail", "")
    assert "Step failure line 160" in log_tail
    assert "Step failure line 001" not in log_tail  # bounded to last ~150 lines
    for secret_str in ("secret-bearer-value-999", fake_gcp_tok, "secret-json-tok-888"):
        assert secret_str not in log_tail
    assert "[REDACTED]" in log_tail

    # Tools-present branch does NOT invoke apt-get:
    apt_check = subprocess.run(
        [bash_exe, "-c", path_setup + 'source "$SCRIPT_U"; ensure_build_packages'],
        env=shim_env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert apt_check.returncode == 0, apt_check.stderr

    # D4: a failure after the auth header file exists (token fetch fails) must still leave no header
    # file behind, because the EXIT trap removes it before shutdown.
    header_tmp = tmp_path / "header_tmp"
    header_tmp.mkdir()
    (state_dir / "shutdown.log").unlink(missing_ok=True)
    token_fail_shims = tmp_path / "shims_token_fail"
    token_fail_shims.mkdir()
    _write_lf_script(
        token_fail_shims / "curl",
        "#!/usr/bin/env bash\n"
        "args=\"$*\"\n"
        "if [[ \"$args\" == *\"service-accounts/default/token\"* ]]; then exit 22; fi\n"
        "exit 0\n",
    )
    header_env = {**shim_env, "TEST_HEADER_TMP": str(header_tmp), "TEST_TF_SHIMS": str(token_fail_shims)}
    header_res = subprocess.run(
        [
            bash_exe,
            "-c",
            path_setup
            + "if command -v cygpath >/dev/null 2>&1; then "
            + '  export TMPDIR="$(cygpath -u "$TEST_HEADER_TMP")"; export PATH="$(cygpath -u "$TEST_TF_SHIMS"):$PATH"; '
            + "else "
            + '  export TMPDIR="$TEST_HEADER_TMP"; export PATH="$TEST_TF_SHIMS:$PATH"; '
            + "fi; "
            + 'source "$SCRIPT_U"; trap cleanup_and_shutdown EXIT; '
            + '_CURRENT_STEP="fetch_and_verify_bundle"; '
            + 'gcs_download "gs://demo-project-dataforge-m5-m5token1/bundles/main.bundle" "$TMPDIR/out.bundle"; '
            + "echo SHOULD_NOT_REACH",
        ],
        env=header_env,
        cwd=str(tmp_path),
        capture_output=True,
        text=True,
        check=False,
    )
    assert header_res.returncode != 0, header_res.stdout + header_res.stderr
    assert "SHOULD_NOT_REACH" not in header_res.stdout
    assert "BUILD_FAILED step=fetch_and_verify_bundle" in (header_res.stdout + header_res.stderr)
    assert list(header_tmp.iterdir()) == [], "auth header file must be removed by the EXIT trap"
    assert "shutdown -h now" in (state_dir / "shutdown.log").read_text(encoding="utf-8")

    # F1/D1 real remote-tracking git bundle test (no mocked git!): bundle only refs/remotes/origin/main.
    # Run from tmp_path with GIT_CEILING_DIRECTORIES so no enclosing repository can mask a verify that
    # needs a repo (the VM startup-script cwd is not a git work tree).
    if shutil.which("git"):
        src_repo = tmp_path / "src_repo"
        src_repo.mkdir()
        subprocess.run(["git", "init", "--quiet", str(src_repo)], check=True)
        subprocess.run(["git", "-C", str(src_repo), "config", "user.email", "test@example.com"], check=True)
        subprocess.run(["git", "-C", str(src_repo), "config", "user.name", "Tester"], check=True)
        (src_repo / "README.md").write_text("c1 bundle test\n", encoding="utf-8")
        subprocess.run(["git", "-C", str(src_repo), "add", "README.md"], check=True)
        subprocess.run(["git", "-C", str(src_repo), "commit", "-q", "-m", "init"], check=True)
        head_sha = subprocess.check_output(
            ["git", "-C", str(src_repo), "rev-parse", "HEAD"], text=True
        ).strip()
        subprocess.run(["git", "-C", str(src_repo), "update-ref", "refs/remotes/origin/main", head_sha], check=True)
        real_bundle = tmp_path / "remote_only.bundle"
        subprocess.run(
            ["git", "-C", str(src_repo), "bundle", "create", str(real_bundle), "refs/remotes/origin/main"],
            check=True,
        )
        unpacked_dir = tmp_path / "unpacked_repo"
        (state_dir / "shutdown.log").unlink(missing_ok=True)
        real_git_env = {**shim_env, "TEST_REAL_BUNDLE": str(real_bundle), "TEST_UNPACK_DIR": str(unpacked_dir)}
        real_git_cmd = (
            path_setup
            + "if command -v cygpath >/dev/null 2>&1; then "
            + '  RB="$(cygpath -u "$TEST_REAL_BUNDLE")"; UD="$(cygpath -u "$TEST_UNPACK_DIR")"; '
            + "else "
            + '  RB="$TEST_REAL_BUNDLE"; UD="$TEST_UNPACK_DIR"; '
            + "fi; "
            + f'source "$SCRIPT_U"; unpack_verified_bundle "$RB" "$UD" "{head_sha}"'
        )
        real_git_env["GIT_CEILING_DIRECTORIES"] = str(tmp_path)
        # Precondition: the subprocess cwd is outside any git work tree.
        outside = subprocess.run(
            ["git", "rev-parse", "--is-inside-work-tree"],
            cwd=str(tmp_path),
            env=real_git_env,
            capture_output=True,
            text=True,
            check=False,
        )
        assert outside.returncode != 0, "tmp_path must not be inside a git work tree for the D1 regression test"
        unpack_res = subprocess.run(
            [bash_exe, "-c", real_git_cmd],
            env=real_git_env,
            cwd=str(tmp_path),
            capture_output=True,
            text=True,
            check=False,
        )
        assert unpack_res.returncode == 0, unpack_res.stderr + unpack_res.stdout
        assert (unpacked_dir / "README.md").read_text(encoding="utf-8") == "c1 bundle test\n"
        assert (
            subprocess.check_output(["git", "-C", str(unpacked_dir), "rev-parse", "HEAD"], text=True).strip()
            == head_sha
        )

        # Wrong metadata commit is rejected (commit absent from the verified bundle), still outside any repo.
        wrong_dir = tmp_path / "unpacked_wrong"
        wrong_env = {**real_git_env, "TEST_UNPACK_DIR": str(wrong_dir)}
        wrong_cmd = real_git_cmd.replace(head_sha, "0123456789abcdef0123456789abcdef01234567") + "; echo SHOULD_NOT_REACH"
        wrong_res = subprocess.run(
            [bash_exe, "-c", wrong_cmd],
            env=wrong_env,
            cwd=str(tmp_path),
            capture_output=True,
            text=True,
            check=False,
        )
        assert wrong_res.returncode != 0
        assert "SHOULD_NOT_REACH" not in wrong_res.stdout
        assert not (wrong_dir / "README.md").exists()

    # B3: configure_docker_registry_mirrors is idempotent and preserves existing daemon.json keys/mirrors.
    daemon_dir = tmp_path / "docker_etc"
    daemon_dir.mkdir()
    daemon_file = daemon_dir / "daemon.json"
    daemon_file.write_text(
        json.dumps({"log-driver": "json-file", "registry-mirrors": ["https://existing.example"]}),
        encoding="utf-8",
    )
    b3_cmd = (
        path_setup
        + 'if command -v cygpath >/dev/null 2>&1; then DF="$(cygpath -u "$TEST_DAEMON_JSON")"; '
        + 'else DF="$TEST_DAEMON_JSON"; fi; '
        + 'source "$SCRIPT_U"; '
        + 'configure_docker_registry_mirrors "$DF"; '
        + 'configure_docker_registry_mirrors "$DF"'
    )
    b3_res = subprocess.run(
        [bash_exe, "-c", b3_cmd],
        env={**shim_env, "TEST_DAEMON_JSON": str(daemon_file)},
        capture_output=True,
        text=True,
        check=False,
    )
    assert b3_res.returncode == 0, b3_res.stderr + b3_res.stdout
    daemon_cfg = json.loads(daemon_file.read_text(encoding="utf-8"))
    assert daemon_cfg["log-driver"] == "json-file"
    assert daemon_cfg["registry-mirrors"] == ["https://mirror.gcr.io", "https://existing.example"]

    # B2 + B1: pre-pull logs real non-zero rc, remains best-effort, and reaches BuildKit build;
    # BuildKit failure triggers one legacy DOCKER_BUILDKIT=0 retry; both failing emits BUILD_FAILED with both tails.
    b1_shims = tmp_path / "b1_shims"
    b1_shims.mkdir()
    _write_lf_script(
        b1_shims / "sleep",
        "#!/usr/bin/env bash\nexit 0\n",
    )
    _write_lf_script(
        b1_shims / "docker",
        "#!/usr/bin/env bash\n"
        'echo "docker mode=${TEST_DOCKER_MODE:-ok} buildkit=${DOCKER_BUILDKIT:-unset} args=$*" >> "$TEST_STATE_DIR/docker_calls.log"\n'
        'if [[ "${1:-}" == "pull" ]]; then\n'
        '  echo "simulated pull error"\n'
        "  exit 17\n"
        "fi\n"
        'if [[ "${1:-}" == "build" ]]; then\n'
        '  mode="${TEST_DOCKER_MODE:-legacy_ok}"\n'
        '  if [[ "${DOCKER_BUILDKIT:-}" == "1" ]]; then\n'
        '    for n in $(seq -w 1 90); do echo "buildkit-step-line-$n"; done\n'
        '    echo "buildkit-tail-marker token=secret-bk-tok"\n'
        '    if [[ "$mode" == "buildkit_ok" ]]; then exit 0; fi\n'
        "    exit 13\n"
        "  fi\n"
        '  if [[ "$mode" == "both_fail" ]]; then\n'
        '    for n in $(seq -w 1 90); do echo "legacy-step-line-$n"; done\n'
        '    echo "legacy-tail-marker Bearer ' + fake_gcp_tok + '"\n'
        "    exit 29\n"
        "  fi\n"
        '  echo "legacy-build-ok"\n'
        "  exit 0\n"
        "fi\n"
        "exit 0\n",
    )

    def _run_b1(mode: str, script_snippet: str, state_subdir: str, timeout_budget: int = 120) -> subprocess.CompletedProcess[str]:
        sdir = tmp_path / state_subdir
        sdir.mkdir(exist_ok=True)
        cmd = (
            path_setup
            + "if command -v cygpath >/dev/null 2>&1; then "
            + 'export PATH="$(cygpath -u "$TEST_B1_SHIMS"):$PATH"; '
            + "else "
            + 'export PATH="$TEST_B1_SHIMS:$PATH"; fi; '
            + f'export TEST_DOCKER_MODE="{mode}"; '
            + 'source "$SCRIPT_U"; trap cleanup_and_shutdown EXIT; '
            + '_BUILD_RECEIPT_URI="gs://demo-project-dataforge-m5-m5token1/build_receipts/b1.json"; '
            + f'_BUILD_COMMIT_SHA="{commit_sha}"; '
            + script_snippet.format(budget=timeout_budget)
        )
        return subprocess.run(
            [bash_exe, "-c", cmd],
            env={**shim_env, "TEST_B1_SHIMS": str(b1_shims), "TEST_STATE_DIR": str(sdir)},
            capture_output=True,
            text=True,
            check=False,
        )

    # B1a + B2: pull fails with rc=17 (logged as rc=17, NOT rc=0), continues to BuildKit build which succeeds.
    prepull_snippet = (
        'pull_rc=0; '
        'run_step_logged "docker_pull_airflow_base" docker_pull_with_retry "repo/base@sha256:' + ("a" * 64) + '" 5s 2 || pull_rc=$?; '
        'echo "after_pull_rc=$pull_rc"; '
        'docker_build_with_fallback "docker_build_airflow" {budget} "Dockerfile" "img:tag" "." "' + commit_sha + '"'
    )
    res_prepull = _run_b1("buildkit_ok", prepull_snippet, "b1_prepull")
    assert res_prepull.returncode == 0, res_prepull.stdout + res_prepull.stderr
    assert "failed (rc=17)" in res_prepull.stdout
    assert "failed (rc=0)" not in res_prepull.stdout
    assert "after_pull_rc=17" in res_prepull.stdout
    calls_prepull = (tmp_path / "b1_prepull" / "docker_calls.log").read_text(encoding="utf-8").splitlines()
    assert sum("args=pull " in c for c in calls_prepull) == 2
    assert [c for c in calls_prepull if "args=build " in c] == [c for c in calls_prepull if "buildkit=1 args=build " in c]

    # B1b: BuildKit failure triggers legacy DOCKER_BUILDKIT=0 retry ONCE and succeeds cleanly.
    fallback_snippet = 'docker_build_with_fallback "docker_build_airflow" {budget} "Dockerfile" "img:tag" "." "' + commit_sha + '"'
    res_fallback = _run_b1("legacy_ok", fallback_snippet, "b1_fallback")
    assert res_fallback.returncode == 0, res_fallback.stdout + res_fallback.stderr
    assert "legacy-build-ok" in res_fallback.stdout
    calls_fallback = (tmp_path / "b1_fallback" / "docker_calls.log").read_text(encoding="utf-8").splitlines()
    build_calls_fallback = [c for c in calls_fallback if "args=build " in c]
    assert len(build_calls_fallback) == 2
    assert "buildkit=1 args=build " in build_calls_fallback[0]
    assert "buildkit=0 args=build " in build_calls_fallback[1]

    # B1c: Both BuildKit and legacy fail -> BUILD_FAILED on docker_build_airflow_legacy rc=29 with BOTH redacted tails.
    res_both = _run_b1("both_fail", fallback_snippet, "b1_both_fail")
    assert res_both.returncode == 29
    assert "BUILD_FAILED step=docker_build_airflow_legacy rc=29" in (res_both.stdout + res_both.stderr)
    both_receipt = json.loads((tmp_path / "b1_both_fail" / "uploaded.json").read_text(encoding="utf-8"))
    assert both_receipt["status"] == "BUILD_FAILED"
    assert both_receipt["failed_step"] == "docker_build_airflow_legacy"
    assert both_receipt["rc"] == 29
    both_tail = both_receipt["log_tail"]
    assert "buildkit-step-line-90" in both_tail and "buildkit-tail-marker" in both_tail
    assert "legacy-step-line-90" in both_tail and "legacy-tail-marker" in both_tail
    assert "secret-bk-tok" not in both_tail and fake_gcp_tok not in both_tail

    # B5: Second wrapper on the same step ("fetch_and_verify_bundle") preserves gcs_download + verify output in log_tail.
    b5_state = tmp_path / "b5_state"
    b5_state.mkdir()
    b5_cmd = (
        path_setup
        + 'source "$SCRIPT_U"; trap cleanup_and_shutdown EXIT; '
        + '_BUILD_RECEIPT_URI="gs://demo-project-dataforge-m5-m5token1/build_receipts/b5.json"; '
        + f'_BUILD_COMMIT_SHA="{commit_sha}"; '
        + 'fake_dl() { echo "gcs-download-step-output"; }; '
        + 'fake_verify() { echo "verify-sha256-step-output"; }; '
        + 'fake_unpack() { echo "unpack-failed-boom" >&2; return 19; }; '
        + 'run_step_logged "fetch_and_verify_bundle" fake_dl; '
        + 'run_step_logged "fetch_and_verify_bundle" fake_verify; '
        + 'run_step_logged "fetch_and_verify_bundle" fake_unpack'
    )
    res_b5 = subprocess.run(
        [bash_exe, "-c", b5_cmd],
        env={**shim_env, "TEST_STATE_DIR": str(b5_state)},
        capture_output=True,
        text=True,
        check=False,
    )
    assert res_b5.returncode == 19
    b5_receipt = json.loads((b5_state / "uploaded.json").read_text(encoding="utf-8"))
    assert b5_receipt["failed_step"] == "fetch_and_verify_bundle"
    assert b5_receipt["rc"] == 19
    b5_tail = b5_receipt["log_tail"]
    assert "gcs-download-step-output" in b5_tail
    assert "verify-sha256-step-output" in b5_tail
    assert "unpack-failed-boom" in b5_tail

    # B5 failure inside run_step_logged("fetch_and_verify_bundle", gcs_download) captures stderr and leaks no header file.
    b5_dl_state = tmp_path / "b5_dl_state"
    b5_dl_state.mkdir()
    b5_dl_hdr = tmp_path / "b5_dl_hdr"
    b5_dl_hdr.mkdir()
    b5_dl_shims = tmp_path / "b5_dl_shims"
    b5_dl_shims.mkdir()
    _write_lf_script(
        b5_dl_shims / "curl",
        "#!/usr/bin/env bash\n"
        'args="$*"\n'
        'if [[ "$args" == *"service-accounts/default/token"* ]]; then printf \'{"access_token":"secret-bearer-b5"}\'; exit 0; fi\n'
        'if [[ "$args" == *"?alt=media"* ]]; then echo "curl: (22) The requested URL returned error: 404" >&2; exit 22; fi\n'
        "for a in \"$@\"; do :; done\n"
        'if [[ "$args" == *"upload/storage/v1"* ]]; then\n'
        '  prev=""\n'
        '  for a in "$@"; do if [[ "$prev" == "--data-binary" ]]; then cp "${a#@}" "$TEST_STATE_DIR/uploaded.json"; fi; prev="$a"; done\n'
        "fi\n"
        "exit 0\n",
    )
    b5_dl_cmd = (
        path_setup
        + "if command -v cygpath >/dev/null 2>&1; then "
        + 'export TMPDIR="$(cygpath -u "$TEST_HEADER_TMP")"; export PATH="$(cygpath -u "$TEST_B5_SHIMS"):$PATH"; '
        + "else "
        + 'export TMPDIR="$TEST_HEADER_TMP"; export PATH="$TEST_B5_SHIMS:$PATH"; fi; '
        + 'source "$SCRIPT_U"; trap cleanup_and_shutdown EXIT; '
        + '_BUILD_RECEIPT_URI="gs://demo-project-dataforge-m5-m5token1/build_receipts/b5dl.json"; '
        + f'_BUILD_COMMIT_SHA="{commit_sha}"; '
        + 'run_step_logged "fetch_and_verify_bundle" gcs_download "gs://demo-project-dataforge-m5-m5token1/bundles/main.bundle" "$TMPDIR/out.bundle"'
    )
    res_b5_dl = subprocess.run(
        [bash_exe, "-c", b5_dl_cmd],
        env={**shim_env, "TEST_STATE_DIR": str(b5_dl_state), "TEST_HEADER_TMP": str(b5_dl_hdr), "TEST_B5_SHIMS": str(b5_dl_shims)},
        capture_output=True,
        text=True,
        check=False,
    )
    assert res_b5_dl.returncode == 22
    assert list(b5_dl_hdr.iterdir()) == []
    b5_dl_receipt = json.loads((b5_dl_state / "uploaded.json").read_text(encoding="utf-8"))
    assert "404" in b5_dl_receipt["log_tail"]
    assert "secret-bearer-b5" not in b5_dl_receipt["log_tail"]

    # Official Docker apt upgrade path (attempt 3 boot disk with legacy docker.io present + wrong GPG key rejection)
    up_shims = tmp_path / "up_shims"
    up_shims.mkdir()
    _write_lf_script(
        up_shims / "dpkg",
        "#!/usr/bin/env bash\nif [[ \"$1\" == \"--print-architecture\" ]]; then echo amd64; exit 0; fi\nexit 0\n",
    )
    _write_lf_script(
        up_shims / "dpkg-query",
        "#!/usr/bin/env bash\n"
        'pkg="${@: -1}"\n'
        'if [[ "$pkg" == "docker.io" || "$pkg" == "containerd" || "$pkg" == "runc" ]]; then\n'
        '  echo "install ok installed"; exit 0\n'
        "fi\n"
        "exit 1\n",
    )
    _write_lf_script(
        up_shims / "systemctl",
        '#!/usr/bin/env bash\necho "systemctl $*" >> "$TEST_STATE_DIR/up_calls.log"\nexit 0\n',
    )
    _write_lf_script(
        up_shims / "apt-get",
        '#!/usr/bin/env bash\necho "apt-get $*" >> "$TEST_STATE_DIR/up_calls.log"\nexit 0\n',
    )
    _write_lf_script(
        up_shims / "curl",
        "#!/usr/bin/env bash\n"
        'prev=""; out=""\n'
        'for a in "$@"; do\n'
        '  if [[ "$prev" == "-o" ]]; then out="$a"; fi\n'
        '  prev="$a"\n'
        "done\n"
        'if [[ -n "$out" ]]; then printf "FAKE-KEY" > "$out"; fi\n'
        "exit 0\n",
    )
    _write_lf_script(
        up_shims / "gpg",
        "#!/usr/bin/env bash\n"
        'args="$*"\n'
        'echo "gpg $args" >> "$TEST_STATE_DIR/up_calls.log"\n'
        'if [[ "$args" == *"--with-colons"* ]]; then\n'
        '  fpr="${TEST_GPG_FPR:-9DC858229FC7DD38854AE2D88D81803C0EBFCD88}"\n'
        '  printf "tru::1:1700000000:0:3:1:5\\npub:-:4096:1:8D81803C0EBFCD88:1487797392:::-:::scSC:\\nfpr:::::::::%s:\\n" "$fpr"\n'
        "  exit 0\n"
        "fi\n"
        'if [[ "$args" == *"--dearmor"* ]]; then\n'
        '  prev=""; out=""\n'
        '  for a in "$@"; do if [[ "$prev" == "-o" ]]; then out="$a"; fi; prev="$a"; done\n'
        '  printf "DEARMORED" > "$out"\n'
        "  exit 0\n"
        "fi\n"
        "exit 0\n",
    )

    def _run_upgrade(fpr: str, sub: str) -> subprocess.CompletedProcess[str]:
        sd = tmp_path / sub
        sd.mkdir(exist_ok=True)
        keyring_f = sd / "keyrings" / "docker.gpg"
        list_f = sd / "sources.list.d" / "docker.list"
        up_cmd = (
            path_setup
            + "if command -v cygpath >/dev/null 2>&1; then "
            + 'export PATH="$(cygpath -u "$TEST_UP_SHIMS"):$PATH"; '
            + 'KR="$(cygpath -u "$TEST_KR")"; DL="$(cygpath -u "$TEST_DL")"; '
            + "else "
            + 'export PATH="$TEST_UP_SHIMS:$PATH"; KR="$TEST_KR"; DL="$TEST_DL"; fi; '
            + 'source "$SCRIPT_U"; '
            + 'DOCKER_APT_KEYRING="$KR"; DOCKER_APT_LIST="$DL"; '
            + "ensure_build_packages"
        )
        return subprocess.run(
            [bash_exe, "-c", up_cmd],
            env={
                **shim_env,
                "TEST_UP_SHIMS": str(up_shims),
                "TEST_STATE_DIR": str(sd),
                "TEST_KR": str(keyring_f),
                "TEST_DL": str(list_f),
                "TEST_GPG_FPR": fpr,
            },
            capture_output=True,
            text=True,
            check=False,
        )

    res_up_ok = _run_upgrade("9DC858229FC7DD38854AE2D88D81803C0EBFCD88", "up_ok")
    assert res_up_ok.returncode == 0, res_up_ok.stdout + res_up_ok.stderr
    up_calls = (tmp_path / "up_ok" / "up_calls.log").read_text(encoding="utf-8").splitlines()
    remove_idx = next(i for i, line in enumerate(up_calls) if "apt-get remove --yes docker.io containerd runc" in line)
    colons_idx = next(i for i, line in enumerate(up_calls) if "gpg --batch --show-keys --with-colons" in line)
    dearmor_idx = next(i for i, line in enumerate(up_calls) if "gpg --batch --yes --dearmor" in line)
    install_idx = next(i for i, line in enumerate(up_calls) if "apt-get install --yes --no-install-recommends docker-ce=" in line)
    assert remove_idx < install_idx and colons_idx < dearmor_idx < install_idx
    assert "docker-ce=5:28.5.2-1~debian.12~bookworm" in up_calls[install_idx]
    assert "docker-ce-cli=5:28.5.2-1~debian.12~bookworm" in up_calls[install_idx]
    assert "containerd.io=1.7.29-1~debian.12~bookworm" in up_calls[install_idx]
    assert "docker-buildx-plugin=0.29.1-1~debian.12~bookworm" in up_calls[install_idx]
    assert "docker-compose-plugin=2.40.3-1~debian.12~bookworm" in up_calls[install_idx]
    assert (tmp_path / "up_ok" / "keyrings" / "docker.gpg").is_file()
    docker_list_txt = (tmp_path / "up_ok" / "sources.list.d" / "docker.list").read_text(encoding="utf-8")
    assert "https://download.docker.com/linux/debian bookworm stable" in docker_list_txt
    assert "arch=amd64 signed-by=" in docker_list_txt

    res_up_bad_fpr = _run_upgrade("0000000000000000000000000000000000000000", "up_bad")
    assert res_up_bad_fpr.returncode != 0
    assert "Build rejected" in (res_up_bad_fpr.stdout + res_up_bad_fpr.stderr)
    assert not (tmp_path / "up_bad" / "keyrings" / "docker.gpg").exists()
    assert not (tmp_path / "up_bad" / "sources.list.d" / "docker.list").exists()
    bad_calls = (tmp_path / "up_bad" / "up_calls.log").read_text(encoding="utf-8")
    assert "--dearmor" not in bad_calls and "apt-get install" not in bad_calls


def test_runtime_and_builder_use_the_same_pinned_docker_package_set() -> None:
    build_text = (SOAK_DEPLOY / "build_images.sh").read_text(encoding="utf-8")
    runtime_text = (SOAK_DEPLOY / "startup_soak.sh").read_text(encoding="utf-8")
    package_vars = (
        "DOCKER_CE_VERSION",
        "DOCKER_CE_CLI_VERSION",
        "CONTAINERD_IO_VERSION",
        "DOCKER_BUILDX_PLUGIN_VERSION",
        "DOCKER_COMPOSE_PLUGIN_VERSION",
    )
    values: list[dict[str, str]] = []
    for text in (build_text, runtime_text):
        matches = dict(re.findall(r'^([A-Z_]+_VERSION)="([^"]+)"$', text, re.M))
        values.append({name: matches[name] for name in package_vars})
        for package, variable in (
            ("docker-ce", "DOCKER_CE_VERSION"),
            ("docker-ce-cli", "DOCKER_CE_CLI_VERSION"),
            ("containerd.io", "CONTAINERD_IO_VERSION"),
            ("docker-buildx-plugin", "DOCKER_BUILDX_PLUGIN_VERSION"),
            ("docker-compose-plugin", "DOCKER_COMPOSE_PLUGIN_VERSION"),
        ):
            assert f'"{package}=${{{variable}}}"' in text
        assert not re.search(r'apt-get\s+install[^\n]*\bdocker\.io(?:=|\s|$)', text)
        assert not re.search(r'apt-get\s+install[^\n]*\bdocker-compose(?:=|\s|$)', text)
        assert "docker.io" not in text
    assert values[0] == values[1]
    assert values[0]["DOCKER_COMPOSE_PLUGIN_VERSION"] == "2.40.3-1~debian.12~bookworm"


def test_r2_1_authorized_vm_runtime_env_and_r2_2_dq_p1_no_duplicate_deadline_alert() -> None:
    """Live scheduling stays off by default and only explicit stage-d metadata enables it."""
    compose_doc = yaml.safe_load((SOAK_DEPLOY / "compose.soak.yaml").read_text(encoding="utf-8"))
    for svc in ("airflow-api-server", "airflow-scheduler", "airflow-dag-processor", "airflow-triggerer"):
        env = compose_doc["services"][svc]["environment"]
        assert env["DATAFORGE_SOAK_EXECUTION_MODE"] == "${DATAFORGE_SOAK_EXECUTION_MODE:-}"
        assert env["DATAFORGE_SOAK_LIVE_SCHEDULE"] == "${DATAFORGE_SOAK_LIVE_SCHEDULE:-disabled}"

    boot_env = bootstrap_soak._compose_environment(
        project_id="demo-project",
        email="dataforge-m5-airflow-m5token1@demo-project.iam.gserviceaccount.com",
        image="us-central1-docker.pkg.dev/demo-project/dataforge-m5-m5token1/airflow@sha256:" + ("a" * 64),
        run_token="m5token1",
        cloud_enabled="false",
    )
    assert boot_env["DATAFORGE_SOAK_EXECUTION_MODE"] == "authorized_vm"
    assert boot_env["DATAFORGE_SOAK_LIVE_SCHEDULE"] == "disabled"
    enabled_env = bootstrap_soak._compose_environment(
        project_id="demo-project",
        email="dataforge-m5-airflow-m5token1@demo-project.iam.gserviceaccount.com",
        image="us-central1-docker.pkg.dev/demo-project/dataforge-m5-m5token1/airflow@sha256:" + ("a" * 64),
        run_token="m5token1",
        cloud_enabled="true",
        live_schedule="enabled",
    )
    assert enabled_env["DATAFORGE_SOAK_LIVE_SCHEDULE"] == "enabled"
    with pytest.raises(bootstrap_soak.SoakBootstrapError, match="weather Cloud Run gate"):
        bootstrap_soak._compose_environment(
            project_id="demo-project",
            email="dataforge-m5-airflow-m5token1@demo-project.iam.gserviceaccount.com",
            image="us-central1-docker.pkg.dev/demo-project/dataforge-m5-m5token1/airflow@sha256:" + ("a" * 64),
            run_token="m5token1",
            cloud_enabled="false",
            live_schedule="enabled",
        )

    mon_tf = (SOAK_TF / "monitoring.tf").read_text(encoding="utf-8")
    dq_p1_block = _extract_resource_block(mon_tf, "google_monitoring_alert_policy", "dq_p1")
    cond_filters = [
        line.strip().replace('\\"', "'")
        for line in dq_p1_block.splitlines()
        if line.strip().startswith("filter")
    ]
    assert len(cond_filters) == 2
    assert "metric.label.severity='P1'" in cond_filters[0]
    assert "metric.label.event_type='DQ_GATE_FAILED'" in cond_filters[0]
    assert "metric.label.event_type='SOAK_DEADLINE_MISSED'" in cond_filters[1]
    assert "metric.label.event_type='SOAK_DEADLINE_MISSED'" not in cond_filters[0]

    # Condition 1 & Condition 2 must be mutually exclusive for a SOAK_DEADLINE_MISSED event w/ severity=P1.
    deadline_event = {"event_type": "SOAK_DEADLINE_MISSED", "severity": "P1"}
    cond1_matches = (
        deadline_event["severity"] == "P1" and deadline_event["event_type"] == "DQ_GATE_FAILED"
    )
    cond2_matches = deadline_event["event_type"] == "SOAK_DEADLINE_MISSED"
    assert (cond1_matches, cond2_matches) == (False, True)


def test_c2r_terraform_variables_allow_build_with_c2_resources_and_keep_runtime_guards() -> None:
    """c2r allows vm_mode='build' with weather/monitoring only when temp AR writer + build inputs are set."""
    vars_text = (SOAK_TF / "variables.tf").read_text(encoding="utf-8")

    def _var_block(name: str) -> str:
        match = re.search(rf'variable "{re.escape(name)}"\s*\{{(.*?)\n\}}', vars_text, re.S)
        assert match is not None, f"missing variable {name}"
        return match.group(1)

    weather_blk = _var_block("enable_weather_job")
    mon_blk = _var_block("enable_monitoring")
    alerts_blk = _var_block("enable_alert_policies")
    vm_blk = _var_block("enable_vm")
    sched_blk = _var_block("enable_schedule")
    budget_blk = _var_block("enable_budget")
    dag_blk = _var_block("airflow_dag_enabled")

    # c2r allowances: weather job and monitoring (metrics/dashboard/disabled alerts) permit vm_mode='build'
    # ONLY when temporary_ar_writer_enabled=true and all three build bundle inputs are present.
    for blk in (weather_blk, mon_blk):
        assert "var.temporary_ar_writer_enabled" in blk
        assert "var.build_bundle_gcs_uri != null" in blk
        assert "var.build_bundle_sha256 != null" in blk
        assert "var.build_commit_sha != null" in blk

    # Guards that must remain strictly forbidden in vm_mode='build' and in runtime with temp AR writer:
    for blk in (alerts_blk, sched_blk, budget_blk, dag_blk):
        assert 'var.vm_mode != "build"' in blk
        assert "var.temporary_ar_writer_enabled" not in blk
    assert '!var.temporary_ar_writer_enabled' in vm_blk
    assert vars_text.count('vm_mode != "build"') >= 6

    # Evaluate the exact Terraform validation rules over truth-table scenarios.
    def _tf_c2r_valid(
        *,
        vm_mode: str,
        enable_weather_job: bool,
        enable_monitoring: bool,
        enable_alert_policies: bool,
        enable_schedule: bool,
        enable_budget: bool,
        airflow_dag_enabled: bool,
        temporary_ar_writer_enabled: bool,
        has_build_inputs: bool,
    ) -> bool:
        build_ready = temporary_ar_writer_enabled and has_build_inputs
        weather_ok = (not enable_weather_job) or (vm_mode != "build" or build_ready)
        mon_ok = (not enable_monitoring) or (vm_mode != "build" or build_ready)
        alerts_ok = (not enable_alert_policies) or (enable_monitoring and vm_mode != "build")
        sched_ok = (not enable_schedule) or (vm_mode != "build")
        budget_ok = (not enable_budget) or (vm_mode != "build")
        dag_ok = (not airflow_dag_enabled) or (vm_mode != "build")
        vm_ok = (
            (vm_mode == "runtime" and not temporary_ar_writer_enabled)
            or (vm_mode == "build" and build_ready)
        )
        return all((weather_ok, mon_ok, alerts_ok, sched_ok, budget_ok, dag_ok, vm_ok))

    # c2r happy path passes:
    assert _tf_c2r_valid(
        vm_mode="build",
        enable_weather_job=True,
        enable_monitoring=True,
        enable_alert_policies=False,
        enable_schedule=False,
        enable_budget=False,
        airflow_dag_enabled=False,
        temporary_ar_writer_enabled=True,
        has_build_inputs=True,
    )
    # Missing build inputs, disabled temp AR writer, or enabled alerts/schedule/budget/dag fail:
    for bad_kwargs in (
        {"temporary_ar_writer_enabled": False},
        {"has_build_inputs": False},
        {"enable_alert_policies": True},
        {"enable_schedule": True},
        {"enable_budget": True},
        {"airflow_dag_enabled": True},
    ):
        assert not _tf_c2r_valid(
            vm_mode=str(bad_kwargs.get("vm_mode", "build")),
            enable_weather_job=bool(bad_kwargs.get("enable_weather_job", True)),
            enable_monitoring=bool(bad_kwargs.get("enable_monitoring", True)),
            enable_alert_policies=bool(bad_kwargs.get("enable_alert_policies", False)),
            enable_schedule=bool(bad_kwargs.get("enable_schedule", False)),
            enable_budget=bool(bad_kwargs.get("enable_budget", False)),
            airflow_dag_enabled=bool(bad_kwargs.get("airflow_dag_enabled", False)),
            temporary_ar_writer_enabled=bool(bad_kwargs.get("temporary_ar_writer_enabled", True)),
            has_build_inputs=bool(bad_kwargs.get("has_build_inputs", True)),
        ), bad_kwargs
    # Runtime with temporary_ar_writer_enabled=true must remain rejected:
    assert not _tf_c2r_valid(
        vm_mode="runtime",
        enable_weather_job=True,
        enable_monitoring=True,
        enable_alert_policies=False,
        enable_schedule=False,
        enable_budget=False,
        airflow_dag_enabled=False,
        temporary_ar_writer_enabled=True,
        has_build_inputs=False,
    )
