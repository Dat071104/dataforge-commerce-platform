"""Static isolation guards for the dedicated lakehouse Terraform root."""

from __future__ import annotations

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
TF_DIR = ROOT / "cloud" / "terraform" / "lakehouse"
REQUIRED_TF_FILES = ("versions.tf", "variables.tf", "main.tf", "iam.tf", "outputs.tf")

QUOTED_DEFAULT = '"' + "default" + '"'
EMAIL_PATTERN = re.compile(r"\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b")
WINDOWS_DRIVE_PATTERN = re.compile(r"[A-Za-z]:\\")
GENERATED_DIR = ".terraform"


def _tf_files() -> list[Path]:
    return [TF_DIR / name for name in REQUIRED_TF_FILES]


def _tf_text() -> str:
    return "\n".join(path.read_text(encoding="utf-8") for path in _tf_files())


def _root_files() -> list[Path]:
    files: list[Path] = []
    for path in sorted(TF_DIR.rglob("*")):
        if path.is_file() and GENERATED_DIR not in path.parts:
            files.append(path)
    return files


def _root_text() -> str:
    return "\n".join(path.read_text(encoding="utf-8") for path in _root_files())


def _resource_block(text: str, kind: str, name: str) -> str:
    match = re.search(rf'resource\s+"{kind}"\s+"{name}"\s*\{{', text)
    assert match is not None, f"missing resource {kind}.{name}"
    depth = 0
    for index in range(match.end() - 1, len(text)):
        character = text[index]
        if character == "{":
            depth += 1
        elif character == "}":
            depth -= 1
            if depth == 0:
                return text[match.start() : index + 1]
    raise AssertionError(f"unbalanced block for {kind}.{name}")


def _new_deliverable_paths() -> list[Path]:
    paths: list[Path] = []
    paths.extend(path for path in _root_files())
    paths.extend(
        path
        for path in sorted((ROOT / "src" / "dataforge" / "lakehouse").glob("*.py"))
        if path.is_file()
    )
    for relative in (
        "scripts/lakehouse_spike_write.py",
        "scripts/lakehouse_spike_verify.py",
        "scripts/lakehouse_biglake_ddl.sql",
        "tests/unit/test_lakehouse_config.py",
        "tests/unit/test_lakehouse_terraform_isolation.py",
        "docs/benchmarks/biglake_delta_spike.md",
    ):
        candidate = ROOT / relative
        if candidate.exists():
            paths.append(candidate)
    return paths


def test_required_lakehouse_root_files_exist() -> None:
    for path in _tf_files():
        assert path.is_file(), path
    assert (TF_DIR / "terraform.tfvars.example").is_file()
    assert (TF_DIR / ".gitignore").is_file()
    assert (TF_DIR / "userdata" / "lakehouse_bootstrap.sh").is_file()


def test_versions_and_provider_are_pinned() -> None:
    versions = (TF_DIR / "versions.tf").read_text(encoding="utf-8")
    assert 'required_version = ">= 1.5.0"' in versions
    assert 'source  = "hashicorp/google"' in versions
    assert 'version = "= 8.9.0"' in versions


def test_dedicated_network_and_vm_names_are_defined() -> None:
    text = _tf_text()
    assert 'vpc_name           = "dataforge-lakehouse-vpc"' in text
    assert 'subnet_name        = "dataforge-lakehouse-subnet"' in text
    assert 'firewall_name      = "dataforge-lakehouse-allow-iap"' in text
    assert 'vm_name            = "dataforge-lakehouse-v2"' in text
    assert 'vm_tag             = "dataforge-lakehouse-v2"' in text
    assert 'service_account_id = "dataforge-lakehouse-v2"' in text
    assert 'connection_id      = "dataforge_lakehouse_v2"' in text
    assert 'ip_cidr_range            = "10.200.0.0/24"' in text
    assert "auto_create_subnetworks = false" in text
    assert 'bucket_name        = "${var.project_id}-dataforge-lakehouse-v2"' in text


def test_firewall_allows_only_iap_ssh() -> None:
    text = _tf_text()
    assert text.count('resource "google_compute_firewall"') == 1
    block = _resource_block(text, "google_compute_firewall", "lakehouse_allow_iap")
    assert 'source_ranges = ["35.235.240.0/20"]' in block
    assert 'ports    = ["22"]' in block
    assert "target_tags   = [local.vm_tag]" in block
    assert "network       = google_compute_network.lakehouse.name" in block
    assert "0.0.0.0/0" not in text
    assert "3389" not in text
    assert "rdp" not in text.lower()


def test_vm_is_isolated_ephemeral_and_uses_os_login() -> None:
    text = _tf_text()
    vm = _resource_block(text, "google_compute_instance", "lakehouse")
    assert "machine_type              = \"e2-standard-4\"" in vm
    assert "name                      = local.vm_name" in vm
    assert "zone                      = var.zone" in vm
    assert "auto_delete = true" in vm
    assert re.search(r"size\s*=\s*50\b", vm)
    assert 'type  = "pd-balanced"' in vm
    assert '"block-project-ssh-keys" = "TRUE"' in vm
    assert '"enable-oslogin"         = "TRUE"' in vm
    assert "deletion_protection       = false" in vm
    assert 'scopes = ["cloud-platform"]' in vm
    assert "network    = google_compute_network.lakehouse.id" in vm
    assert "subnetwork = google_compute_subnetwork.lakehouse.id" in vm
    assert "access_config {}" in vm
    assert 'file("${path.module}/userdata/lakehouse_bootstrap.sh")' in vm
    assert "allow_stopping_for_update = true" in vm


def test_vm_labels_match_lakehouse_contract() -> None:
    text = _tf_text()
    for label_line in (
        'app       = "dataforge"',
        'component = "lakehouse"',
        'version   = "v2"',
        'lifecycle = "ephemeral"',
    ):
        assert label_line in text
    vm = _resource_block(text, "google_compute_instance", "lakehouse")
    assert "labels                    = local.common_labels" in vm


def test_bucket_and_datasets_are_hardened_and_expiring() -> None:
    text = _tf_text()
    bucket = _resource_block(text, "google_storage_bucket", "lakehouse")
    assert "name                        = local.bucket_name" in bucket
    assert "location                    = var.region" in bucket
    assert "uniform_bucket_level_access = true" in bucket
    assert 'public_access_prevention    = "enforced"' in bucket
    assert "force_destroy               = true" in bucket
    assert re.search(r"age\s*=\s*7\b", bucket)
    assert 'type = "Delete"' in bucket
    datasets = _resource_block(text, "google_bigquery_dataset", "lakehouse")
    assert "for_each                    = local.datasets" in datasets
    assert "default_table_expiration_ms = 604800000" in datasets
    assert "delete_contents_on_destroy  = true" in datasets
    assert 'toset(["lakehouse_bronze", "lakehouse_silver", "lakehouse_analytics"])' in text
    connection = _resource_block(text, "google_bigquery_connection", "lakehouse")
    assert "connection_id = local.connection_id" in connection
    assert "cloud_resource {}" in connection


def test_iam_is_least_privilege_and_scoped() -> None:
    iam = (TF_DIR / "iam.tf").read_text(encoding="utf-8")
    for role in (
        "roles/storage.objectAdmin",
        "roles/storage.objectViewer",
        "roles/bigquery.dataEditor",
        "roles/bigquery.dataViewer",
        "roles/bigquery.jobUser",
        "roles/bigquery.connectionUser",
    ):
        assert role in iam
    for forbidden_role in (
        "roles/owner",
        "roles/editor",
        "roles/storage.admin",
        "roles/bigquery.admin",
        "roles/compute.admin",
    ):
        assert forbidden_role not in iam
    assert iam.count('resource "google_project_iam_member"') == 1
    assert 'resource "google_storage_bucket_iam_member" "vm_object_admin"' in iam
    assert 'resource "google_storage_bucket_iam_member" "connection_object_viewer"' in iam
    assert 'resource "google_bigquery_dataset_iam_member" "vm_data_editor"' in iam
    assert 'resource "google_bigquery_dataset_iam_member" "vm_data_viewer"' in iam
    assert 'resource "google_bigquery_connection_iam_member" "vm_connection_user"' in iam
    assert "cloud_resource[0].service_account_id" in iam
    assert "for_each   = google_bigquery_dataset.lakehouse" in iam


def test_root_enforces_strict_isolation_and_no_hardcoded_identities() -> None:
    text = _root_text()
    tf_text = _tf_text()
    assert QUOTED_DEFAULT not in text
    assert re.search(r'network\s*=\s*"default"', text) is None
    assert re.search(r'subnetwork\s*=\s*"default"', text) is None
    assert EMAIL_PATTERN.search(text) is None
    for match in re.finditer(r'project\s*=\s*([^\n]+)', tf_text):
        value = match.group(1).strip()
        assert value in {"var.project_id", '"ubuntu-os-cloud"'}, value
    example_vars = (TF_DIR / "terraform.tfvars.example").read_text(encoding="utf-8")
    assert 'project_id = "your-gcp-project-id"' in example_vars


def test_new_tracked_deliverables_have_no_emails_or_machine_paths() -> None:
    for path in _new_deliverable_paths():
        content = path.read_text(encoding="utf-8")
        assert EMAIL_PATTERN.search(content) is None, path.name
        assert WINDOWS_DRIVE_PATTERN.search(content) is None, path.name


def test_bootstrap_installs_docker_engine_and_compose_plugin() -> None:
    bootstrap = (TF_DIR / "userdata" / "lakehouse_bootstrap.sh").read_text(encoding="utf-8")
    assert "apt-get" in bootstrap
    assert "docker-ce" in bootstrap
    assert "docker-compose-plugin" in bootstrap
    assert "systemctl enable --now docker" in bootstrap
    assert "/opt/dataforge-lakehouse" in bootstrap
    assert "bootstrap.ok" in bootstrap
