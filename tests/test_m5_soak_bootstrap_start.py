"""Exercise the shipped M5 bootstrap start path with fake metadata and process I/O."""

from __future__ import annotations

import base64
import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from deploy.airflow_vm.m5_soak import bootstrap_soak


class _RuntimeReached(Exception):
    """Sentinel representing the persistent Compose runtime staying attached."""


def _install_fake_metadata_and_secrets(
    monkeypatch: pytest.MonkeyPatch,
    *,
    image: str,
) -> dict[str, str]:
    run_token = "m5token1"
    project_id = "example-project"
    passwords = {
        "fernet_key": base64.urlsafe_b64encode(b"s" * 32).decode("ascii"),
        "metadata_db_password": "metadata-secret-value-12345678901234567890",
        "admin_password": "admin-secret-value-12345678901234567890",
        "source_db_password": "source-secret-value-12345678901234567890",
    }
    metadata = {
        "project/project-id": project_id,
        "instance/service-accounts/default/email": (
            f"dataforge-m5-airflow-{run_token}"
            + chr(64)
            + f"{project_id}.iam.gserviceaccount.com"
        ),
        "instance/attributes/dataforge-soak-token": run_token,
        "instance/attributes/dataforge-airflow-image": image,
        "instance/attributes/dataforge-weather-cloud-enabled": "false",
        "instance/attributes/dataforge-soak-start-date": "2026-12-05",
        "instance/attributes/soak-r-timestamp": "2027-01-01T00:00:00Z",
        "instance/attributes/dataforge-soak-live-schedule": "disabled",
        "instance/attributes/dataforge-head-sha": "c" * 40,
    }
    secret_ids = bootstrap_soak.secret_ids_for_token(run_token)
    secret_values = dict(zip(secret_ids.values(), passwords.values(), strict=True))

    def fake_request(
        url: str,
        *,
        headers: dict[str, str] | None = None,
        timeout: float = 10,
    ) -> bytes:
        del headers, timeout
        metadata_prefix = f"{bootstrap_soak.METADATA_ROOT}/"
        if url.startswith(metadata_prefix):
            metadata_path = url[len(metadata_prefix) :]
            if metadata_path == "instance/service-accounts/default/token":
                return json.dumps(
                    {"token_type": "Bearer", "access_token": "fake-token"}
                ).encode("utf-8")
            value = metadata.get(metadata_path)
            if value is None:
                raise AssertionError(f"unexpected fake metadata path: {metadata_path}")
            return value.encode("utf-8")
        for secret_id, value in secret_values.items():
            if f"/secrets/{secret_id}/versions/latest:access" in url:
                return json.dumps(
                    {"payload": {"data": base64.b64encode(value.encode()).decode()}}
                ).encode("utf-8")
        raise AssertionError(f"unexpected fake bootstrap request: {url}")

    monkeypatch.setattr(bootstrap_soak, "_request", fake_request)
    return passwords


def _install_fake_local_mounts(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> Path:
    data_mount = tmp_path / "data-disk"
    data_mount.mkdir()
    secret_dir = tmp_path / "secrets"
    monkeypatch.setattr(bootstrap_soak, "DATA_MOUNT", data_mount)
    monkeypatch.setattr(bootstrap_soak, "PG_DATA_DIR", data_mount / "pgdata")
    monkeypatch.setattr(bootstrap_soak, "AIRFLOW_LOGS_DIR", data_mount / "airflow_logs")
    monkeypatch.setattr(bootstrap_soak, "SECRET_DIR", secret_dir)
    original_read_text = Path.read_text

    def read_with_fake_mounts(
        path: Path,
        *args: Any,
        **kwargs: Any,
    ) -> str:
        if path == Path("/proc/mounts"):
            return f"tmpfs /run tmpfs rw 0 0\n/dev/fake {data_mount.as_posix()} ext4 rw 0 0\n"
        return original_read_text(path, *args, **kwargs)

    monkeypatch.setattr(Path, "read_text", read_with_fake_mounts)
    return secret_dir


def test_real_start_path_accepts_valid_vm_metadata_and_runs_compose(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    image = (
        "us-central1-docker.pkg.dev/example-project/dataforge-m5-m5token1/airflow@sha256:"
        + "a" * 64
    )
    secret_values = _install_fake_metadata_and_secrets(monkeypatch, image=image)
    secret_dir = _install_fake_local_mounts(monkeypatch, tmp_path)
    compose_calls: list[tuple[list[str], dict[str, str]]] = []

    def fake_subprocess_run(
        command: list[str],
        *,
        check: bool,
        env: dict[str, str],
        capture_output: bool = False,
        text: bool = False,
    ) -> SimpleNamespace:
        del check, capture_output, text
        compose_calls.append((command, env))
        if "airflow-api-server" in command:
            raise _RuntimeReached
        return SimpleNamespace(returncode=0, stdout="", stderr="")

    monkeypatch.setattr(bootstrap_soak.subprocess, "run", fake_subprocess_run)
    try:
        with pytest.raises(_RuntimeReached):
            bootstrap_soak._start()

        assert len(compose_calls) == 4
        runtime_command, runtime_env = compose_calls[-1]
        assert "airflow-api-server" in runtime_command
        assert runtime_env["DATAFORGE_IMAGE_DIGEST"] == "sha256:" + "a" * 64
        assert runtime_env["DATAFORGE_HEAD_SHA"] == "c" * 40
        assert runtime_env["DATAFORGE_SOAK_LIVE_SCHEDULE"] == "disabled"
        assert runtime_env["DATAFORGE_DBT_PROFILES_DIR"] == "/opt/dataforge/dbt/dataforge"
        assert runtime_env["DBT_DATAFORGE_PROJECT_ID"] == "example-project"
        assert all(value not in json.dumps(runtime_env) for value in secret_values.values())
        assert {path.name for path in secret_dir.iterdir()} == {
            "fernet_key",
            "metadata_db_password",
            "admin_password",
            "source_db_password",
        }
    finally:
        bootstrap_soak._remove_secret_files(secret_dir)


def test_real_start_path_rejects_invalid_image_metadata_before_compose(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    image = "us-central1-docker.pkg.dev/example-project/dataforge-m5-m5token1/airflow@sha256:invalid"
    _install_fake_metadata_and_secrets(monkeypatch, image=image)
    _install_fake_local_mounts(monkeypatch, tmp_path)
    compose_calls: list[list[str]] = []

    def fake_subprocess_run(
        command: list[str],
        *,
        check: bool,
        env: dict[str, str],
        capture_output: bool = False,
        text: bool = False,
    ) -> SimpleNamespace:
        del check, env, capture_output, text
        compose_calls.append(command)
        return SimpleNamespace(returncode=0, stdout="", stderr="")

    monkeypatch.setattr(bootstrap_soak.subprocess, "run", fake_subprocess_run)
    with pytest.raises(bootstrap_soak.SoakBootstrapError, match="digest-pinned"):
        bootstrap_soak._start()
    assert compose_calls == []
