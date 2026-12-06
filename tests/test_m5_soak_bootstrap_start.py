"""Exercise the shipped M5 bootstrap start path with fake metadata and process I/O."""

from __future__ import annotations

import base64
import json
import re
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


def test_validate_secrets_reports_only_ok_fail_and_never_leaks_secret_values(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    image = (
        "us-central1-docker.pkg.dev/example-project/dataforge-m5-m5token1/airflow@sha256:"
        + "a" * 64
    )
    passwords = _install_fake_metadata_and_secrets(monkeypatch, image=image)
    secret_dir = _install_fake_local_mounts(monkeypatch, tmp_path)
    monkeypatch.setattr(bootstrap_soak.sys, "argv", ["bootstrap_soak.py", "validate-secrets"])

    rc = bootstrap_soak.main()
    captured = capsys.readouterr()

    assert rc == 0
    combined_output = captured.out + captured.err
    for secret_id in (
        "m5-m5token1-fernet",
        "m5-m5token1-metadata-db-password",
        "m5-m5token1-admin-password",
        "m5-m5token1-source-db-password",
    ):
        assert f"SECRET_VALIDATION secret_id={secret_id} status=OK" in captured.out
    for secret_val in passwords.values():
        assert secret_val not in combined_output
        assert all(secret_val not in env_val for env_val in bootstrap_soak.os.environ.values())
    assert not secret_dir.exists()

    # Negative check: one invalid secret fails validation without leaking valid or invalid secret payloads.
    bad_secret_sentinel = "BAD-SHORT-SENTINEL-SECRET"
    original_request = bootstrap_soak._request

    def fake_request_with_bad_secret(
        url: str,
        *,
        headers: dict[str, str] | None = None,
        timeout: float = 10,
    ) -> bytes:
        if "/secrets/m5-m5token1-admin-password/versions/latest:access" in url:
            return json.dumps(
                {"payload": {"data": base64.b64encode(bad_secret_sentinel.encode()).decode()}}
            ).encode("utf-8")
        return original_request(url, headers=headers, timeout=timeout)

    monkeypatch.setattr(bootstrap_soak, "_request", fake_request_with_bad_secret)
    rc_bad = bootstrap_soak.main()
    captured_bad = capsys.readouterr()

    assert rc_bad == 1
    assert "SECRET_VALIDATION secret_id=m5-m5token1-fernet status=OK" in captured_bad.out
    assert "SECRET_VALIDATION secret_id=m5-m5token1-metadata-db-password status=OK" in captured_bad.out
    assert "SECRET_VALIDATION secret_id=m5-m5token1-admin-password status=FAIL" in captured_bad.out
    assert "SECRET_VALIDATION secret_id=m5-m5token1-source-db-password status=OK" in captured_bad.out
    for leaked in (*passwords.values(), bad_secret_sentinel):
        assert leaked not in (captured_bad.out + captured_bad.err)
        assert all(leaked not in env_val for env_val in bootstrap_soak.os.environ.values())
    assert not secret_dir.exists()

    # N-4: unexpected non-SoakBootstrapError exception in validation still logs only OK/FAIL without leaking values.
    unexpected_sentinel = "UNEXPECTED-EXC-SECRET-LEAK-98765"

    def raise_unexpected(_env_name: str, _val: str) -> None:
        raise RuntimeError(unexpected_sentinel)

    monkeypatch.setattr(bootstrap_soak, "_request", original_request)
    monkeypatch.setattr(bootstrap_soak, "_validate_single_secret", raise_unexpected)
    rc_exc = bootstrap_soak.main()
    captured_exc = capsys.readouterr()

    assert rc_exc == 1
    assert "status=FAIL" in captured_exc.out
    for leaked in (*passwords.values(), unexpected_sentinel):
        assert leaked not in (captured_exc.out + captured_exc.err)


def test_selftest_entry_point_exercises_real_bootstrap_sequence_with_throwaway_inputs(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    image = (
        "us-central1-docker.pkg.dev/example-project/dataforge-m5-m5token1/airflow@sha256:"
        + "a" * 64
    )
    compose_file = tmp_path / "compose.soak.yaml"
    compose_file.write_text("services:\n  postgres: {}\n", encoding="utf-8")
    override_file = tmp_path / "compose.selftest.override.yaml"
    override_file.write_text("services:\n  postgres:\n    logging: {}\n", encoding="utf-8")
    work_dir = tmp_path / "selftest_work"
    compose_calls: list[tuple[list[str], dict[str, str]]] = []
    staged_secret_names: set[str] = set()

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
        if "airflow-scheduler" in command:
            sec_path = Path(env["DATAFORGE_SECRET_DIR"])
            staged_secret_names.update(p.name for p in sec_path.iterdir())
        return SimpleNamespace(returncode=0, stdout="", stderr="")

    monkeypatch.setattr(bootstrap_soak.subprocess, "run", fake_subprocess_run)
    monkeypatch.setattr(
        bootstrap_soak.sys,
        "argv",
        [
            "bootstrap_soak.py",
            "selftest",
            "--project-id",
            "example-project",
            "--run-token",
            "m5token1",
            "--email",
            "dataforge-m5-airflow-m5token1" + chr(64) + "example-project.iam.gserviceaccount.com",
            "--image",
            image,
            "--head-sha",
            "c" * 40,
            "--work-dir",
            str(work_dir),
            "--compose-file",
            str(compose_file),
            "--override-file",
            str(override_file),
            "--soak-start-date",
            "2026-12-05",
            "--project-name",
            "dataforge-m5-selftest",
        ],
    )

    rc = bootstrap_soak.main()

    assert rc == 0
    assert staged_secret_names == {
        "fernet_key",
        "metadata_db_password",
        "admin_password",
        "source_db_password",
    }
    assert not (work_dir / "secrets").exists()
    assert len(compose_calls) == 5
    commands = [cmd for cmd, _ in compose_calls]
    assert "postgres" in commands[0] and "up" in commands[0]
    assert "pg_isready" in commands[1]
    assert "airflow-init" in commands[2]
    assert "airflow-scheduler" in commands[3]
    assert "airflow db migrate && airflow dags test dataforge_daily_platform" in commands[3][-1]
    assert "down" in commands[4] and "--volumes" in commands[4]
    selftest_env = compose_calls[3][1]
    assert selftest_env["DATAFORGE_SOAK_EXECUTION_MODE"] == ""
    assert selftest_env["DATAFORGE_SOAK_LIVE_SCHEDULE"] == "disabled"
    assert selftest_env["DATAFORGE_WEATHER_CLOUD_ENABLED"] == "false"
    assert selftest_env["DATAFORGE_IMAGE_DIGEST"] == "sha256:" + "a" * 64
    assert selftest_env["DATAFORGE_HEAD_SHA"] == "c" * 40
    assert selftest_env["DATAFORGE_SECRET_DIR"] == (work_dir / "secrets").resolve().as_posix()
    assert selftest_env["DATAFORGE_PG_DATA_DIR"] == (work_dir / "pgdata").resolve().as_posix()

    # P1-K: derive the exact build_images.sh self-test path expression from build_images.sh rather than hardcoding.
    build_script_path = Path(__file__).resolve().parents[1] / "deploy" / "airflow_vm" / "m5_soak" / "build_images.sh"
    build_text = build_script_path.read_text(encoding="utf-8")
    data_mount_match = re.search(r'^\s*local data_mount="([^"]+)"$', build_text, re.M)
    work_dir_match = re.search(r'^\s*local work_dir="\$\{data_mount\}/c1_build_\$\{commit_sha:0:12\}"$', build_text, re.M)
    selftest_dir_match = re.search(r'^\s*local self_test_dir="\$\{work_dir\}/self_test"$', build_text, re.M)
    assert data_mount_match and work_dir_match and selftest_dir_match
    commit_sha = "51eafab19c92c8195a51234f554efd6363620693"
    exact_vm_mount = data_mount_match.group(1)
    exact_script_work_dir = f"{exact_vm_mount}/c1_build_{commit_sha[:12]}/self_test"
    # Verify against real un-monkeypatched DATA_MOUNT/PG_DATA_DIR/AIRFLOW_LOGS_DIR/SECRET_DIR constants.
    assert bootstrap_soak._validate_selftest_work_dir(Path(exact_script_work_dir)) == Path(exact_script_work_dir).resolve()

    # Also exercise full _selftest execution with fake_mount structured like build_images.sh.
    fake_mount = tmp_path / "dataforge-soak-data"
    fake_mount.mkdir()
    fake_pgdata = fake_mount / "pgdata"
    fake_logs = fake_mount / "airflow_logs"
    fake_secrets = tmp_path / "run-airflow-secrets"
    fake_pgdata.mkdir()
    fake_logs.mkdir()
    fake_secrets.mkdir()
    monkeypatch.setattr(bootstrap_soak, "DATA_MOUNT", fake_mount)
    monkeypatch.setattr(bootstrap_soak, "PG_DATA_DIR", fake_pgdata)
    monkeypatch.setattr(bootstrap_soak, "AIRFLOW_LOGS_DIR", fake_logs)
    monkeypatch.setattr(bootstrap_soak, "SECRET_DIR", fake_secrets)

    build_relative_selftest = fake_mount / f"c1_build_{commit_sha[:12]}" / "self_test"
    compose_calls.clear()
    monkeypatch.setattr(
        bootstrap_soak.sys,
        "argv",
        [
            "bootstrap_soak.py",
            "selftest",
            "--project-id",
            "example-project",
            "--run-token",
            "m5token1",
            "--email",
            "dataforge-m5-airflow-m5token1" + chr(64) + "example-project.iam.gserviceaccount.com",
            "--image",
            image,
            "--head-sha",
            commit_sha,
            "--work-dir",
            str(build_relative_selftest),
            "--compose-file",
            str(compose_file),
            "--override-file",
            str(override_file),
        ],
    )
    assert bootstrap_soak.main() == 0
    assert len(compose_calls) == 5

    # Refuses exact protected directories, subdirectories, '..' traversals, and symlinks.
    forbidden_candidates = [
        fake_mount,
        fake_pgdata,
        fake_pgdata / "nested",
        fake_logs,
        fake_logs / "nested",
        fake_secrets,
        build_relative_selftest / ".." / ".." / "pgdata",
        build_relative_selftest / ".." / "..",
    ]
    symlink_target = tmp_path / "symlink_to_pgdata"
    try:
        symlink_target.symlink_to(fake_pgdata, target_is_directory=True)
        forbidden_candidates.append(symlink_target)
    except (OSError, NotImplementedError):
        pass

    for bad_dir in forbidden_candidates:
        with pytest.raises(bootstrap_soak.SoakBootstrapError):
            bootstrap_soak._validate_selftest_work_dir(bad_dir)
        monkeypatch.setattr(
            bootstrap_soak.sys,
            "argv",
            [
                "bootstrap_soak.py",
                "selftest",
                "--project-id",
                "example-project",
                "--run-token",
                "m5token1",
                "--email",
                "dataforge-m5-airflow-m5token1" + chr(64) + "example-project.iam.gserviceaccount.com",
                "--image",
                image,
                "--head-sha",
                commit_sha,
                "--work-dir",
                str(bad_dir),
                "--compose-file",
                str(compose_file),
                "--override-file",
                str(override_file),
            ],
        )
        assert bootstrap_soak.main() == 1
