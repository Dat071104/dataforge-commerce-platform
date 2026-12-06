#!/usr/bin/env python3
"""Start the M5 soak Airflow + PG16 stack on the attached persistent data disk."""

from __future__ import annotations

import argparse
import base64
import json
import os
import re
import secrets
import shutil
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Mapping
from datetime import date
from pathlib import Path

REGION = "us-central1"
DEFAULT_SOAK_START_DATE = "2026-12-05"
SELFTEST_DIAGNOSTIC_LIMIT = 4096
SELFTEST_ERROR_TAIL_LIMIT = 2560
SELFTEST_PS_TAIL_LIMIT = 512
SELFTEST_LOGS_TAIL_LIMIT = 1024
SELFTEST_ERROR_MAX_LINES = 45
SELFTEST_PS_MAX_LINES = 15
SELFTEST_LOGS_MAX_LINES = 50
METADATA_ROOT = "http://metadata.google.internal/computeMetadata/v1"
COMPOSE_FILE = Path("/opt/dataforge/airflow_vm/m5_soak/compose.soak.yaml")
DATA_MOUNT = Path("/mnt/disks/dataforge-soak-data")
PG_DATA_DIR = DATA_MOUNT / "pgdata"
AIRFLOW_LOGS_DIR = DATA_MOUNT / "airflow_logs"
SECRET_DIR = Path("/run/dataforge-airflow-secrets")

SECRET_FILE_NAMES = {
    "AIRFLOW_FERNET_KEY": "fernet_key",
    "POSTGRES_PASSWORD": "metadata_db_password",
    "AIRFLOW_ADMIN_PASSWORD": "admin_password",
    "SOURCE_DB_PASSWORD": "source_db_password",
}
_TOKEN_RE = re.compile(r"^[a-z0-9]{8}$")
_PROJECT_RE = re.compile(r"^[a-z][a-z0-9-]{4,28}[a-z0-9]$")
_START_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_HEAD_SHA_RE = re.compile(r"^[0-9a-f]{40}$")


class SoakBootstrapError(RuntimeError):
    """Sanitized soak startup failure without secret or token content."""


def secret_ids_for_token(run_token: str) -> dict[str, str]:
    """Return Part X.6 Secret Manager IDs for the given 8-char soak run token."""
    if not _TOKEN_RE.fullmatch(run_token):
        raise SoakBootstrapError("soak run token must be 8 lowercase alphanumeric characters")
    return {
        "AIRFLOW_FERNET_KEY": f"m5-{run_token}-fernet",
        "POSTGRES_PASSWORD": f"m5-{run_token}-metadata-db-password",
        "AIRFLOW_ADMIN_PASSWORD": f"m5-{run_token}-admin-password",
        "SOURCE_DB_PASSWORD": f"m5-{run_token}-source-db-password",
    }


def _request(
    url: str,
    *,
    headers: dict[str, str] | None = None,
    timeout: float = 10,
) -> bytes:
    request = urllib.request.Request(url, headers=headers or {})
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return bytes(response.read())
    except urllib.error.HTTPError as exc:
        raise SoakBootstrapError(f"HTTP request failed with status {exc.code}") from None
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        raise SoakBootstrapError(
            f"request failed ({type(exc).__name__}); response content suppressed"
        ) from None


def _metadata(path: str, *, optional: bool = False) -> str | None:
    url = f"{METADATA_ROOT}/{path.lstrip('/')}"
    try:
        body = _request(url, headers={"Metadata-Flavor": "Google"})
    except SoakBootstrapError as exc:
        if optional and str(exc) == "HTTP request failed with status 404":
            return None
        raise
    return body.decode("utf-8")


def validate_soak_image(image: str, project_id: str, run_token: str) -> None:
    """Require a digest-pinned image inside the isolated M5 Artifact Registry repo."""
    if not _PROJECT_RE.fullmatch(project_id):
        raise SoakBootstrapError("invalid GCP project ID")
    if not _TOKEN_RE.fullmatch(run_token):
        raise SoakBootstrapError("invalid M5 run token")
    expected = (
        rf"^{re.escape(REGION)}-docker\.pkg\.dev/"
        rf"{re.escape(project_id)}/dataforge-m5-{re.escape(run_token)}/"
        r"[a-z0-9-]+@sha256:[0-9a-f]{64}$"
    )
    if not re.fullmatch(expected, image):
        raise SoakBootstrapError(
            "Airflow image must be digest-pinned inside dataforge-m5-<run_token>"
        )


def validate_soak_start_date(value: str) -> str:
    """Require an explicit YYYY-MM-DD start date matching the frozen T0 boundary."""
    cleaned = value.strip()
    if not _START_DATE_RE.fullmatch(cleaned):
        raise SoakBootstrapError("soak start date must match YYYY-MM-DD")
    try:
        date.fromisoformat(cleaned)
    except ValueError:
        raise SoakBootstrapError("soak start date is not a valid calendar date") from None
    return cleaned


def _decode_secret_response(body: bytes, secret_id: str) -> str:
    try:
        payload = json.loads(body)["payload"]["data"]
        value = base64.b64decode(payload, validate=True).decode("utf-8")
    except (KeyError, TypeError, ValueError, UnicodeDecodeError):
        raise SoakBootstrapError(f"invalid Secret Manager payload for {secret_id}") from None
    if not value or any(ord(ch) < 32 for ch in value):
        raise SoakBootstrapError(f"Secret Manager payload for {secret_id} is invalid")
    return value


def _access_token() -> str:
    raw = _request(
        f"{METADATA_ROOT}/instance/service-accounts/default/token",
        headers={"Metadata-Flavor": "Google"},
    )
    try:
        response = json.loads(raw)
        token = response["access_token"]
        if response.get("token_type") != "Bearer" or not isinstance(token, str):
            raise ValueError("invalid token")
    except (KeyError, TypeError, ValueError, json.JSONDecodeError):
        raise SoakBootstrapError("Metadata server returned an invalid access token") from None
    return token


def _secret(token: str, project_id: str, secret_id: str) -> str:
    name = urllib.parse.quote(secret_id, safe="-")
    url = (
        "https://secretmanager.googleapis.com/v1/projects/"
        f"{project_id}/secrets/{name}/versions/latest:access"
    )
    raw = _request(url, headers={"Authorization": f"Bearer {token}"}, timeout=20)
    return _decode_secret_response(raw, secret_id)


def _validate_single_secret(env_name: str, value: str) -> None:
    """Validate one secret value in memory using the exact runtime bootstrap format rules."""
    if env_name == "AIRFLOW_FERNET_KEY":
        try:
            key_bytes = base64.b64decode(
                value,
                altchars=b"-_",
                validate=True,
            )
        except ValueError:
            raise SoakBootstrapError("Airflow Fernet key is not valid URL-safe base64") from None
        if len(key_bytes) != 32:
            raise SoakBootstrapError("Airflow Fernet key must decode to 32 bytes")
        return
    if env_name in ("POSTGRES_PASSWORD", "AIRFLOW_ADMIN_PASSWORD", "SOURCE_DB_PASSWORD"):
        if len(value) < 32 or not re.fullmatch(r"[A-Za-z0-9_-]+", value):
            raise SoakBootstrapError(f"{env_name} must be a strong URL-safe generated value")
        return
    raise SoakBootstrapError(f"Unsupported secret key: {env_name}")


def _validate_secrets(secrets_map: dict[str, str]) -> None:
    if "AIRFLOW_FERNET_KEY" not in secrets_map:
        raise SoakBootstrapError("Airflow Fernet key is not valid URL-safe base64")
    for name in (
        "AIRFLOW_FERNET_KEY",
        "POSTGRES_PASSWORD",
        "AIRFLOW_ADMIN_PASSWORD",
        "SOURCE_DB_PASSWORD",
    ):
        _validate_single_secret(name, secrets_map.get(name, ""))


def _is_mountpoint(mount_table: str, mount_path: str, expected_fs: str | None = None) -> bool:
    for line in mount_table.splitlines():
        fields = line.split()
        if len(fields) >= 3 and fields[1] == mount_path:
            if expected_fs is None or fields[2] == expected_fs:
                return True
    return False


def _verify_filesystems() -> None:
    try:
        mount_table = Path("/proc/mounts").read_text(encoding="utf-8")
    except OSError:
        raise SoakBootstrapError("Cannot read /proc/mounts to verify filesystems") from None
    if not _is_mountpoint(mount_table, "/run", "tmpfs"):
        raise SoakBootstrapError("Refusing to stage secrets outside /run tmpfs")
    if not _is_mountpoint(mount_table, DATA_MOUNT.as_posix()):
        raise SoakBootstrapError(
            f"Persistent data disk is not mounted at {DATA_MOUNT.as_posix()}; refusing boot-disk PG"
        )


def _remove_secret_files(directory: Path | None = None) -> None:
    directory = directory or SECRET_DIR
    if directory.is_symlink():
        raise SoakBootstrapError("Refusing to clean a symlink secret directory")
    if not directory.exists():
        return
    if not directory.is_dir():
        raise SoakBootstrapError("Airflow secret path is not a directory")
    allowed = set(SECRET_FILE_NAMES.values())
    for path in directory.iterdir():
        if path.name not in allowed or path.is_dir():
            raise SoakBootstrapError("Secret directory contains an unexpected entry")
        if not path.is_symlink():
            os.chmod(path, 0o600)
        path.unlink()
    directory.rmdir()


def _write_secret_files(secret_values: dict[str, str], directory: Path | None = None) -> None:
    directory = directory or SECRET_DIR
    _remove_secret_files(directory)
    directory.mkdir(mode=0o700, parents=True, exist_ok=False)
    os.chmod(directory, 0o700)
    for key, filename in SECRET_FILE_NAMES.items():
        path = directory / filename
        flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0)
        try:
            descriptor = os.open(path, flags, 0o440)
            with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
                handle.write(secret_values[key])
                handle.flush()
            os.chmod(path, 0o440)
        except OSError:
            _remove_secret_files(directory)
            raise SoakBootstrapError("Could not stage Secret Manager values in tmpfs") from None


def _compose_environment(
    *,
    project_id: str,
    email: str,
    image: str,
    run_token: str,
    cloud_enabled: str,
    soak_start_date: str = DEFAULT_SOAK_START_DATE,
    r_timestamp: str | None = None,
    live_schedule: str = "disabled",
    head_sha: str = "",
    image_digest: str = "",
    execution_mode: str = "authorized_vm",
    secret_dir: Path | None = None,
    pg_data_dir: Path | None = None,
    airflow_logs_dir: Path | None = None,
) -> dict[str, str]:
    validated_start_date = validate_soak_start_date(soak_start_date)
    if execution_mode not in {"authorized_vm", ""}:
        raise SoakBootstrapError("DATAFORGE_SOAK_EXECUTION_MODE must be authorized_vm or empty for selftest")
    if live_schedule not in {"enabled", "disabled"}:
        raise SoakBootstrapError("DATAFORGE_SOAK_LIVE_SCHEDULE metadata must be enabled or disabled")
    if live_schedule == "enabled" and (cloud_enabled != "true" or execution_mode != "authorized_vm"):
        raise SoakBootstrapError("scheduled live mode requires the weather Cloud Run gate and authorized VM mode")
    env = {
        "AIRFLOW_IMAGE": image,
        "DATAFORGE_GCP_PROJECT_ID": project_id,
        "DATAFORGE_AIRFLOW_SERVICE_ACCOUNT": email,
        "DATAFORGE_SOAK_TOKEN": run_token,
        "DATAFORGE_SOAK_EXECUTION_MODE": execution_mode,
        "DATAFORGE_SOAK_START_DATE": validated_start_date,
        "DATAFORGE_WEATHER_CLOUD_ENABLED": cloud_enabled,
        "DATAFORGE_SOAK_LIVE_SCHEDULE": live_schedule,
        "DATAFORGE_HEAD_SHA": head_sha,
        "DATAFORGE_IMAGE_DIGEST": image_digest,
        "DATAFORGE_SECRET_DIR": (secret_dir or SECRET_DIR).as_posix(),
        "DATAFORGE_PG_DATA_DIR": (pg_data_dir or PG_DATA_DIR).as_posix(),
        "DATAFORGE_AIRFLOW_LOGS_DIR": (airflow_logs_dir or AIRFLOW_LOGS_DIR).as_posix(),
        "DATAFORGE_DBT_PROFILES_DIR": "/opt/dataforge/dbt/dataforge",
        "DBT_DATAFORGE_PROJECT_ID": project_id,
        "DBT_DATAFORGE_LOCATION": "us-central1",
        "PATH": os.environ.get("PATH", "/usr/sbin:/usr/bin:/sbin:/bin"),
        "HOME": os.environ.get("HOME", "/root"),
    }
    if r_timestamp:
        env["DATAFORGE_SOAK_R_TIMESTAMP"] = r_timestamp.strip()
    return env


def _compose_argv(
    args: list[str],
    *,
    compose_file: Path | None = None,
    override_file: Path | None = None,
    project_name: str | None = None,
) -> list[str]:
    base_compose = compose_file or COMPOSE_FILE
    command = ["docker", "compose"]
    if project_name:
        command.extend(["--project-name", project_name])
    command.extend(["--file", str(base_compose)])
    if override_file is not None:
        command.extend(["--file", str(override_file)])
    command.extend(["--project-directory", str(base_compose.parent), *args])
    return command


def _redact_selftest_output(
    text: str,
    *,
    secret_values: Mapping[str, str] | None = None,
    run_token: str = "",
) -> str:
    """Scrub throwaway secrets, run tokens, and credential URLs from selftest diagnostics."""
    cleaned = text
    literals: list[str] = []
    if secret_values:
        for val in secret_values.values():
            if val:
                literals.append(val)
                encoded = urllib.parse.quote(val, safe="")
                if encoded != val:
                    literals.append(encoded)
    for literal in sorted(set(literals), key=len, reverse=True):
        cleaned = cleaned.replace(literal, "[REDACTED_SECRET]")
    if run_token:
        cleaned = cleaned.replace(run_token, "[REDACTED_TOKEN]")
    for pattern, repl in (
        (re.compile(r"(?i)(://[^:/@\s]+:)([^@\s]+)(@)"), r"\1[REDACTED]\3"),
        (re.compile(r"(?i)(Authorization\s*:\s*Bearer)\s+\S+"), r"\1 [REDACTED]"),
        (re.compile(r"(?i)\bBearer\s+[A-Za-z0-9._~+/=-]{6,}"), "Bearer [REDACTED]"),
        (re.compile(r"\bya29\.[A-Za-z0-9._-]+"), "[REDACTED_GCP_TOKEN]"),
        (
            re.compile(
                r"(?i)\b(access_token|token|password|secret|fernet(?:_key)?)\b(\s*[=:]\s*)(\S+)"
            ),
            r"\1\2[REDACTED]",
        ),
    ):
        cleaned = pattern.sub(repl, cleaned)
    return cleaned


def _decode_process_output(raw: str | bytes | bytearray | None) -> str:
    if raw is None:
        return ""
    if isinstance(raw, (bytes, bytearray)):
        return bytes(raw).decode("utf-8", errors="replace")
    return raw


def _bound_diagnostic_section(text: str, *, max_chars: int, max_lines: int) -> str:
    if not text:
        return ""
    lines = text.splitlines()[-max_lines:]
    return "\n".join(lines)[-max_chars:]


def _capture_compose_output(
    args: list[str],
    env: dict[str, str],
    *,
    compose_file: Path | None = None,
    override_file: Path | None = None,
    project_name: str | None = None,
) -> str:
    command = _compose_argv(
        args,
        compose_file=compose_file,
        override_file=override_file,
        project_name=project_name,
    )
    try:
        result = subprocess.run(command, check=False, env=env, capture_output=True)
    except OSError as exc:
        return f"<compose diagnostic error: {type(exc).__name__}>"
    chunks = [
        part
        for part in (
            _decode_process_output(result.stdout),
            _decode_process_output(result.stderr),
        )
        if part
    ]
    combined = "\n".join(chunks).strip()
    if result.returncode:
        prefix = f"(rc={result.returncode})"
        return f"{prefix}\n{combined}".strip() if combined else prefix
    return combined


def _emit_selftest_diagnostics(
    *,
    failure_detail: str,
    env: dict[str, str],
    compose_file: Path,
    override_file: Path | None,
    project_name: str | None,
    secret_values: Mapping[str, str],
    run_token: str,
) -> None:
    sections: list[str] = []
    if failure_detail:
        redacted_err = _redact_selftest_output(
            failure_detail,
            secret_values=secret_values,
            run_token=run_token,
        )
        bounded_err = _bound_diagnostic_section(
            redacted_err,
            max_chars=SELFTEST_ERROR_TAIL_LIMIT,
            max_lines=SELFTEST_ERROR_MAX_LINES,
        )
        if bounded_err:
            sections.append(bounded_err)

    for label, sub_args, max_chars, max_lines in (
        ("compose ps -a", ["ps", "-a"], SELFTEST_PS_TAIL_LIMIT, SELFTEST_PS_MAX_LINES),
        (
            "compose logs --no-color --tail 80",
            ["logs", "--no-color", "--tail", "80"],
            SELFTEST_LOGS_TAIL_LIMIT,
            SELFTEST_LOGS_MAX_LINES,
        ),
    ):
        output = _capture_compose_output(
            sub_args,
            env,
            compose_file=compose_file,
            override_file=override_file,
            project_name=project_name,
        )
        if output:
            redacted_out = _redact_selftest_output(
                output,
                secret_values=secret_values,
                run_token=run_token,
            )
            bounded_out = _bound_diagnostic_section(
                redacted_out,
                max_chars=max_chars,
                max_lines=max_lines,
            )
            if bounded_out:
                sections.append(f"=== {label} ===\n{bounded_out}")

    report = "\n".join(sections).strip()
    if not report:
        return
    print(f"--- SELFTEST DIAGNOSTICS (REDACTED) ---\n{report}", file=sys.stderr, flush=True)


def _run_compose(
    args: list[str],
    env: dict[str, str],
    *,
    persistent: bool = False,
    compose_file: Path | None = None,
    override_file: Path | None = None,
    project_name: str | None = None,
    capture_failure_output: bool = False,
) -> str:
    command = _compose_argv(
        args,
        compose_file=compose_file,
        override_file=override_file,
        project_name=project_name,
    )
    if persistent:
        returncode = subprocess.run(command, check=False, env=env).returncode
        stdout = ""
        stderr = ""
    elif capture_failure_output:
        raw_result = subprocess.run(command, check=False, env=env, capture_output=True)
        returncode = raw_result.returncode
        stdout = _decode_process_output(raw_result.stdout)
        stderr = _decode_process_output(raw_result.stderr)
    else:
        text_result = subprocess.run(command, check=False, env=env, capture_output=True, text=True)
        returncode = text_result.returncode
        stdout = _decode_process_output(text_result.stdout)
        stderr = _decode_process_output(text_result.stderr)
    if returncode:
        if capture_failure_output:
            subcommand = args[0] if args else "compose"
            detail = "\n".join(part for part in (stdout, stderr) if part).strip()
            msg = f"Soak Compose {subcommand} failed (exit {returncode})"
            if detail:
                raise SoakBootstrapError(f"{msg}\n{detail[-SELFTEST_ERROR_TAIL_LIMIT:]}")
            raise SoakBootstrapError(msg)
        raise SoakBootstrapError(
            f"Soak Compose command failed (exit {returncode}); output suppressed"
        )
    if persistent:
        raise SoakBootstrapError("Soak Compose runtime exited unexpectedly")
    return stdout


def _wait_for_postgres(
    env: dict[str, str],
    *,
    compose_file: Path | None = None,
    override_file: Path | None = None,
    project_name: str | None = None,
) -> None:
    command = _compose_argv(
        [
            "exec",
            "-T",
            "postgres",
            "pg_isready",
            "-h",
            "127.0.0.1",
            "-p",
            "5432",
            "-U",
            "airflow",
            "-d",
            "airflow",
        ],
        compose_file=compose_file,
        override_file=override_file,
        project_name=project_name,
    )
    for _ in range(60):
        if subprocess.run(command, check=False, env=env, capture_output=True, text=True).returncode == 0:
            return
        time.sleep(3)
    raise SoakBootstrapError("PostgreSQL did not become ready within startup bound")


def _validate_identity_coordinates(
    *,
    project_id: str | None,
    email: str | None,
    run_token: str | None,
) -> tuple[str, str, str]:
    if os.environ.get("GOOGLE_APPLICATION_CREDENTIALS"):
        raise SoakBootstrapError("attached identity mode forbids GOOGLE_APPLICATION_CREDENTIALS")
    if not project_id or not _PROJECT_RE.fullmatch(project_id):
        raise SoakBootstrapError("invalid VM project metadata")
    if not run_token or not _TOKEN_RE.fullmatch(run_token):
        raise SoakBootstrapError("invalid VM soak token metadata")
    expected_sa = f"dataforge-m5-airflow-{run_token}@{project_id}.iam.gserviceaccount.com"
    if email != expected_sa:
        raise SoakBootstrapError("VM attached service account is outside M5 soak scope")
    return project_id, email, run_token


def _validate_runtime_coordinates(
    *,
    project_id: str | None,
    email: str | None,
    run_token: str | None,
    image: str | None,
    head_sha: str,
    cloud_enabled: str | None,
    raw_start_date: str | None,
) -> tuple[str, str, str, str, str, str, str]:
    validated_project, validated_email, validated_token = _validate_identity_coordinates(
        project_id=project_id,
        email=email,
        run_token=run_token,
    )
    if image is None:
        raise SoakBootstrapError("VM metadata missing dataforge-airflow-image")
    validate_soak_image(image, validated_project, validated_token)
    if cloud_enabled not in (None, "false", "true"):
        raise SoakBootstrapError("VM weather-cloud gate metadata must be true or false")
    soak_start_date = validate_soak_start_date(raw_start_date or DEFAULT_SOAK_START_DATE)
    if not _HEAD_SHA_RE.fullmatch(head_sha):
        raise SoakBootstrapError("VM metadata missing a valid dataforge-head-sha")
    image_digest = "sha256:" + image.rsplit("@", 1)[-1].removeprefix("sha256:")
    if not re.fullmatch(r"sha256:[0-9a-f]{64}", image_digest):
        raise SoakBootstrapError("Airflow image metadata does not contain a valid sha256 digest")
    return (
        validated_project,
        validated_email,
        validated_token,
        image,
        cloud_enabled or "false",
        soak_start_date,
        image_digest,
    )


def _validate_soak_vm_identity() -> tuple[str, str, str, str, str, str]:
    project_id, email, run_token = _validate_identity_coordinates(
        project_id=_metadata("project/project-id"),
        email=_metadata("instance/service-accounts/default/email"),
        run_token=_metadata("instance/attributes/dataforge-soak-token"),
    )
    image = _metadata("instance/attributes/dataforge-airflow-image")
    cloud_enabled = _metadata("instance/attributes/dataforge-weather-cloud-enabled", optional=True)
    raw_start_date = _metadata("instance/attributes/dataforge-soak-start-date", optional=True)
    if image is None:
        raise SoakBootstrapError("VM metadata missing dataforge-airflow-image")
    validate_soak_image(image, project_id, run_token)
    if cloud_enabled not in (None, "false", "true"):
        raise SoakBootstrapError("VM weather-cloud gate metadata must be true or false")
    soak_start_date = validate_soak_start_date(raw_start_date or DEFAULT_SOAK_START_DATE)
    return project_id, email, run_token, image, cloud_enabled or "false", soak_start_date


def _execute_bootstrap_stack(
    *,
    runtime_env: dict[str, str],
    secret_values: dict[str, str],
    secret_dir: Path,
    compose_file: Path = COMPOSE_FILE,
    override_file: Path | None = None,
    project_name: str | None = None,
    post_init_command: list[str] | None = None,
    cleanup_on_success: bool = False,
    selftest_diagnostics: bool = False,
    run_token: str = "",
) -> None:
    """Write validated secrets and run the ordered PG16 + Airflow Compose sequence."""
    _validate_secrets(secret_values)
    _write_secret_files(secret_values, secret_dir)
    down_args = ["down", "--remove-orphans", "--volumes"] if cleanup_on_success else ["down", "--remove-orphans"]
    try:
        _run_compose(
            ["up", "--detach", "--remove-orphans", "--no-build", "postgres"],
            runtime_env,
            compose_file=compose_file,
            override_file=override_file,
            project_name=project_name,
            capture_failure_output=selftest_diagnostics,
        )
        _wait_for_postgres(
            runtime_env,
            compose_file=compose_file,
            override_file=override_file,
            project_name=project_name,
        )
        _run_compose(
            ["run", "--rm", "--no-deps", "airflow-init"],
            runtime_env,
            compose_file=compose_file,
            override_file=override_file,
            project_name=project_name,
            capture_failure_output=selftest_diagnostics,
        )
        if post_init_command is not None:
            _run_compose(
                post_init_command,
                runtime_env,
                compose_file=compose_file,
                override_file=override_file,
                project_name=project_name,
                capture_failure_output=selftest_diagnostics,
            )
        else:
            _run_compose(
                [
                    "up",
                    "--no-deps",
                    "--abort-on-container-exit",
                    "--no-build",
                    "airflow-api-server",
                    "airflow-scheduler",
                    "airflow-dag-processor",
                    "airflow-triggerer",
                ],
                runtime_env,
                persistent=True,
                compose_file=compose_file,
                override_file=override_file,
                project_name=project_name,
            )
    except SoakBootstrapError as exc:
        if selftest_diagnostics:
            try:
                _emit_selftest_diagnostics(
                    failure_detail=str(exc),
                    env=runtime_env,
                    compose_file=compose_file,
                    override_file=override_file,
                    project_name=project_name,
                    secret_values=secret_values,
                    run_token=run_token,
                )
            except Exception as diag_exc:
                print(
                    f"Selftest diagnostics capture failed ({type(diag_exc).__name__})",
                    file=sys.stderr,
                    flush=True,
                )
        try:
            _run_compose(
                down_args,
                runtime_env,
                compose_file=compose_file,
                override_file=override_file,
                project_name=project_name,
            )
        finally:
            _remove_secret_files(secret_dir)
        if selftest_diagnostics:
            summary_line = str(exc).splitlines()[0]
            raise SoakBootstrapError(summary_line) from None
        raise
    if cleanup_on_success:
        try:
            _run_compose(
                down_args,
                runtime_env,
                compose_file=compose_file,
                override_file=override_file,
                project_name=project_name,
            )
        finally:
            _remove_secret_files(secret_dir)


def _start() -> None:
    project_id, email, run_token, image, cloud_enabled, soak_start_date = _validate_soak_vm_identity()
    r_timestamp = _metadata("instance/attributes/soak-r-timestamp", optional=True)
    live_schedule = _metadata("instance/attributes/dataforge-soak-live-schedule", optional=True) or "disabled"
    head_sha = _metadata("instance/attributes/dataforge-head-sha", optional=True) or ""
    _, _, _, _, _, _, image_digest = _validate_runtime_coordinates(
        project_id=project_id,
        email=email,
        run_token=run_token,
        image=image,
        head_sha=head_sha,
        cloud_enabled=cloud_enabled,
        raw_start_date=soak_start_date,
    )
    runtime_env = _compose_environment(
        project_id=project_id,
        email=email,
        image=image,
        run_token=run_token,
        cloud_enabled=cloud_enabled,
        soak_start_date=soak_start_date,
        r_timestamp=r_timestamp,
        live_schedule=live_schedule,
        head_sha=head_sha,
        image_digest=image_digest,
    )
    secret_ids = secret_ids_for_token(run_token)
    token = _access_token()
    secret_values = {
        env_name: _secret(token, project_id, secret_id)
        for env_name, secret_id in secret_ids.items()
    }
    del token
    _validate_secrets(secret_values)
    _verify_filesystems()
    _execute_bootstrap_stack(
        runtime_env=runtime_env,
        secret_values=secret_values,
        secret_dir=SECRET_DIR,
        cleanup_on_success=False,
    )


def _validate_runtime_secrets() -> dict[str, str]:
    """Read and validate all 4 M5 runtime secrets in memory, reporting only OK/FAIL per ID."""
    project_id, _, run_token = _validate_identity_coordinates(
        project_id=_metadata("project/project-id"),
        email=_metadata("instance/service-accounts/default/email"),
        run_token=_metadata("instance/attributes/dataforge-soak-token"),
    )
    secret_ids = secret_ids_for_token(run_token)
    token = _access_token()
    results: dict[str, str] = {}
    failed_ids: list[str] = []
    try:
        for env_name, secret_id in secret_ids.items():
            raw_value: str | None = None
            status = "FAIL"
            try:
                raw_value = _secret(token, project_id, secret_id)
                _validate_single_secret(env_name, raw_value)
                status = "OK"
            except Exception:
                failed_ids.append(secret_id)
            finally:
                raw_value = None
                del raw_value
            results[secret_id] = status
            print(f"SECRET_VALIDATION secret_id={secret_id} status={status}", flush=True)
    finally:
        token = ""
        del token
    if failed_ids:
        raise SoakBootstrapError(
            f"Secret Manager format validation failed for {', '.join(failed_ids)}"
        )
    return results


def _generate_throwaway_secrets() -> dict[str, str]:
    return {
        "AIRFLOW_FERNET_KEY": base64.urlsafe_b64encode(secrets.token_bytes(32)).decode("ascii"),
        "POSTGRES_PASSWORD": secrets.token_urlsafe(30),
        "AIRFLOW_ADMIN_PASSWORD": secrets.token_urlsafe(30),
        "SOURCE_DB_PASSWORD": secrets.token_urlsafe(30),
    }


def _build_dry_run_dag_test_command(logical_date_iso: str) -> list[str]:
    dag_cmd = (
        f'airflow db migrate && airflow dags test dataforge_daily_platform "{logical_date_iso}" '
        '\'--conf\' \'{"dry_run": true, "dq_mode": "warn", "allow_off_slo_diagnostic": true}\''
    )
    return [
        "run",
        "--rm",
        "--no-deps",
        "--entrypoint",
        "bash",
        "airflow-scheduler",
        "-ec",
        dag_cmd,
    ]


def _validate_selftest_work_dir(work_dir: Path) -> Path:
    """Refuse the real data-mount root or real PG, logs, or secret directories."""
    resolved_work = work_dir.resolve()
    mount_root = DATA_MOUNT.resolve()
    protected_subtrees = (
        SECRET_DIR.resolve(),
        PG_DATA_DIR.resolve(),
        AIRFLOW_LOGS_DIR.resolve(),
    )
    if resolved_work == mount_root or resolved_work in protected_subtrees:
        raise SoakBootstrapError("selftest --work-dir must use an isolated throwaway directory")
    if any(root in resolved_work.parents for root in protected_subtrees):
        raise SoakBootstrapError("selftest --work-dir must not live inside PG, logs, or secret directories")
    for sub_name in ("secrets", "pgdata", "airflow_logs"):
        resolved_sub = (resolved_work / sub_name).resolve()
        if (
            resolved_sub == mount_root
            or resolved_sub in protected_subtrees
            or any(root in resolved_sub.parents for root in protected_subtrees)
        ):
            raise SoakBootstrapError(
                "selftest --work-dir subdirectories must not target protected runtime directories"
            )
    return resolved_work


def _selftest(argv: list[str] | None = None) -> None:
    """Exercise the real bootstrap Compose setup with throwaway secrets and fake metadata."""
    parser = argparse.ArgumentParser(prog="bootstrap_soak.py selftest")
    parser.add_argument("--project-id", required=True)
    parser.add_argument("--run-token", required=True)
    parser.add_argument("--email", required=True)
    parser.add_argument("--image", required=True)
    parser.add_argument("--head-sha", required=True)
    parser.add_argument("--work-dir", required=True, type=Path)
    parser.add_argument("--compose-file", type=Path, default=Path(__file__).resolve().with_name("compose.soak.yaml"))
    parser.add_argument("--override-file", required=True, type=Path)
    parser.add_argument("--soak-start-date", default=DEFAULT_SOAK_START_DATE)
    parser.add_argument("--project-name", default="dataforge-m5-selftest")
    parser.add_argument("--dag-logical-date", default="2026-12-05T02:00:00+00:00")
    args = parser.parse_args(argv)

    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\+00:00|Z)", args.dag_logical_date):
        raise SoakBootstrapError("selftest --dag-logical-date must use canonical UTC ISO format")

    resolved_work = _validate_selftest_work_dir(args.work_dir)

    project_id, email, run_token, image, cloud_enabled, soak_start_date, image_digest = (
        _validate_runtime_coordinates(
            project_id=args.project_id,
            email=args.email,
            run_token=args.run_token,
            image=args.image,
            head_sha=args.head_sha,
            cloud_enabled="false",
            raw_start_date=args.soak_start_date,
        )
    )

    secrets_dir = resolved_work / "secrets"
    pgdata_dir = resolved_work / "pgdata"
    logs_dir = resolved_work / "airflow_logs"
    pgdata_dir.mkdir(parents=True, exist_ok=True)
    logs_dir.mkdir(parents=True, exist_ok=True)
    if os.geteuid() == 0 if hasattr(os, "geteuid") else False:
        os.chmod(pgdata_dir, 0o700)
        shutil.chown(pgdata_dir, user=70, group=70)
        os.chmod(logs_dir, 0o775)
        shutil.chown(logs_dir, user=50000, group=0)

    runtime_env = _compose_environment(
        project_id=project_id,
        email=email,
        image=image,
        run_token=run_token,
        cloud_enabled=cloud_enabled,
        soak_start_date=soak_start_date,
        r_timestamp="",
        live_schedule="disabled",
        head_sha=args.head_sha,
        image_digest=image_digest,
        execution_mode="",
        secret_dir=secrets_dir,
        pg_data_dir=pgdata_dir,
        airflow_logs_dir=logs_dir,
    )
    secret_values = _generate_throwaway_secrets()
    try:
        _execute_bootstrap_stack(
            runtime_env=runtime_env,
            secret_values=secret_values,
            secret_dir=secrets_dir,
            compose_file=args.compose_file,
            override_file=args.override_file,
            project_name=args.project_name,
            post_init_command=_build_dry_run_dag_test_command(args.dag_logical_date),
            cleanup_on_success=True,
            selftest_diagnostics=True,
            run_token=run_token,
        )
    finally:
        secret_values.clear()


def _stop() -> None:
    project_id = _metadata("project/project-id", optional=True) or "unset-project"
    email = _metadata("instance/service-accounts/default/email", optional=True) or "unset-sa"
    run_token = _metadata("instance/attributes/dataforge-soak-token", optional=True) or "00000000"
    _run_compose(
        ["down", "--remove-orphans"],
        _compose_environment(
            project_id=project_id,
            email=email,
            image="dataforge-m5-runtime:unset",
            run_token=run_token,
            cloud_enabled="false",
        ),
    )
    _remove_secret_files()
    print("M5 soak Compose services stopped; persistent disk data preserved.")


def main() -> int:
    action = sys.argv[1] if len(sys.argv) > 1 else "up"
    if action not in ("up", "down", "validate-secrets", "selftest"):
        print("Usage: bootstrap_soak.py [up|down|validate-secrets|selftest]", file=sys.stderr)
        return 2
    try:
        if action == "up":
            _start()
        elif action == "down":
            _stop()
        elif action == "validate-secrets":
            _validate_runtime_secrets()
        else:
            _selftest(sys.argv[2:])
    except SoakBootstrapError as exc:
        print(f"M5 soak bootstrap failed: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
