#!/usr/bin/env python3
"""Start the M5 soak Airflow + PG16 stack on the attached persistent data disk."""

from __future__ import annotations

import base64
import json
import os
import re
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import date
from pathlib import Path

REGION = "us-central1"
DEFAULT_SOAK_START_DATE = "2026-12-05"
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
            return response.read()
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


def _validate_secrets(secrets: dict[str, str]) -> None:
    try:
        key_bytes = base64.b64decode(
            secrets["AIRFLOW_FERNET_KEY"],
            altchars=b"-_",
            validate=True,
        )
    except (KeyError, ValueError):
        raise SoakBootstrapError("Airflow Fernet key is not valid URL-safe base64") from None
    if len(key_bytes) != 32:
        raise SoakBootstrapError("Airflow Fernet key must decode to 32 bytes")
    for name in ("POSTGRES_PASSWORD", "AIRFLOW_ADMIN_PASSWORD", "SOURCE_DB_PASSWORD"):
        value = secrets.get(name, "")
        if len(value) < 32 or not re.fullmatch(r"[A-Za-z0-9_-]+", value):
            raise SoakBootstrapError(f"{name} must be a strong URL-safe generated value")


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
) -> dict[str, str]:
    validated_start_date = validate_soak_start_date(soak_start_date)
    if live_schedule not in {"enabled", "disabled"}:
        raise SoakBootstrapError("DATAFORGE_SOAK_LIVE_SCHEDULE metadata must be enabled or disabled")
    if live_schedule == "enabled" and cloud_enabled != "true":
        raise SoakBootstrapError("scheduled live mode requires the weather Cloud Run gate to be enabled")
    env = {
        "AIRFLOW_IMAGE": image,
        "DATAFORGE_GCP_PROJECT_ID": project_id,
        "DATAFORGE_AIRFLOW_SERVICE_ACCOUNT": email,
        "DATAFORGE_SOAK_TOKEN": run_token,
        "DATAFORGE_SOAK_EXECUTION_MODE": "authorized_vm",
        "DATAFORGE_SOAK_START_DATE": validated_start_date,
        "DATAFORGE_WEATHER_CLOUD_ENABLED": cloud_enabled,
        "DATAFORGE_SOAK_LIVE_SCHEDULE": live_schedule,
        "DATAFORGE_HEAD_SHA": head_sha,
        "DATAFORGE_IMAGE_DIGEST": image_digest,
        "DATAFORGE_SECRET_DIR": SECRET_DIR.as_posix(),
        "DATAFORGE_PG_DATA_DIR": PG_DATA_DIR.as_posix(),
        "DATAFORGE_AIRFLOW_LOGS_DIR": AIRFLOW_LOGS_DIR.as_posix(),
        "DATAFORGE_DBT_PROFILES_DIR": "/opt/dataforge/dbt/dataforge",
        "DBT_DATAFORGE_PROJECT_ID": project_id,
        "DBT_DATAFORGE_LOCATION": "us-central1",
        "PATH": os.environ.get("PATH", "/usr/sbin:/usr/bin:/sbin:/bin"),
        "HOME": os.environ.get("HOME", "/root"),
    }
    if r_timestamp:
        env["DATAFORGE_SOAK_R_TIMESTAMP"] = r_timestamp.strip()
    return env


def _compose_argv(args: list[str]) -> list[str]:
    return [
        "docker",
        "compose",
        "--file",
        str(COMPOSE_FILE),
        "--project-directory",
        str(COMPOSE_FILE.parent),
        *args,
    ]


def _run_compose(args: list[str], env: dict[str, str], *, persistent: bool = False) -> None:
    command = _compose_argv(args)
    if persistent:
        result = subprocess.run(command, check=False, env=env)
    else:
        result = subprocess.run(command, check=False, env=env, capture_output=True, text=True)
    if result.returncode:
        raise SoakBootstrapError(
            f"Soak Compose command failed (exit {result.returncode}); output suppressed"
        )
    if persistent:
        raise SoakBootstrapError("Soak Compose runtime exited unexpectedly")


def _wait_for_postgres(env: dict[str, str]) -> None:
    command = _compose_argv(
        ["exec", "--no-TTY", "postgres", "pg_isready", "-U", "airflow", "-d", "airflow"]
    )
    for _ in range(60):
        if subprocess.run(command, check=False, env=env, capture_output=True, text=True).returncode == 0:
            return
        time.sleep(3)
    raise SoakBootstrapError("PostgreSQL did not become ready within startup bound")


def _validate_soak_vm_identity() -> tuple[str, str, str, str, str, str]:
    if os.environ.get("GOOGLE_APPLICATION_CREDENTIALS"):
        raise SoakBootstrapError("attached identity mode forbids GOOGLE_APPLICATION_CREDENTIALS")
    project_id = _metadata("project/project-id")
    email = _metadata("instance/service-accounts/default/email")
    run_token = _metadata("instance/attributes/dataforge-soak-token")
    image = _metadata("instance/attributes/dataforge-airflow-image")
    cloud_enabled = _metadata("instance/attributes/dataforge-weather-cloud-enabled", optional=True)
    raw_start_date = _metadata("instance/attributes/dataforge-soak-start-date", optional=True)
    if not project_id or not _PROJECT_RE.fullmatch(project_id):
        raise SoakBootstrapError("invalid VM project metadata")
    if not run_token or not _TOKEN_RE.fullmatch(run_token):
        raise SoakBootstrapError("invalid VM soak token metadata")
    expected_sa = f"dataforge-m5-airflow-{run_token}@{project_id}.iam.gserviceaccount.com"
    if email != expected_sa:
        raise SoakBootstrapError("VM attached service account is outside M5 soak scope")
    if image is None:
        raise SoakBootstrapError("VM metadata missing dataforge-airflow-image")
    validate_soak_image(image, project_id, run_token)
    if cloud_enabled not in (None, "false", "true"):
        raise SoakBootstrapError("VM weather-cloud gate metadata must be true or false")
    soak_start_date = validate_soak_start_date(raw_start_date or DEFAULT_SOAK_START_DATE)
    return project_id, email, run_token, image, cloud_enabled or "false", soak_start_date


def _start() -> None:
    project_id, email, run_token, image, cloud_enabled, soak_start_date = _validate_soak_vm_identity()
    r_timestamp = _metadata("instance/attributes/soak-r-timestamp", optional=True)
    live_schedule = _metadata("instance/attributes/dataforge-soak-live-schedule", optional=True) or "disabled"
    head_sha = _metadata("instance/attributes/dataforge-head-sha", optional=True) or ""
    if not _HEAD_SHA_RE.fullmatch(head_sha):
        raise SoakBootstrapError("VM metadata missing a valid dataforge-head-sha")
    image_digest = "sha256:" + image.rsplit("@", 1)[-1].removeprefix("sha256:")
    if not re.fullmatch(r"sha256:[0-9a-f]{64}", image_digest):
        raise SoakBootstrapError("Airflow image metadata does not contain a valid sha256 digest")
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
    _write_secret_files(secret_values)
    try:
        _run_compose(["up", "--detach", "--remove-orphans", "--no-build", "postgres"], runtime_env)
        _wait_for_postgres(runtime_env)
        _run_compose(["run", "--rm", "--no-deps", "airflow-init"], runtime_env)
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
        )
    except SoakBootstrapError:
        try:
            _run_compose(["down", "--remove-orphans"], runtime_env)
        finally:
            _remove_secret_files()
        raise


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
    if action not in ("up", "down"):
        print("Usage: bootstrap_soak.py [up|down]", file=sys.stderr)
        return 2
    try:
        if action == "up":
            _start()
        else:
            _stop()
    except SoakBootstrapError as exc:
        print(f"M5 soak bootstrap failed: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
