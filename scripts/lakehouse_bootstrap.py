#!/usr/bin/env python3
"""Bootstrap Kafka topics, Schema Registry policy, and Debezium connector for the lakehouse."""

from __future__ import annotations

import argparse
import json
import os
import re
import secrets
import subprocess
import sys
import time
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import requests

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT / "src") not in sys.path:
    sys.path.insert(0, str(REPO_ROOT / "src"))

from dataforge.lakehouse.dlq import CUSTOMERS_DLQ_TOPIC, CUSTOMERS_TOPIC  # noqa: E402
from dataforge.lakehouse.registry import set_global_compatibility  # noqa: E402

DEFAULT_COMPOSE_FILE = REPO_ROOT / "deploy" / "lakehouse" / "compose.cloud.yaml"
DEFAULT_ENV_FILE = REPO_ROOT / "deploy" / "lakehouse" / ".env"
DEFAULT_CONNECTOR_CONFIG = (
    REPO_ROOT / "deploy" / "lakehouse" / "config" / "postgres_connector.json"
)
DEFAULT_PROJECT_NAME = "dataforge-lakehouse"
DEFAULT_REGISTRY_URL = "http://127.0.0.1:18081"
DEFAULT_CONNECT_URL = "http://127.0.0.1:18083"

ORDERS_TOPIC = "dataforge.dataforge_operational.orders"
PAYMENT_EVENTS_TOPIC = "dataforge.dataforge_operational.payment_events"
CHANGE_JOURNAL_TOPIC = "dataforge.dataforge_operational.change_journal"
CAPTURED_TOPICS = (
    ORDERS_TOPIC,
    CUSTOMERS_TOPIC,
    PAYMENT_EVENTS_TOPIC,
    CHANGE_JOURNAL_TOPIC,
)
CDC_TOPICS = CAPTURED_TOPICS + (CUSTOMERS_DLQ_TOPIC,)
TRANSACTION_TOPIC = "dataforge.transaction"
HEARTBEAT_TOPIC = "__debezium-heartbeat.dataforge"
PUBLICATION_NAME = "dataforge_lakehouse_publication"
SLOT_NAME = "dataforge_lakehouse_slot"
CONNECT_STORAGE_TOPICS = (
    ("dataforge-lakehouse-connect-configs", 1, True),
    ("dataforge-lakehouse-connect-offsets", 25, True),
    ("dataforge-lakehouse-connect-status", 5, True),
)


def _compose_command(compose_file: Path, project_name: str, *args: str) -> list[str]:
    return [
        "docker",
        "compose",
        "--project-name",
        project_name,
        "--file",
        str(compose_file),
        *args,
    ]


def _read_env_file(env_file: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    if not env_file.exists():
        return values
    for line in env_file.read_text(encoding="utf-8").splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#") or "=" not in stripped:
            continue
        key, value = stripped.split("=", 1)
        values[key.strip()] = value.strip().strip('"').strip("'")
    return values


def ensure_local_env(env_file: Path = DEFAULT_ENV_FILE) -> dict[str, str]:
    """Ensure the VM-local Postgres credentials exist in the Compose env file (mode 0600)."""
    if env_file.is_symlink():
        raise RuntimeError(f"Refusing symlinked lakehouse environment file: {env_file}")

    existing = _read_env_file(env_file)
    password = (
        existing.get("DATAFORGE_LAKEHOUSE_DB_PASSWORD")
        or existing.get("POSTGRES_PASSWORD")
        or os.environ.get("DATAFORGE_LAKEHOUSE_DB_PASSWORD")
        or os.environ.get("POSTGRES_PASSWORD")
        or secrets.token_urlsafe(32)
    )
    updated = dict(existing)
    updated.setdefault("POSTGRES_USER", "dataforge_lakehouse")
    updated.setdefault("POSTGRES_DB", "dataforge_operational")
    updated["POSTGRES_PASSWORD"] = password
    updated["DATAFORGE_LAKEHOUSE_DB_PASSWORD"] = password

    for env_key in (
        "DATAFORGE_LAKEHOUSE_PROJECT_ID",
        "DATAFORGE_LAKEHOUSE_BUCKET",
        "DATAFORGE_LAKEHOUSE_REGION",
    ):
        env_val = os.environ.get(env_key, "").strip()
        if env_val and not updated.get(env_key):
            updated[env_key] = env_val

    if updated != existing or not env_file.exists():
        env_file.parent.mkdir(parents=True, exist_ok=True)
        env_file.write_text(
            "".join(f"{key}={value}\n" for key, value in updated.items()),
            encoding="utf-8",
        )
        if os.name != "nt":
            os.chmod(env_file, 0o600)

    os.environ.update(updated)
    return updated


def configured_order_topic_partitions(environ: Mapping[str, str] | None = None) -> int:
    """Resolve the orders topic partition count from environment configuration."""
    settings = os.environ if environ is None else environ
    raw = settings.get("DATAFORGE_LAKEHOUSE_ORDER_TOPIC_PARTITIONS", "3")
    try:
        partitions = int(raw)
    except ValueError as exc:
        raise ValueError("DATAFORGE_LAKEHOUSE_ORDER_TOPIC_PARTITIONS must be an integer") from exc
    if partitions < 1:
        raise ValueError("DATAFORGE_LAKEHOUSE_ORDER_TOPIC_PARTITIONS must be positive")
    return partitions


def partition_count_from_description(description: str) -> int:
    """Extract Kafka PartitionCount from kafka-topics --describe output."""
    match = re.search(r"\bPartitionCount:\s*(\d+)\b", description)
    if match is None:
        raise ValueError("Kafka topic description did not contain a partition count")
    return int(match.group(1))


def create_topics(
    *,
    compose_file: Path = DEFAULT_COMPOSE_FILE,
    project_name: str = DEFAULT_PROJECT_NAME,
    timeout_seconds: int = 30,
) -> dict[str, int]:
    """Create all CDC, DLQ, transaction, heartbeat, schema, and Connect topics idempotently."""
    order_partitions = configured_order_topic_partitions()
    topics: list[tuple[str, int, bool]] = [
        (topic, order_partitions if topic == ORDERS_TOPIC else 3, False) for topic in CDC_TOPICS
    ] + [
        (TRANSACTION_TOPIC, 1, False),
        (HEARTBEAT_TOPIC, 1, True),
        ("_schemas", 1, True),
        *CONNECT_STORAGE_TOPICS,
    ]

    for topic, partitions, compact in topics:
        arguments = [
            "exec",
            "--no-TTY",
            "kafka",
            "kafka-topics",
            "--bootstrap-server",
            "kafka:9092",
            "--create",
            "--if-not-exists",
            "--topic",
            topic,
            "--partitions",
            str(partitions),
            "--replication-factor",
            "1",
        ]
        if compact:
            arguments.extend(["--config", "cleanup.policy=compact"])
        subprocess.run(
            _compose_command(compose_file, project_name, *arguments),
            cwd=REPO_ROOT,
            check=True,
            timeout=timeout_seconds,
        )

    observed: dict[str, int] = {}
    for topic in CDC_TOPICS:
        described = subprocess.run(
            _compose_command(
                compose_file,
                project_name,
                "exec",
                "--no-TTY",
                "kafka",
                "kafka-topics",
                "--bootstrap-server",
                "kafka:9092",
                "--describe",
                "--topic",
                topic,
            ),
            cwd=REPO_ROOT,
            check=True,
            capture_output=True,
            text=True,
            timeout=timeout_seconds,
        )
        actual = partition_count_from_description(described.stdout)
        desired = order_partitions if topic == ORDERS_TOPIC else 3
        if topic == ORDERS_TOPIC and actual < desired:
            subprocess.run(
                _compose_command(
                    compose_file,
                    project_name,
                    "exec",
                    "--no-TTY",
                    "kafka",
                    "kafka-topics",
                    "--bootstrap-server",
                    "kafka:9092",
                    "--alter",
                    "--topic",
                    topic,
                    "--partitions",
                    str(desired),
                ),
                cwd=REPO_ROOT,
                check=True,
                timeout=timeout_seconds,
            )
            described = subprocess.run(
                _compose_command(
                    compose_file,
                    project_name,
                    "exec",
                    "--no-TTY",
                    "kafka",
                    "kafka-topics",
                    "--bootstrap-server",
                    "kafka:9092",
                    "--describe",
                    "--topic",
                    topic,
                ),
                cwd=REPO_ROOT,
                check=True,
                capture_output=True,
                text=True,
                timeout=timeout_seconds,
            )
            actual = partition_count_from_description(described.stdout)
        if actual < desired or (topic != ORDERS_TOPIC and actual != desired):
            raise RuntimeError(
                f"CDC topic {topic} has {actual} partitions; expected at least {desired}"
            )
        observed[topic] = actual
    return observed


def _request_json(
    session: requests.Session,
    method: str,
    url: str,
    *,
    payload: dict[str, Any] | None = None,
) -> requests.Response:
    return session.request(method, url, json=payload, timeout=10)


def register_or_update_connector(
    connect_url: str,
    *,
    config_path: Path = DEFAULT_CONNECTOR_CONFIG,
    password_env: str = "DATAFORGE_LAKEHOUSE_DB_PASSWORD",
    wait_seconds: int = 180,
) -> dict[str, Any]:
    """Create or update the Debezium Postgres connector and wait until RUNNING."""
    definition = json.loads(config_path.read_text(encoding="utf-8"))
    name = str(definition["name"])
    config = dict(definition["config"])
    password = os.environ.get(password_env)
    if not password:
        raise RuntimeError(
            f"{password_env} is missing; run ensure-env or export the database password first"
        )
    # Substitute password in memory only so placeholder never reaches Kafka Connect.
    config["database.password"] = password
    base = connect_url.rstrip("/")

    with requests.Session() as session:
        existing = _request_json(session, "GET", f"{base}/connectors/{name}/config")
        if existing.status_code == 404:
            created = _request_json(
                session,
                "POST",
                f"{base}/connectors",
                payload={"name": name, "config": config},
            )
            if created.status_code not in {200, 201}:
                created.raise_for_status()
        else:
            existing.raise_for_status()
            updated = _request_json(
                session, "PUT", f"{base}/connectors/{name}/config", payload=config
            )
            updated.raise_for_status()

        deadline = time.monotonic() + wait_seconds
        last_status: dict[str, Any] | None = None
        while time.monotonic() < deadline:
            response = _request_json(session, "GET", f"{base}/connectors/{name}/status")
            if response.status_code == 200:
                last_status = response.json()
                connector_state = last_status.get("connector", {}).get("state")
                tasks = last_status.get("tasks", [])
                task_states = [task.get("state") for task in tasks]
                if (
                    connector_state == "RUNNING"
                    and tasks
                    and all(state == "RUNNING" for state in task_states)
                ):
                    return last_status
                if connector_state == "FAILED" or "FAILED" in task_states:
                    raise RuntimeError(f"Debezium connector failed: {last_status}")
            time.sleep(2)
        raise TimeoutError(f"Debezium connector did not become RUNNING: {last_status}")


def wait_for_publication_and_slot(
    *,
    compose_file: Path = DEFAULT_COMPOSE_FILE,
    project_name: str = DEFAULT_PROJECT_NAME,
    pg_user: str = "dataforge_lakehouse",
    pg_dbname: str = "dataforge_operational",
    timeout_seconds: int = 90,
) -> None:
    """Wait until Postgres has both the filtered publication and pgoutput replication slot."""
    sql = (
        "SELECT "
        f"EXISTS (SELECT 1 FROM pg_publication WHERE pubname='{PUBLICATION_NAME}'), "
        "EXISTS (SELECT 1 FROM pg_replication_slots "
        f"WHERE slot_name='{SLOT_NAME}' AND plugin='pgoutput');"
    )
    deadline = time.monotonic() + timeout_seconds
    last_result = ""
    while time.monotonic() < deadline:
        result = subprocess.run(
            _compose_command(
                compose_file,
                project_name,
                "exec",
                "--no-TTY",
                "postgres",
                "psql",
                "--no-align",
                "--tuples-only",
                "--field-separator=|",
                "--username",
                pg_user,
                "--dbname",
                pg_dbname,
                "--command",
                sql,
            ),
            cwd=REPO_ROOT,
            check=True,
            capture_output=True,
            text=True,
            timeout=10,
        )
        last_result = result.stdout.strip()
        if last_result == "t|t":
            return
        time.sleep(2)
    raise TimeoutError(
        f"Publication or replication slot is missing; last query result={last_result!r}"
    )


def wait_for_topic_schemas(
    registry_url: str,
    *,
    timeout_seconds: int = 90,
) -> list[str]:
    """Wait until Schema Registry registers all captured table value subjects + customers key."""
    expected = {f"{topic}-value" for topic in CAPTURED_TOPICS} | {f"{CUSTOMERS_TOPIC}-key"}
    missing = set(expected)
    base = registry_url.rstrip("/")
    deadline = time.monotonic() + timeout_seconds
    last_error: str | None = None
    while time.monotonic() < deadline and missing:
        for subject in tuple(missing):
            try:
                response = requests.get(f"{base}/subjects/{subject}/versions", timeout=5)
                if response.status_code == 200 and response.json():
                    missing.remove(subject)
                else:
                    last_error = (
                        f"Schema Registry returned HTTP {response.status_code} for {subject}"
                    )
            except requests.RequestException as exc:
                last_error = str(exc)
        if not missing:
            return sorted(expected)
        time.sleep(2)
    raise TimeoutError(
        f"Avro subjects were not registered: {sorted(missing)}; last error={last_error}"
    )


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--action",
        choices=("ensure-env", "create-topics", "register-connector", "all"),
        default="all",
    )
    parser.add_argument("--compose-file", type=Path, default=DEFAULT_COMPOSE_FILE)
    parser.add_argument("--project-name", default=DEFAULT_PROJECT_NAME)
    parser.add_argument("--env-file", type=Path, default=DEFAULT_ENV_FILE)
    parser.add_argument("--connector-config", type=Path, default=DEFAULT_CONNECTOR_CONFIG)
    parser.add_argument("--registry-url", default=DEFAULT_REGISTRY_URL)
    parser.add_argument("--connect-url", default=DEFAULT_CONNECT_URL)
    parser.add_argument("--wait-seconds", type=int, default=180)
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    receipt: dict[str, Any] = {"action": args.action}

    if args.action in {"ensure-env", "all"}:
        env_values = ensure_local_env(args.env_file)
        receipt["env_file"] = str(args.env_file)
        receipt["postgres_user"] = env_values["POSTGRES_USER"]
        receipt["postgres_db"] = env_values["POSTGRES_DB"]

    if args.action in {"create-topics", "all"}:
        receipt["topic_partitions"] = create_topics(
            compose_file=args.compose_file,
            project_name=args.project_name,
        )

    if args.action in {"register-connector", "all"}:
        env_values = ensure_local_env(args.env_file)
        set_global_compatibility(args.registry_url, "BACKWARD")
        status = register_or_update_connector(
            args.connect_url,
            config_path=args.connector_config,
            wait_seconds=args.wait_seconds,
        )
        wait_for_publication_and_slot(
            compose_file=args.compose_file,
            project_name=args.project_name,
            pg_user=env_values["POSTGRES_USER"],
            pg_dbname=env_values["POSTGRES_DB"],
            timeout_seconds=min(90, args.wait_seconds),
        )
        subjects = wait_for_topic_schemas(
            args.registry_url,
            timeout_seconds=min(90, args.wait_seconds),
        )
        receipt.update(
            {
                "compatibility": "BACKWARD",
                "connector": status.get("name"),
                "connector_state": status.get("connector", {}).get("state"),
                "task_states": [task.get("state") for task in status.get("tasks", [])],
                "publication": PUBLICATION_NAME,
                "slot": SLOT_NAME,
                "plugin": "pgoutput",
                "heartbeat_topic": HEARTBEAT_TOPIC,
                "registered_subjects": subjects,
            }
        )

    print(json.dumps(receipt, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
