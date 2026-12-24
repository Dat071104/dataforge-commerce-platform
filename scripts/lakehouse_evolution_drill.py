#!/usr/bin/env python3
"""Live additive schema evolution drill (Postgres ALTER -> Schema Registry -> Delta -> BigLake)."""

from __future__ import annotations

import argparse
import dataclasses
import json
import os
import subprocess
import sys
import time
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any

import requests

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT / "src") not in sys.path:
    sys.path.insert(0, str(REPO_ROOT / "src"))

from dataforge.lakehouse.config import LakehouseConfig, LakehouseConfigError  # noqa: E402
from dataforge.lakehouse.registry import latest_subject_schema, subject_schemas  # noqa: E402

DEFAULT_COMPOSE_FILE = REPO_ROOT / "deploy" / "lakehouse" / "compose.cloud.yaml"
DEFAULT_ENV_FILE = REPO_ROOT / "deploy" / "lakehouse" / ".env"
DEFAULT_STATE_DIR = REPO_ROOT / "deploy" / "lakehouse" / "_lakehouse_state"
DEFAULT_PROJECT_NAME = "dataforge-lakehouse"
DEFAULT_REGISTRY_URL = "http://127.0.0.1:18081"
ORDERS_VALUE_SUBJECT = "dataforge.dataforge_operational.orders-value"
EVOLVED_COLUMN = "channel"
EVOLVED_VALUE = "online"
DEFAULT_MAX_BYTES_BILLED = 1073741824


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _read_env_file(path: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    if not path.is_file():
        return values
    for line in path.read_text(encoding="utf-8").splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#") or "=" not in stripped:
            continue
        key, value = stripped.split("=", 1)
        values[key.strip()] = value.strip().strip('"').strip("'")
    return values


def _resolve_db_password(env_file: Path) -> str:
    password = os.environ.get("DATAFORGE_LAKEHOUSE_DB_PASSWORD") or os.environ.get(
        "POSTGRES_PASSWORD"
    )
    if password:
        return password
    values = _read_env_file(env_file)
    password = values.get("DATAFORGE_LAKEHOUSE_DB_PASSWORD") or values.get("POSTGRES_PASSWORD")
    if not password:
        raise RuntimeError(f"Database password missing in env and {env_file}")
    return password


def _global_compatibility(registry_url: str) -> str:
    response = requests.get(f"{registry_url.rstrip('/')}/config", timeout=10)
    response.raise_for_status()
    payload = response.json()
    return str(payload.get("compatibilityLevel") or payload.get("compatibility") or "")


def _schema_has_nullable_column(schema: dict[str, Any], column_name: str) -> bool:
    """Inspect a Debezium Avro envelope schema for an optional field inside `before`/`after`."""
    # In Confluent/Debezium Avro envelopes, `before` declares the named Value record
    # and `after` references it by name string, so inspect both envelope slots.
    for field in schema.get("fields", []):
        if field.get("name") not in {"before", "after"}:
            continue
        field_type = field.get("type")
        candidates = field_type if isinstance(field_type, list) else [field_type]
        for branch in candidates:
            if isinstance(branch, dict) and branch.get("type") == "record":
                for nested in branch.get("fields", []):
                    if nested.get("name") == column_name:
                        nested_type = nested.get("type")
                        is_nullable = isinstance(nested_type, list) and "null" in nested_type
                        has_null_default = "default" in nested and nested["default"] is None
                        return is_nullable and has_null_default
    return False


def _alter_and_insert(args: argparse.Namespace) -> dict[str, Any]:
    import psycopg

    password = _resolve_db_password(args.env_file)
    before_schemas = subject_schemas(args.registry_url, ORDERS_VALUE_SUBJECT)
    before_compatibility = _global_compatibility(args.registry_url)
    if before_compatibility != "BACKWARD":
        raise RuntimeError(
            f"Expected Schema Registry BACKWARD compatibility, got {before_compatibility!r}"
        )

    evolved_order_ids = [f"{args.evolve_prefix}-{index:03d}" for index in range(1, 4)]

    with psycopg.connect(
        host=args.pg_host,
        port=args.pg_port,
        user=args.pg_user,
        password=password,
        dbname=args.pg_dbname,
        connect_timeout=10,
        application_name="dataforge_lakehouse_evolution_drill",
    ) as connection:
        with connection.cursor() as cursor:
            if args.baseline_order_id:
                baseline_order_id = args.baseline_order_id
            else:
                cursor.execute(
                    "SELECT order_id FROM dataforge_operational.orders ORDER BY order_id LIMIT 1"
                )
                row = cursor.fetchone()
                if row is None:
                    raise RuntimeError("No baseline order found in dataforge_operational.orders")
                baseline_order_id = str(row[0])

            cursor.execute(
                f"ALTER TABLE dataforge_operational.orders ADD COLUMN IF NOT EXISTS {EVOLVED_COLUMN} TEXT"
            )
            connection.commit()

            for index, order_id in enumerate(evolved_order_ids, start=1):
                cursor.execute(
                    f"""
                    INSERT INTO dataforge_operational.orders
                        (order_id, customer_id, order_date, province_id, status,
                         order_net_amount, event_time, {EVOLVED_COLUMN})
                    VALUES (%s, %s, %s, %s, %s, %s, clock_timestamp(), %s)
                    ON CONFLICT (order_id) DO UPDATE
                    SET {EVOLVED_COLUMN} = EXCLUDED.{EVOLVED_COLUMN},
                        event_time = clock_timestamp()
                    """,
                    (
                        order_id,
                        "lakehouse-customer-seed-001",
                        date.today(),
                        f"province-0{index}",
                        "paid",
                        Decimal("150.00") + Decimal(index * 10),
                        EVOLVED_VALUE,
                    ),
                )
            connection.commit()

    deadline = time.monotonic() + args.timeout_seconds
    after_schemas = dict(before_schemas)
    latest_schema: dict[str, Any] = {}
    has_nullable_channel = False
    while time.monotonic() < deadline:
        after_schemas = subject_schemas(args.registry_url, ORDERS_VALUE_SUBJECT)
        latest_schema = latest_subject_schema(args.registry_url, ORDERS_VALUE_SUBJECT)
        has_nullable_channel = _schema_has_nullable_column(latest_schema, EVOLVED_COLUMN)
        if len(after_schemas) > len(before_schemas) or has_nullable_channel:
            if has_nullable_channel:
                break
        time.sleep(2.0)

    after_compatibility = _global_compatibility(args.registry_url)
    checks = {
        "schema_has_nullable_channel": has_nullable_channel,
        "compatibility_remains_backward": after_compatibility == "BACKWARD",
    }
    return {
        "stage": "alter-and-insert",
        "baseline_order_id": baseline_order_id,
        "evolved_order_ids": evolved_order_ids,
        "registry_versions_before": sorted(before_schemas.keys()),
        "registry_versions_after": sorted(after_schemas.keys()),
        "compatibility_before": before_compatibility,
        "compatibility_after": after_compatibility,
        "checks": checks,
        "passed": all(checks.values()),
    }


def _verify_spark(
    *,
    baseline_order_id: str,
    evolved_order_ids: list[str],
    bucket_override: str | None,
) -> dict[str, Any]:
    from pyspark.sql import functions as F
    from pyspark.sql.types import StringType

    from dataforge.lakehouse.stream import build_spark

    config = LakehouseConfig.from_env()
    if bucket_override:
        config = dataclasses.replace(config, bucket=bucket_override.strip())

    spark = build_spark(config)
    try:
        silver_df = spark.read.format("delta").load(config.silver_orders_path)
        channel_fields = [f for f in silver_df.schema.fields if f.name == EVOLVED_COLUMN]
        has_string_column = bool(
            channel_fields and isinstance(channel_fields[0].dataType, StringType)
        )

        target_ids = [baseline_order_id, *evolved_order_ids]
        silver_rows = {
            str(row["order_id"]): row[EVOLVED_COLUMN] if has_string_column else "__MISSING__"
            for row in silver_df.filter(F.col("order_id").isin(target_ids)).collect()
        }
        baseline_is_null = (
            baseline_order_id in silver_rows and silver_rows[baseline_order_id] is None
        )
        evolved_match = all(
            silver_rows.get(order_id) == EVOLVED_VALUE for order_id in evolved_order_ids
        )

        bronze_df = spark.read.format("delta").load(config.bronze_orders_path)
        bronze_rows = bronze_df.filter(F.col("order_id").isin(evolved_order_ids)).collect()
        bronze_by_id: dict[str, list[str]] = {}
        for row in bronze_rows:
            oid = str(row["order_id"])
            if row["after_image"] is not None:
                bronze_by_id.setdefault(oid, []).append(str(row["after_image"]))
        bronze_contains_channel = all(
            any(f'"{EVOLVED_COLUMN}"' in img for img in bronze_by_id.get(oid, []))
            for oid in evolved_order_ids
        )
    finally:
        spark.stop()

    checks = {
        "silver_has_channel_string_column": has_string_column,
        "silver_baseline_channel_is_null": baseline_is_null,
        "silver_evolved_orders_match": evolved_match,
        "bronze_after_image_contains_channel": bronze_contains_channel,
    }
    return {
        "stage": "verify-spark",
        "silver_orders_path": config.silver_orders_path,
        "bronze_orders_path": config.bronze_orders_path,
        "observed_silver_channels": silver_rows,
        "checks": checks,
        "passed": all(checks.values()),
    }


def _verify_biglake(
    *,
    baseline_order_id: str,
    evolved_order_ids: list[str],
    bucket_override: str | None,
    max_bytes_billed: int,
) -> dict[str, Any]:
    from google.cloud import bigquery

    config = LakehouseConfig.from_env()
    if bucket_override:
        config = dataclasses.replace(config, bucket=bucket_override.strip())

    client = bigquery.Client(project=config.project_id, location=config.region)
    table_ref = f"{config.project_id}.{config.silver_dataset}.orders"
    target_ids = [baseline_order_id, *evolved_order_ids]
    sql = (
        f"SELECT order_id, {EVOLVED_COLUMN} "
        f"FROM `{table_ref}` "
        "WHERE order_id IN UNNEST(@order_ids)"
    )
    job_config = bigquery.QueryJobConfig(
        maximum_bytes_billed=max_bytes_billed,
        query_parameters=[bigquery.ArrayQueryParameter("order_ids", "STRING", target_ids)],
    )
    job = client.query(sql, job_config=job_config, location=config.region)
    rows = {str(row["order_id"]): row[EVOLVED_COLUMN] for row in job.result()}

    baseline_is_null = baseline_order_id in rows and rows[baseline_order_id] is None
    evolved_match = all(rows.get(order_id) == EVOLVED_VALUE for order_id in evolved_order_ids)
    checks = {
        "biglake_baseline_channel_is_null": baseline_is_null,
        "biglake_evolved_orders_match": evolved_match,
    }
    return {
        "stage": "verify-biglake",
        "table_ref": table_ref,
        "job_id": job.job_id,
        "total_bytes_processed": int(job.total_bytes_processed or 0),
        "total_bytes_billed": int(job.total_bytes_billed or 0),
        "maximum_bytes_billed": max_bytes_billed,
        "observed_biglake_channels": rows,
        "checks": checks,
        "passed": all(checks.values()),
    }


def _run_compose_spark(
    args: argparse.Namespace,
    command: list[str],
) -> subprocess.CompletedProcess[str]:
    cmd = [
        "docker",
        "compose",
        "--project-name",
        args.project_name,
        "--file",
        str(args.compose_file),
        "run",
        "--rm",
        "spark",
        *command,
    ]
    return subprocess.run(
        cmd, cwd=REPO_ROOT, capture_output=True, text=True, check=True, timeout=args.timeout_seconds
    )


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--mode",
        choices=("all", "alter-and-insert", "verify-spark", "verify-biglake"),
        default="all",
    )
    parser.add_argument("--bucket", default=None)
    parser.add_argument("--state-dir", type=Path, default=DEFAULT_STATE_DIR)
    parser.add_argument("--receipt", type=Path, default=None)
    parser.add_argument("--baseline-order-id", default=None)
    parser.add_argument("--evolve-prefix", default="lakehouse-evolve")
    parser.add_argument("--evolved-order-id", action="append", default=[])
    parser.add_argument("--registry-url", default=DEFAULT_REGISTRY_URL)
    parser.add_argument("--compose-file", type=Path, default=DEFAULT_COMPOSE_FILE)
    parser.add_argument("--project-name", default=DEFAULT_PROJECT_NAME)
    parser.add_argument("--env-file", type=Path, default=DEFAULT_ENV_FILE)
    parser.add_argument("--pg-host", default="127.0.0.1")
    parser.add_argument("--pg-port", type=int, default=55433)
    parser.add_argument("--pg-user", default="dataforge_lakehouse")
    parser.add_argument("--pg-dbname", default="dataforge_operational")
    parser.add_argument("--timeout-seconds", type=int, default=240)
    parser.add_argument(
        "--max-bytes-billed",
        type=int,
        default=int(os.environ.get("MAX_BYTES_BILLED", str(DEFAULT_MAX_BYTES_BILLED))),
    )
    parser.add_argument("--skip-cdc-run", action="store_true")
    parser.add_argument("--skip-biglake", action="store_true")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    try:
        if args.mode == "alter-and-insert":
            receipt = _alter_and_insert(args)
        elif args.mode == "verify-spark":
            if not args.baseline_order_id or not args.evolved_order_id:
                print(
                    "--baseline-order-id and --evolved-order-id are required for verify-spark",
                    file=sys.stderr,
                )
                return 2
            receipt = _verify_spark(
                baseline_order_id=args.baseline_order_id,
                evolved_order_ids=list(args.evolved_order_id),
                bucket_override=args.bucket,
            )
        elif args.mode == "verify-biglake":
            if not args.baseline_order_id or not args.evolved_order_id:
                print(
                    "--baseline-order-id and --evolved-order-id are required for verify-biglake",
                    file=sys.stderr,
                )
                return 2
            receipt = _verify_biglake(
                baseline_order_id=args.baseline_order_id,
                evolved_order_ids=list(args.evolved_order_id),
                bucket_override=args.bucket,
                max_bytes_billed=args.max_bytes_billed,
            )
        else:
            alter_result = _alter_and_insert(args)
            baseline_id = str(alter_result["baseline_order_id"])
            evolved_ids = list(alter_result["evolved_order_ids"])
            if not args.skip_cdc_run:
                _run_compose_spark(args, ["python", "scripts/lakehouse_cdc_run.py", "--once"])

            spark_receipt_container = "/var/lib/lakehouse_state/evolution_spark_verify.json"
            spark_receipt_host = args.state_dir / "evolution_spark_verify.json"
            spark_cmd = [
                "python",
                "scripts/lakehouse_evolution_drill.py",
                "--mode",
                "verify-spark",
                "--baseline-order-id",
                baseline_id,
                "--receipt",
                spark_receipt_container,
            ]
            for oid in evolved_ids:
                spark_cmd.extend(["--evolved-order-id", oid])
            _run_compose_spark(args, spark_cmd)
            spark_result = json.loads(spark_receipt_host.read_text(encoding="utf-8"))

            biglake_result: dict[str, Any] | None = None
            if not args.skip_biglake:
                biglake_result = _verify_biglake(
                    baseline_order_id=baseline_id,
                    evolved_order_ids=evolved_ids,
                    bucket_override=args.bucket,
                    max_bytes_billed=args.max_bytes_billed,
                )

            passed = bool(
                alter_result["passed"]
                and spark_result["passed"]
                and (biglake_result is None or biglake_result["passed"])
            )
            receipt = {
                "drill": "live_schema_evolution",
                "generated_at_utc": _utc_now_iso(),
                "alter_and_insert": alter_result,
                "spark_verify": spark_result,
                "biglake_verify": biglake_result,
                "passed": passed,
            }
    except (LakehouseConfigError, ValueError) as exc:
        print(f"configuration error: {exc}", file=sys.stderr)
        return 2

    if args.receipt is not None:
        args.receipt.parent.mkdir(parents=True, exist_ok=True)
        args.receipt.write_text(
            json.dumps(receipt, sort_keys=True, indent=2) + "\n",
            encoding="utf-8",
        )
    print(json.dumps(receipt, sort_keys=True))
    return 0 if receipt["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
