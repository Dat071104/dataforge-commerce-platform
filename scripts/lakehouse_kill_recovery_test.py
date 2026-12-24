#!/usr/bin/env python3
"""Kill-mid-batch recovery test proving exactly-once Silver/Bronze parity after SIGKILL."""

from __future__ import annotations

import argparse
import dataclasses
import hashlib
import json
import os
import signal
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT / "src") not in sys.path:
    sys.path.insert(0, str(REPO_ROOT / "src"))

from dataforge.lakehouse.config import LakehouseConfig, LakehouseConfigError  # noqa: E402

DEFAULT_COMPOSE_FILE = REPO_ROOT / "deploy" / "lakehouse" / "compose.cloud.yaml"
DEFAULT_ENV_FILE = REPO_ROOT / "deploy" / "lakehouse" / ".env"
DEFAULT_STATE_DIR = REPO_ROOT / "deploy" / "lakehouse" / "_lakehouse_state"
DEFAULT_PROJECT_NAME = "dataforge-lakehouse"


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _compose_cmd(compose_file: Path, project_name: str, *args: str) -> list[str]:
    return [
        "docker",
        "compose",
        "--project-name",
        project_name,
        "--file",
        str(compose_file),
        *args,
    ]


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


def _query_pg_max_event_time(
    *,
    host: str,
    port: int,
    user: str,
    password: str,
    dbname: str,
) -> str | None:
    import psycopg

    with psycopg.connect(
        host=host,
        port=port,
        user=user,
        password=password,
        dbname=dbname,
        connect_timeout=10,
    ) as connection:
        with connection.cursor() as cursor:
            cursor.execute("SELECT MAX(event_time) FROM dataforge_operational.orders")
            row = cursor.fetchone()
            if row is None or row[0] is None:
                return None
            return str(row[0].isoformat())


def _canonical_table_digest(
    spark: Any,
    table_path: str,
    *,
    key_column: str,
) -> dict[str, Any]:
    from delta.tables import DeltaTable
    from pyspark.sql import functions as F

    if not DeltaTable.isDeltaTable(spark, table_path):
        raise RuntimeError(f"Delta table does not exist: {table_path}")

    df = spark.read.format("delta").load(table_path)
    ordered_rows = df.orderBy(F.col(key_column).asc()).collect()
    row_hashes: list[str] = []
    distinct_keys: set[Any] = set()
    for row in ordered_rows:
        as_dict = row.asDict(recursive=True)
        distinct_keys.add(as_dict.get(key_column))
        canonical = json.dumps(as_dict, sort_keys=True, separators=(",", ":"), default=str)
        row_hashes.append(hashlib.sha256(canonical.encode("utf-8")).hexdigest())

    sorted_hashes = sorted(row_hashes)
    final_hash = hashlib.sha256("\n".join(sorted_hashes).encode("utf-8")).hexdigest()
    history_rows = DeltaTable.forPath(spark, table_path).history().select("version").collect()
    max_version = max((int(row["version"]) for row in history_rows), default=-1)
    row_count = len(ordered_rows)
    distinct_count = len(distinct_keys)
    return {
        "table_path": table_path,
        "key_column": key_column,
        "row_count": row_count,
        "distinct_key_count": distinct_count,
        "duplicate_key_count": row_count - distinct_count,
        "canonical_sha256": final_hash,
        "delta_max_version": max_version,
    }


def _spark_hash_only(output_path: Path, *, bucket_override: str | None) -> int:
    from dataforge.lakehouse.stream import build_spark

    config = LakehouseConfig.from_env()
    if bucket_override:
        config = dataclasses.replace(config, bucket=bucket_override.strip())

    spark = build_spark(config)
    try:
        payload = {
            "root_suffix": getattr(config, "root_suffix", ""),
            "silver": _canonical_table_digest(
                spark, config.silver_orders_path, key_column="order_id"
            ),
            "bronze": _canonical_table_digest(
                spark, config.bronze_orders_path, key_column="bronze_event_id"
            ),
            "captured_at": _utc_now_iso(),
        }
    finally:
        spark.stop()

    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(json.dumps(payload, sort_keys=True, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(payload, sort_keys=True))
    return 0


def _spark_wipe_root(*, bucket_override: str | None) -> int:
    """Wipe only a non-empty drill root suffix on GCS so previous drill runs cannot interfere."""
    from dataforge.lakehouse.stream import build_spark

    config = LakehouseConfig.from_env()
    if bucket_override:
        config = dataclasses.replace(config, bucket=bucket_override.strip())
    root_suffix = getattr(config, "root_suffix", "") or os.environ.get(
        "DATAFORGE_LAKEHOUSE_ROOT_SUFFIX", ""
    ).strip()
    if not root_suffix:
        raise ValueError("Refusing to wipe primary lakehouse root without a non-empty root suffix")

    paths = [
        config.bronze_orders_path,
        config.bronze_customers_path,
        config.silver_orders_path,
        f"{config.silver_orders_path}_transactions",
        config.customer_scd2_path,
        config.quarantine_path,
        config.gold_revenue_path,
        config.gold_changes_path,
        config.checkpoint_silver,
        config.checkpoint_customers,
        config.checkpoint_gold,
    ]
    spark = build_spark(config)
    deleted: list[str] = []
    try:
        hadoop_conf = spark._jsc.hadoopConfiguration()
        jvm_path = spark._jvm.org.apache.hadoop.fs.Path
        jvm_fs = spark._jvm.org.apache.hadoop.fs.FileSystem
        for uri in paths:
            hpath = jvm_path(uri)
            fs = jvm_fs.get(hpath.toUri(), hadoop_conf)
            if fs.exists(hpath):
                fs.delete(hpath, True)
                deleted.append(uri)
    finally:
        spark.stop()

    print(json.dumps({"wiped_root_suffix": root_suffix, "deleted_paths": deleted}, sort_keys=True))
    return 0


def _gcs_delta_log_committed(bucket: str, root_suffix: str) -> bool | None:
    """Check GCS _delta_log JSON presence via gcloud storage if available on the host."""
    prefix = f"delta/{root_suffix}/silver/orders/_delta_log/*.json"
    uri = f"gs://{bucket}/{prefix}"
    try:
        result = subprocess.run(
            ["gcloud", "storage", "ls", uri],
            capture_output=True,
            text=True,
            timeout=20,
            check=False,
        )
    except FileNotFoundError:
        return None
    return result.returncode == 0 and bool(result.stdout.strip())


def _sigkill_spark_runner(project_name: str, proc: subprocess.Popen[str]) -> dict[str, Any]:
    """Deliver SIGKILL to the running Spark container, falling back to process-group kill."""
    killed_containers: list[str] = []
    listing = subprocess.run(
        [
            "docker",
            "ps",
            "--quiet",
            "--filter",
            f"label=com.docker.compose.project={project_name}",
            "--filter",
            "label=com.docker.compose.service=spark",
        ],
        capture_output=True,
        text=True,
        timeout=15,
        check=False,
    )
    container_ids = [line.strip() for line in listing.stdout.splitlines() if line.strip()]
    for cid in container_ids:
        subprocess.run(
            ["docker", "kill", "--signal=SIGKILL", cid],
            capture_output=True,
            text=True,
            timeout=15,
            check=False,
        )
        killed_containers.append(cid)

    if not killed_containers and proc.poll() is None:
        if os.name != "nt":
            try:
                os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
            except ProcessLookupError:
                pass
        else:
            proc.kill()

    returncode = proc.wait(timeout=60)
    return {
        "killed_containers": killed_containers,
        "subprocess_returncode": returncode,
        "killed_by_signal": returncode != 0,
    }


def _run_compose_spark(
    compose_file: Path,
    project_name: str,
    *,
    root_suffix: str,
    extra_env: dict[str, str] | None,
    command: list[str],
    timeout_seconds: int,
) -> subprocess.CompletedProcess[str]:
    args = [
        "run",
        "--rm",
        "-e",
        f"DATAFORGE_LAKEHOUSE_ROOT_SUFFIX={root_suffix}",
    ]
    for key, value in (extra_env or {}).items():
        args.extend(["-e", f"{key}={value}"])
    args.append("spark")
    args.extend(command)
    return subprocess.run(
        _compose_cmd(compose_file, project_name, *args),
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        timeout=timeout_seconds,
        check=True,
    )


def run_kill_recovery_drill(args: argparse.Namespace) -> dict[str, Any]:
    env_values = _read_env_file(args.env_file)
    bucket = (
        args.bucket
        or os.environ.get("DATAFORGE_LAKEHOUSE_BUCKET")
        or env_values.get("DATAFORGE_LAKEHOUSE_BUCKET")
        or ""
    ).strip()
    if not bucket:
        raise LakehouseConfigError(
            "GCS bucket must be provided via --bucket, DATAFORGE_LAKEHOUSE_BUCKET, or env file"
        )
    pg_password = (
        os.environ.get("DATAFORGE_LAKEHOUSE_DB_PASSWORD")
        or os.environ.get("POSTGRES_PASSWORD")
        or env_values.get("DATAFORGE_LAKEHOUSE_DB_PASSWORD")
        or env_values.get("POSTGRES_PASSWORD")
        or ""
    )
    if not pg_password:
        raise RuntimeError("Database password missing for Postgres consistency check")

    state_dir: Path = args.state_dir
    control_dir = state_dir / "control"
    control_dir.mkdir(parents=True, exist_ok=True)
    pause_path = control_dir / "pause_after_sink"
    marker_path = control_dir / "sink_applied.json"

    # 1. Generate deterministic Postgres load once so control and killed consume identical offsets.
    load_cmd = [
        sys.executable,
        str(REPO_ROOT / "scripts" / "lakehouse_generate_load.py"),
        "--seed",
        str(args.seed),
        "--orders",
        str(args.orders),
        "--customers",
        "0",
        "--order-prefix",
        args.order_prefix,
        "--host",
        args.pg_host,
        "--port",
        str(args.pg_port),
        "--user",
        args.pg_user,
        "--dbname",
        args.pg_dbname,
        "--env-file",
        str(args.env_file),
    ]
    load_proc = subprocess.run(
        load_cmd, cwd=REPO_ROOT, capture_output=True, text=True, check=True, timeout=120
    )
    load_summary = json.loads(load_proc.stdout.strip().splitlines()[-1])
    kill_order_id = args.kill_order_id or load_summary.get("sample_order_id")
    if not kill_order_id:
        raise RuntimeError("Load generator did not produce a surviving order_id to target")

    max_event_before = _query_pg_max_event_time(
        host=args.pg_host,
        port=args.pg_port,
        user=args.pg_user,
        password=pg_password,
        dbname=args.pg_dbname,
    )

    bucket_env = {"DATAFORGE_LAKEHOUSE_BUCKET": bucket}

    # 2. Control run (clean wipe -> cdc_run -> canonical hash).
    _run_compose_spark(
        args.compose_file,
        args.project_name,
        root_suffix="control",
        extra_env=bucket_env,
        command=["python", "scripts/lakehouse_kill_recovery_test.py", "--spark-wipe-root"],
        timeout_seconds=args.timeout_seconds,
    )
    _run_compose_spark(
        args.compose_file,
        args.project_name,
        root_suffix="control",
        extra_env=bucket_env,
        command=["python", "scripts/lakehouse_cdc_run.py", "--once"],
        timeout_seconds=args.timeout_seconds,
    )
    control_hash_container = "/var/lib/lakehouse_state/kill_drill_control_hash.json"
    control_hash_host = state_dir / "kill_drill_control_hash.json"
    _run_compose_spark(
        args.compose_file,
        args.project_name,
        root_suffix="control",
        extra_env=bucket_env,
        command=[
            "python",
            "scripts/lakehouse_kill_recovery_test.py",
            "--spark-hash-only",
            "--output",
            control_hash_container,
        ],
        timeout_seconds=args.timeout_seconds,
    )
    control_digest = json.loads(control_hash_host.read_text(encoding="utf-8"))

    # 3. Killed run: wipe killed root, arm pause marker, run with kill env, SIGKILL post-commit.
    _run_compose_spark(
        args.compose_file,
        args.project_name,
        root_suffix="killed",
        extra_env=bucket_env,
        command=["python", "scripts/lakehouse_kill_recovery_test.py", "--spark-wipe-root"],
        timeout_seconds=args.timeout_seconds,
    )
    if marker_path.exists():
        marker_path.unlink()
    pause_path.write_text(f"{kill_order_id}\n", encoding="utf-8")

    killed_cmd = _compose_cmd(
        args.compose_file,
        args.project_name,
        "run",
        "--rm",
        "-e",
        f"DATAFORGE_LAKEHOUSE_BUCKET={bucket}",
        "-e",
        "DATAFORGE_LAKEHOUSE_ROOT_SUFFIX=killed",
        "-e",
        f"DATAFORGE_LAKEHOUSE_KILL_AFTER_SINK_ORDER_ID={kill_order_id}",
        "spark",
        "python",
        "scripts/lakehouse_cdc_run.py",
        "--once",
    )
    popen_kwargs: dict[str, Any] = {
        "cwd": REPO_ROOT,
        "stdout": subprocess.PIPE,
        "stderr": subprocess.PIPE,
        "text": True,
    }
    if os.name != "nt":
        popen_kwargs["start_new_session"] = True
    proc = subprocess.Popen(killed_cmd, **popen_kwargs)

    marker_payload: dict[str, Any] | None = None
    delta_log_committed: bool | None = None
    deadline = time.monotonic() + args.timeout_seconds
    try:
        while time.monotonic() < deadline:
            if marker_path.exists():
                marker_payload = json.loads(marker_path.read_text(encoding="utf-8"))
                delta_log_committed = _gcs_delta_log_committed(bucket, "killed")
                if delta_log_committed is not False:
                    break
            if proc.poll() is not None:
                stdout, stderr = proc.communicate(timeout=10)
                raise RuntimeError(
                    f"Spark exited before reaching kill hook (code={proc.returncode}): "
                    f"{stderr or stdout}"
                )
            time.sleep(1.0)
        if marker_payload is None:
            raise TimeoutError(
                f"Kill hook marker {marker_path} did not appear within {args.timeout_seconds}s"
            )
        kill_result = _sigkill_spark_runner(args.project_name, proc)
    finally:
        if pause_path.exists():
            pause_path.unlink()

    max_event_after = _query_pg_max_event_time(
        host=args.pg_host,
        port=args.pg_port,
        user=args.pg_user,
        password=pg_password,
        dbname=args.pg_dbname,
    )

    # 4. Resume without kill env; checkpoint replays the killed batch idempotently.
    _run_compose_spark(
        args.compose_file,
        args.project_name,
        root_suffix="killed",
        extra_env=bucket_env,
        command=["python", "scripts/lakehouse_cdc_run.py", "--once"],
        timeout_seconds=args.timeout_seconds,
    )
    killed_hash_container = "/var/lib/lakehouse_state/kill_drill_killed_hash.json"
    killed_hash_host = state_dir / "kill_drill_killed_hash.json"
    _run_compose_spark(
        args.compose_file,
        args.project_name,
        root_suffix="killed",
        extra_env=bucket_env,
        command=[
            "python",
            "scripts/lakehouse_kill_recovery_test.py",
            "--spark-hash-only",
            "--output",
            killed_hash_container,
        ],
        timeout_seconds=args.timeout_seconds,
    )
    killed_digest = json.loads(killed_hash_host.read_text(encoding="utf-8"))

    checks = {
        "pg_inputs_unchanged": max_event_before == max_event_after,
        "killed_by_signal": bool(kill_result["killed_by_signal"]),
        "silver_hash_equal": (
            killed_digest["silver"]["canonical_sha256"]
            == control_digest["silver"]["canonical_sha256"]
        ),
        "silver_row_count_equal": (
            killed_digest["silver"]["row_count"] == control_digest["silver"]["row_count"]
        ),
        "silver_zero_duplicates": killed_digest["silver"]["duplicate_key_count"] == 0,
        "bronze_zero_duplicates": killed_digest["bronze"]["duplicate_key_count"] == 0,
        "bronze_row_count_equal": (
            killed_digest["bronze"]["row_count"] == control_digest["bronze"]["row_count"]
        ),
    }
    return {
        "drill": "kill_mid_batch_recovery",
        "generated_at_utc": _utc_now_iso(),
        "load_summary": load_summary,
        "kill_order_id": kill_order_id,
        "marker_payload": marker_payload,
        "delta_log_commit_verified_via_gcs": delta_log_committed,
        "kill_result": kill_result,
        "pg_max_event_time_before": max_event_before,
        "pg_max_event_time_after": max_event_after,
        "control": control_digest,
        "killed_resumed": killed_digest,
        "checks": checks,
        "passed": all(checks.values()),
    }


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bucket", default=None)
    parser.add_argument("--state-dir", type=Path, default=DEFAULT_STATE_DIR)
    parser.add_argument("--receipt", type=Path, default=None)
    parser.add_argument("--seed", type=int, default=41)
    parser.add_argument("--orders", type=int, default=200)
    parser.add_argument("--order-prefix", default="kill-drill")
    parser.add_argument("--kill-order-id", default=None)
    parser.add_argument("--compose-file", type=Path, default=DEFAULT_COMPOSE_FILE)
    parser.add_argument("--project-name", default=DEFAULT_PROJECT_NAME)
    parser.add_argument("--env-file", type=Path, default=DEFAULT_ENV_FILE)
    parser.add_argument("--pg-host", default="127.0.0.1")
    parser.add_argument("--pg-port", type=int, default=55433)
    parser.add_argument("--pg-user", default="dataforge_lakehouse")
    parser.add_argument("--pg-dbname", default="dataforge_operational")
    parser.add_argument("--timeout-seconds", type=int, default=180)
    parser.add_argument("--spark-hash-only", action="store_true")
    parser.add_argument("--spark-wipe-root", action="store_true")
    parser.add_argument("--output", type=Path, default=None)
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    if args.spark_hash_only:
        if args.output is None:
            print("--output is required with --spark-hash-only", file=sys.stderr)
            return 2
        return _spark_hash_only(args.output, bucket_override=args.bucket)
    if args.spark_wipe_root:
        return _spark_wipe_root(bucket_override=args.bucket)

    receipt = run_kill_recovery_drill(args)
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
