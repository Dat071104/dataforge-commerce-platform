"""Commit-to-Delta latency measurement helpers for the Week 8 CDC stack."""

from __future__ import annotations

import argparse
import gzip
import json
import math
import os
import re
import threading
import time
from datetime import UTC, date
from pathlib import Path
from typing import Any, Iterable, Mapping

import requests

REPO_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_ENV_FILE = REPO_ROOT / "labs" / "streaming_cdc" / "w8.env"
DEFAULT_TOPIC = "dataforge.dataforge_operational.orders"
_SAFE_RUN_ID = re.compile(r"^[A-Za-z0-9_-]{1,80}$")


def percentile_nearest_rank(values: Iterable[float], percentile: float) -> float:
    """Return a deterministic nearest-rank percentile for a non-empty sample."""
    ordered = sorted(float(value) for value in values)
    if not ordered:
        raise ValueError("percentile requires at least one value")
    if not 0 < percentile <= 1:
        raise ValueError("percentile must be in (0, 1]")
    rank = max(1, math.ceil(percentile * len(ordered)))
    return ordered[rank - 1]


def normalize_trigger_interval(value: str) -> str:
    """Map compact CLI tokens to Spark's documented human-readable intervals."""
    normalized = {"1s": "1 second", "3s": "3 seconds"}.get(value, value)
    if normalized not in {"1 second", "3 seconds"}:
        raise ValueError("trigger interval must be 1 second or 3 seconds")
    return normalized


def summarize_latency_samples(
    samples: Iterable[Mapping[str, Any]], *, start_ms: int, end_ms: int
) -> dict[str, Any]:
    """Summarize source commit-to-Delta commit latency using nearest-rank percentiles."""
    if end_ms <= start_ms:
        raise ValueError("measurement end must be after its start")
    latencies = []
    for sample in samples:
        source_ms = int(sample["source_commit_ts_ms"])
        if start_ms <= source_ms < end_ms:
            latency_ms = int(sample["visible_at_ms"]) - source_ms
            if latency_ms < 0:
                raise ValueError("Delta visibility timestamp precedes the source commit timestamp")
            latencies.append(float(latency_ms))
    if not latencies:
        raise ValueError("no latency samples fell inside the measurement window")
    seconds = (end_ms - start_ms) / 1000
    return {
        "sample_count": len(latencies),
        "source_events_per_second": len(latencies) / seconds,
        "latency_ms": {
            "p50": percentile_nearest_rank(latencies, 0.50),
            "p95": percentile_nearest_rank(latencies, 0.95),
            "p99": percentile_nearest_rank(latencies, 0.99),
            "max": max(latencies),
            "method": "nearest-rank",
        },
    }


def parse_spark_end_offsets(progress: Mapping[str, Any], topic: str) -> dict[int, int]:
    """Read the Spark Kafka source end offsets for one topic from progress JSON."""
    for source in progress.get("sources", []):
        offsets = source.get("endOffset") or {}
        if isinstance(offsets, str):
            offsets = json.loads(offsets)
        if topic in offsets:
            return {int(partition): int(offset) for partition, offset in offsets[topic].items()}
    return {}


def calculate_consumer_lag(
    progress: Mapping[str, Any], *, topic: str, broker_end_offsets: Mapping[int, int]
) -> dict[int, int]:
    """Compare Kafka log-end offsets with the last offsets Spark processed."""
    processed = parse_spark_end_offsets(progress, topic)
    return {
        int(partition): max(0, int(end_offset) - processed.get(int(partition), 0))
        for partition, end_offset in broker_end_offsets.items()
    }


def summarize_lag_samples(samples: Iterable[Mapping[str, Any]]) -> dict[str, Any]:
    totals = [sum(int(value) for value in sample["partition_lag"].values()) for sample in samples]
    if not totals:
        raise ValueError("no consumer-lag samples were collected")
    return {
        "sample_count": len(totals),
        "total_offset_lag": {
            "p50": percentile_nearest_rank(totals, 0.50),
            "p95": percentile_nearest_rank(totals, 0.95),
            "max": max(totals),
        },
    }


def record_silver_batch_visibility(
    batch_df: Any,
    *,
    silver_path: str | Path,
    order_prefix: str,
    receipt_path: str | Path,
) -> int:
    """Append source timestamps for a committed benchmark micro-batch.

    The visible timestamp comes from the successful Delta MERGE's history entry,
    so it marks when the rows became readable in the target table.
    """
    from delta.tables import DeltaTable
    from pyspark.sql import functions as F

    required = {"order_id", "source_lsn", "transaction_order", "source_ts_ms"}
    missing = sorted(required - set(batch_df.columns))
    if missing:
        raise ValueError(f"benchmark batch is missing latency columns: {missing}")
    rows = (
        batch_df.filter(F.col("order_id").startswith(order_prefix))
        .select(
            "order_id",
            F.col("source_ts_ms").cast("long").alias("source_commit_ts_ms"),
            F.col("source_lsn").cast("long").alias("source_lsn"),
            F.col("transaction_order").cast("long").alias("transaction_order"),
        )
        .collect()
    )
    if not rows:
        return 0
    if any(row["source_commit_ts_ms"] is None for row in rows):
        raise ValueError("benchmark CDC event is missing Debezium source.ts_ms")

    history = (
        DeltaTable.forPath(batch_df.sparkSession, str(silver_path))
        .history(1)
        .select("timestamp")
        .first()
    )
    if history is None or history["timestamp"] is None:
        raise RuntimeError("Silver Delta history has no commit timestamp after MERGE")
    visible_at = history["timestamp"]
    if visible_at.tzinfo is None:
        visible_at = visible_at.replace(tzinfo=UTC)
    visible_ms = int(visible_at.timestamp() * 1000)

    path = Path(receipt_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as output:
        for row in rows:
            output.write(
                json.dumps(
                    {
                        "order_id": row["order_id"],
                        "source_commit_ts_ms": int(row["source_commit_ts_ms"]),
                        "visible_at_ms": visible_ms,
                        "source_lsn": int(row["source_lsn"]),
                        "transaction_order": int(row["transaction_order"]),
                    },
                    sort_keys=True,
                    separators=(",", ":"),
                )
                + "\n"
            )
    return len(rows)


def _read_json_lines(path: Path) -> list[dict[str, Any]]:
    if not path.exists():
        return []
    with path.open(encoding="utf-8") as source:
        return [json.loads(line) for line in source if line.strip()]


def _load_local_database_env(path: Path) -> dict[str, str]:
    if not path.is_file():
        raise FileNotFoundError(f"Week 8 env file not found: {path}")
    values: dict[str, str] = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#") or "=" not in stripped:
            continue
        key, value = stripped.split("=", 1)
        values[key.strip()] = value.strip().strip('"').strip("'")
    password = values.get("DATAFORGE_W8_DB_PASSWORD") or values.get("POSTGRES_PASSWORD")
    if not password:
        raise RuntimeError("Week 8 env file has no database password")
    return {
        "user": values.get("POSTGRES_USER", "dataforge_w8"),
        "password": password,
        "dbname": values.get("POSTGRES_DB", "dataforge_operational"),
    }


def _produce_orders(
    *,
    order_prefix: str,
    target_rate: int,
    batch_size: int,
    end_monotonic: float,
    start_monotonic: float,
    db: Mapping[str, str],
    host: str,
    port: int,
    result: dict[str, Any],
) -> None:
    import psycopg

    insert_sql = """
        INSERT INTO dataforge_operational.orders
            (order_id, customer_id, order_date, province_id, status, order_net_amount)
        VALUES (%s, %s, %s, %s, %s, %s)
    """
    sequence = 0
    try:
        with psycopg.connect(
            host=host,
            port=port,
            user=db["user"],
            password=db["password"],
            dbname=db["dbname"],
            connect_timeout=10,
            application_name="dataforge_m72_latency_probe",
        ) as connection:
            while True:
                now = time.monotonic()
                if now >= end_monotonic:
                    break
                target_time = start_monotonic + (sequence / target_rate)
                if now < target_time:
                    time.sleep(min(target_time - now, end_monotonic - now))
                    continue
                remaining = max(1, int((end_monotonic - now) * target_rate))
                size = min(batch_size, remaining)
                rows = [
                    (
                        f"{order_prefix}-{sequence + offset:09d}",
                        f"latency-customer-{(sequence + offset) % 1000:04d}",
                        date(2026, 1, 1),
                        f"latency-province-{(sequence + offset) % 8}",
                        "latency_probe",
                        "1.00",
                    )
                    for offset in range(size)
                ]
                with connection.cursor() as cursor:
                    cursor.executemany(insert_sql, rows)
                connection.commit()
                sequence += size
        result["inserted_rows"] = sequence
    except Exception as exc:
        result["error"] = f"{type(exc).__name__}: {exc}"


def _make_consumer(brokers: str, topic: str):
    from kafka import KafkaConsumer, TopicPartition

    consumer = KafkaConsumer(
        bootstrap_servers=[brokers],
        enable_auto_commit=False,
        request_timeout_ms=10000,
        api_version_auto_timeout_ms=10000,
    )
    partitions = consumer.partitions_for_topic(topic)
    if not partitions:
        consumer.close()
        raise RuntimeError(f"Kafka topic has no partitions: {topic}")
    topic_partitions = [TopicPartition(topic, int(partition)) for partition in sorted(partitions)]
    return consumer, topic_partitions


def run_benchmark(
    *,
    run_id: str,
    order_prefix: str,
    target_rate: int,
    warmup_seconds: int,
    measurement_seconds: int,
    batch_size: int,
    visibility_file: Path,
    receipt_path: Path,
    samples_path: Path,
    lag_path: Path,
    env_file: Path = DEFAULT_ENV_FILE,
    db_host: str = "localhost",
    db_port: int = 55433,
    brokers: str = "localhost:19093",
    topic: str = DEFAULT_TOPIC,
    status_url: str = "http://localhost:17079",
    poll_seconds: float = 1.0,
    drain_timeout_seconds: int = 300,
) -> dict[str, Any]:
    """Generate CDC writes, observe Delta commits, and collect Kafka source lag."""
    if not _SAFE_RUN_ID.fullmatch(run_id):
        raise ValueError("run ID must contain only letters, digits, underscores, and hyphens")
    if not order_prefix or target_rate <= 0 or batch_size <= 0:
        raise ValueError("order prefix, target rate, and batch size must be positive")
    if warmup_seconds < 0 or measurement_seconds < 1 or poll_seconds <= 0:
        raise ValueError("invalid warm-up, measurement, or poll duration")
    if visibility_file.exists():
        raise FileExistsError(f"refusing to append to prior latency samples: {visibility_file}")

    db = _load_local_database_env(env_file)
    consumer, topic_partitions = _make_consumer(brokers, topic)
    broker_partition_count = len(topic_partitions)
    started_wall_ms = int(time.time() * 1000)
    started_monotonic = time.monotonic()
    total_seconds = warmup_seconds + measurement_seconds
    end_monotonic = started_monotonic + total_seconds
    measurement_start_ms = started_wall_ms + warmup_seconds * 1000
    measurement_end_ms = measurement_start_ms + measurement_seconds * 1000
    producer_result: dict[str, Any] = {}
    producer = threading.Thread(
        target=_produce_orders,
        kwargs={
            "order_prefix": order_prefix,
            "target_rate": target_rate,
            "batch_size": batch_size,
            "end_monotonic": end_monotonic,
            "start_monotonic": started_monotonic,
            "db": db,
            "host": db_host,
            "port": db_port,
            "result": producer_result,
        },
        daemon=True,
        name=f"latency-producer-{run_id}",
    )
    lag_samples: list[dict[str, Any]] = []
    drain_deadline = end_monotonic + drain_timeout_seconds
    zero_lag_streak = 0
    drained = False
    producer.start()
    try:
        while time.monotonic() < drain_deadline:
            now_mono = time.monotonic()
            now_ms = int(time.time() * 1000)
            try:
                response = requests.get(f"{status_url.rstrip('/')}/progress/silver", timeout=5)
                response.raise_for_status()
                progress = response.json()
                broker_offsets = consumer.end_offsets(topic_partitions)
                broker_by_partition = {
                    int(partition.partition): int(offset)
                    for partition, offset in broker_offsets.items()
                }
                lag = calculate_consumer_lag(
                    progress,
                    topic=topic,
                    broker_end_offsets=broker_by_partition,
                )
                if lag:
                    lag_samples.append({"timestamp_ms": now_ms, "partition_lag": lag})
                    if producer_result.get("inserted_rows") is not None and sum(lag.values()) == 0:
                        zero_lag_streak += 1
                    else:
                        zero_lag_streak = 0
            except (requests.RequestException, ValueError, KeyError, TypeError):
                zero_lag_streak = 0

            if now_mono >= end_monotonic and not producer.is_alive() and zero_lag_streak >= 3:
                drained = True
                break
            if now_mono >= drain_deadline:
                break
            time.sleep(poll_seconds)
        producer.join(timeout=5)
        if producer.is_alive():
            raise TimeoutError(
                "latency workload producer did not stop after its measurement window"
            )
    finally:
        consumer.close()

    if "error" in producer_result:
        raise RuntimeError(f"latency workload failed: {producer_result['error']}")
    if "inserted_rows" not in producer_result:
        raise RuntimeError("latency workload ended without an insert count")
    if not drained:
        raise TimeoutError("Spark did not catch up to Kafka offsets before the drain timeout")

    samples = _read_json_lines(visibility_file)
    inserted_rows = int(producer_result["inserted_rows"])
    if len(samples) != inserted_rows:
        raise RuntimeError(
            f"Delta recorded {len(samples)} benchmark rows but PostgreSQL committed {inserted_rows}"
        )
    latency = summarize_latency_samples(
        samples, start_ms=measurement_start_ms, end_ms=measurement_end_ms
    )
    measured_lag = [
        sample
        for sample in lag_samples
        if measurement_start_ms <= int(sample["timestamp_ms"]) < measurement_end_ms
    ]
    lag_summary = summarize_lag_samples(measured_lag)
    receipt_path.parent.mkdir(parents=True, exist_ok=True)
    samples_path.parent.mkdir(parents=True, exist_ok=True)
    lag_path.parent.mkdir(parents=True, exist_ok=True)
    with gzip.open(samples_path, "wt", encoding="utf-8") as output:
        for sample in samples:
            output.write(json.dumps(sample, sort_keys=True, separators=(",", ":")) + "\n")
    lag_path.write_text(json.dumps(lag_samples, sort_keys=True, indent=2) + "\n", encoding="utf-8")
    settings = {
        "max_offsets_per_trigger": int(
            os.environ.get("DATAFORGE_W8_MAX_OFFSETS_PER_TRIGGER", "1000")
        ),
        "trigger_interval": os.environ.get("DATAFORGE_W8_TRIGGER_INTERVAL", "1 second"),
        "watermark_duration": os.environ.get("DATAFORGE_W8_WATERMARK_DURATION", "10 minutes"),
        "order_topic_partition_target": int(
            os.environ.get("DATAFORGE_W8_ORDER_TOPIC_PARTITIONS", "3")
        ),
    }
    receipt = {
        "schema_version": 1,
        "run_id": run_id,
        "workload": {
            "target_events_per_second": target_rate,
            "warmup_seconds": warmup_seconds,
            "measurement_seconds": measurement_seconds,
            "batch_size": batch_size,
            "inserted_rows": inserted_rows,
        },
        "stream_settings": settings,
        "topic_partition_count": broker_partition_count,
        "measurement_window_utc_ms": {
            "start_inclusive": measurement_start_ms,
            "end_exclusive": measurement_end_ms,
        },
        "latency": latency,
        "consumer_lag": lag_summary,
        "raw_samples": samples_path.as_posix(),
        "lag_samples": lag_path.as_posix(),
        "poll_interval_seconds": poll_seconds,
        "visibility_timestamp_source": "latest Delta Silver MERGE history timestamp",
        "commit_timestamp_source": "Debezium source.ts_ms preserved as source_ts_ms",
    }
    receipt_path.write_text(json.dumps(receipt, sort_keys=True, indent=2) + "\n", encoding="utf-8")
    return receipt


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="command", required=True)
    smoke = subparsers.add_parser("smoke", help="summarize a local JSON latency sample file")
    smoke.add_argument("samples", type=Path)
    smoke.add_argument("--start-ms", type=int, required=True)
    smoke.add_argument("--end-ms", type=int, required=True)
    run = subparsers.add_parser("run", help="run a live Postgres-to-Delta latency workload")
    run.add_argument("--run-id", required=True)
    run.add_argument("--order-prefix", required=True)
    run.add_argument("--target-rate", type=int, required=True)
    run.add_argument("--warmup-seconds", type=int, default=60)
    run.add_argument("--measurement-seconds", type=int, default=300)
    run.add_argument("--batch-size", type=int)
    run.add_argument("--visibility-file", type=Path, required=True)
    run.add_argument("--receipt", type=Path, required=True)
    run.add_argument("--samples", type=Path, required=True)
    run.add_argument("--lag-samples", type=Path, required=True)
    run.add_argument("--env-file", type=Path, default=DEFAULT_ENV_FILE)
    run.add_argument("--db-host", default="localhost")
    run.add_argument("--db-port", type=int, default=55433)
    run.add_argument("--brokers", default="localhost:19093")
    run.add_argument("--topic", default=DEFAULT_TOPIC)
    run.add_argument("--status-url", default="http://localhost:17079")
    run.add_argument("--poll-seconds", type=float, default=1.0)
    args = parser.parse_args(argv)
    if args.command == "smoke":
        samples = _read_json_lines(args.samples)
        print(
            json.dumps(
                summarize_latency_samples(samples, start_ms=args.start_ms, end_ms=args.end_ms),
                sort_keys=True,
            )
        )
        return 0
    batch_size = args.batch_size or max(1, args.target_rate // 2)
    receipt = run_benchmark(
        run_id=args.run_id,
        order_prefix=args.order_prefix,
        target_rate=args.target_rate,
        warmup_seconds=args.warmup_seconds,
        measurement_seconds=args.measurement_seconds,
        batch_size=batch_size,
        visibility_file=args.visibility_file,
        receipt_path=args.receipt,
        samples_path=args.samples,
        lag_path=args.lag_samples,
        env_file=args.env_file,
        db_host=args.db_host,
        db_port=args.db_port,
        brokers=args.brokers,
        topic=args.topic,
        status_url=args.status_url,
        poll_seconds=args.poll_seconds,
    )
    print(json.dumps(receipt, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
