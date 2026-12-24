#!/usr/bin/env python3
"""Scale benchmark harness for the unified Delta/BigLake streaming CDC lakehouse.

Subcommands:
- `run-load`: executes on the VM host; paces PostgreSQL `orders` transactions
  (70% insert / 20% update / 10% delete) at a target rate, tracks commit
  timestamps, and polls Kafka end-offsets to measure capture and consumer lag.
- `measure-spark`: executes inside the Spark runner container; drains available
  Kafka offsets into Delta on GCS, computes commit-to-visible p50/p95/p99
  latency, inspects Delta file counts/bytes (optionally running `OPTIMIZE`),
  and produces a transparent unit-economics breakdown.
"""

from __future__ import annotations

import argparse
import dataclasses
import json
import math
import os
import random
import sys
import time
from collections.abc import Iterable, Mapping
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT / "src") not in sys.path:
    sys.path.insert(0, str(REPO_ROOT / "src"))

DEFAULT_ENV_FILE = REPO_ROOT / "deploy" / "lakehouse" / ".env"
DEFAULT_ORDERS_TOPIC = "dataforge.dataforge_operational.orders"
DEFAULT_BROKERS = "127.0.0.1:19093"

DEFAULT_VM_HOURLY_USD = 0.134  # e2-standard-4 on-demand baseline (us-central1)
DEFAULT_GCS_MONTHLY_USD_PER_GB = 0.020  # GCS Standard storage (us-central1)
DEFAULT_BQ_USD_PER_TB = 6.25  # BigQuery on-demand analysis pricing
DAYS_PER_MONTH = 30.0
SECONDS_PER_DAY = 86_400.0
BYTES_PER_GIB = float(1024**3)

CUSTOMER_POOL = ("lakehouse-customer-seed-001", "lakehouse-customer-seed-002")
PROVINCE_IDS = tuple(f"province-{index:02d}" for index in range(1, 9))
ORDER_STATUSES = ("created", "paid", "packed", "shipped", "delivered")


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
        raise RuntimeError(
            "Database password not found in DATAFORGE_LAKEHOUSE_DB_PASSWORD, "
            f"POSTGRES_PASSWORD, or {env_file}"
        )
    return password


def percentile_nearest_rank(values: Iterable[float], percentile: float) -> float:
    """Return the deterministic nearest-rank percentile for a non-empty sample."""
    ordered = sorted(float(value) for value in values)
    if not ordered:
        raise ValueError("percentile requires at least one value")
    if not 0.0 < percentile <= 1.0:
        raise ValueError("percentile must be in (0, 1]")
    rank = max(1, math.ceil(percentile * len(ordered)))
    return ordered[rank - 1]


def summarize_commit_to_visible_ms(latencies_ms: Iterable[float]) -> dict[str, Any]:
    """Summarize commit-to-visible latencies in milliseconds via nearest-rank percentiles."""
    values = [float(value) for value in latencies_ms]
    if not values:
        raise ValueError("latency summary requires at least one sample")
    if any(value < 0.0 for value in values):
        raise ValueError("commit-to-visible latency must be non-negative")
    return {
        "sample_count": len(values),
        "min": min(values),
        "p50": percentile_nearest_rank(values, 0.50),
        "p95": percentile_nearest_rank(values, 0.95),
        "p99": percentile_nearest_rank(values, 0.99),
        "max": max(values),
        "mean": sum(values) / len(values),
        "method": "nearest-rank",
    }


def compute_commit_to_visible_latencies(
    source_ts_by_order: Mapping[str, int | None],
    visible_ts_ms: int,
    *,
    commit_ts_by_order: Mapping[str, int] | None = None,
) -> tuple[list[float], int]:
    """Compute per-order commit-to-visible latencies (ms) and count any negative clock skew.

    Prefers Debezium `source_ts_ms` on each Silver row and falls back to the
    load-generator commit timestamp map when `source_ts_ms` is absent.
    """
    latencies: list[float] = []
    negative_skew_count = 0
    fallback = commit_ts_by_order or {}
    for order_id, source_ts in source_ts_by_order.items():
        commit_ms = source_ts if source_ts is not None else fallback.get(order_id)
        if commit_ms is None:
            continue
        delta = int(visible_ts_ms) - int(commit_ms)
        if delta < 0:
            negative_skew_count += 1
            delta = 0
        latencies.append(float(delta))
    return latencies, negative_skew_count


def compute_file_compaction_delta(
    *,
    files_before: int,
    size_bytes_before: int,
    files_after: int,
    size_bytes_after: int,
) -> dict[str, Any]:
    """Summarize Delta file count and byte size changes across an OPTIMIZE pass."""
    if min(files_before, size_bytes_before, files_after, size_bytes_after) < 0:
        raise ValueError("file counts and byte sizes must be non-negative")
    reduction_pct = (
        0.0
        if files_before == 0
        else round(((files_before - files_after) / files_before) * 100.0, 2)
    )
    avg_before = 0.0 if files_before == 0 else size_bytes_before / files_before
    avg_after = 0.0 if files_after == 0 else size_bytes_after / files_after
    return {
        "files_before": int(files_before),
        "files_after": int(files_after),
        "size_bytes_before": int(size_bytes_before),
        "size_bytes_after": int(size_bytes_after),
        "file_reduction_pct": reduction_pct,
        "avg_file_size_bytes_before": round(avg_before, 2),
        "avg_file_size_bytes_after": round(avg_after, 2),
    }


def select_batch_size(target_rate: float, explicit_batch_size: int | None = None) -> int:
    """Choose a transaction batch size so high target rates are not capped by per-tx RTT."""
    if target_rate <= 0.0:
        raise ValueError("target_rate must be positive")
    if explicit_batch_size is not None:
        if explicit_batch_size <= 0:
            raise ValueError("batch_size must be a positive integer")
        return explicit_batch_size
    if target_rate < 50.0:
        return 1
    # Target ~10 commits/sec at high throughput while capping batch size at 50 ops.
    return min(50, max(5, int(round(target_rate / 10.0))))


def estimate_unit_economics(
    vm_hourly_usd: float = DEFAULT_VM_HOURLY_USD,
    achieved_eps: float = 1.0,
    drain_duty_cycle_fraction: float = 1.0,
    gcs_gb_per_day: float = 0.0,
    bq_scan_tb_per_day: float = 0.0,
    *,
    gcs_monthly_usd_per_gb: float = DEFAULT_GCS_MONTHLY_USD_PER_GB,
    bq_usd_per_tb: float = DEFAULT_BQ_USD_PER_TB,
    disk_hourly_usd: float = 0.0,
) -> dict[str, Any]:
    """Compute transparent daily and per-1M-event cloud lakehouse unit economics.

    `events_per_day` models a sustained workload at `achieved_eps` over 24 hours,
    while `drain_duty_cycle_fraction` scales the ephemeral Spark VM hours needed
    per day (e.g., `1.0` for continuous 24h compute vs `< 1.0` for `availableNow`
    periodic drains).
    """
    if vm_hourly_usd < 0.0 or disk_hourly_usd < 0.0:
        raise ValueError("hourly compute rates must be non-negative")
    if achieved_eps <= 0.0:
        raise ValueError("achieved_eps must be positive")
    if not 0.0 < drain_duty_cycle_fraction <= 1.0:
        raise ValueError("drain_duty_cycle_fraction must be in (0, 1]")
    if gcs_gb_per_day < 0.0 or gcs_monthly_usd_per_gb < 0.0:
        raise ValueError("GCS volume and pricing must be non-negative")
    if bq_scan_tb_per_day < 0.0 or bq_usd_per_tb < 0.0:
        raise ValueError("BigQuery scan volume and pricing must be non-negative")

    vm_hours_per_day = 24.0 * drain_duty_cycle_fraction
    compute_cost_per_day = vm_hours_per_day * (vm_hourly_usd + disk_hourly_usd)
    gcs_cost_per_day = (gcs_gb_per_day * gcs_monthly_usd_per_gb) / DAYS_PER_MONTH
    bq_cost_per_day = bq_scan_tb_per_day * bq_usd_per_tb
    cost_per_day = compute_cost_per_day + gcs_cost_per_day + bq_cost_per_day

    events_per_day = achieved_eps * SECONDS_PER_DAY
    cost_per_million_events = cost_per_day / (events_per_day / 1_000_000.0)

    return {
        "inputs": {
            "vm_hourly_usd": vm_hourly_usd,
            "disk_hourly_usd": disk_hourly_usd,
            "achieved_eps": achieved_eps,
            "drain_duty_cycle_fraction": drain_duty_cycle_fraction,
            "gcs_gb_per_day": gcs_gb_per_day,
            "gcs_monthly_usd_per_gb": gcs_monthly_usd_per_gb,
            "bq_scan_tb_per_day": bq_scan_tb_per_day,
            "bq_usd_per_tb": bq_usd_per_tb,
        },
        "vm_hours_per_day": round(vm_hours_per_day, 6),
        "events_per_day": round(events_per_day, 2),
        "compute_cost_per_day_usd": round(compute_cost_per_day, 6),
        "gcs_cost_per_day_usd": round(gcs_cost_per_day, 6),
        "bq_cost_per_day_usd": round(bq_cost_per_day, 6),
        "cost_per_day_usd": round(cost_per_day, 6),
        "cost_per_million_events_usd": round(cost_per_million_events, 6),
    }


def _make_kafka_consumer(brokers: str, topic: str) -> tuple[Any, list[Any]]:
    from kafka import KafkaConsumer, TopicPartition

    consumer = KafkaConsumer(
        bootstrap_servers=[brokers],
        enable_auto_commit=False,
        request_timeout_ms=10_000,
        api_version_auto_timeout_ms=10_000,
    )
    partitions = consumer.partitions_for_topic(topic)
    if not partitions:
        consumer.close()
        raise RuntimeError(f"Kafka topic has no partitions: {topic}")
    topic_partitions = [TopicPartition(topic, int(partition)) for partition in sorted(partitions)]
    return consumer, topic_partitions


def _poll_end_offsets(consumer: Any, topic_partitions: list[Any]) -> dict[int, int]:
    offsets = consumer.end_offsets(topic_partitions)
    return {int(tp.partition): int(offset) for tp, offset in offsets.items()}


def _offset_delta_total(start_offsets: Mapping[int, int], current_offsets: Mapping[int, int]) -> int:
    return sum(
        max(0, int(current_offsets.get(partition, 0)) - int(start_offset))
        for partition, start_offset in start_offsets.items()
    )


def run_load_workload(args: argparse.Namespace) -> dict[str, Any]:
    """Pace Postgres orders transactions and measure Kafka CDC capture and lag."""
    if args.target_rate <= 0.0:
        raise ValueError("--target-rate must be positive")
    if args.duration_seconds < 1:
        raise ValueError("--duration-seconds must be at least 1")
    if args.kafka_poll_interval_seconds <= 0.0:
        raise ValueError("--kafka-poll-interval-seconds must be positive")
    if args.debezium_settle_seconds < 0.0:
        raise ValueError("--debezium-settle-seconds must be non-negative")

    order_prefix = args.order_prefix or f"bench-{args.label}"
    batch_size = select_batch_size(args.target_rate, args.batch_size)

    import psycopg

    password = _resolve_db_password(args.env_file)
    rng = random.Random(args.seed)

    insert_sql = """
        INSERT INTO dataforge_operational.orders
            (order_id, customer_id, order_date, province_id,
             status, order_net_amount, event_time)
        VALUES (%s, %s, %s, %s, %s, %s, clock_timestamp())
        ON CONFLICT (order_id) DO UPDATE
        SET status = EXCLUDED.status,
            order_net_amount = EXCLUDED.order_net_amount,
            event_time = clock_timestamp()
    """
    update_sql = """
        UPDATE dataforge_operational.orders
        SET status = %s,
            order_net_amount = %s,
            event_time = clock_timestamp()
        WHERE order_id = %s
    """
    delete_sql = "DELETE FROM dataforge_operational.orders WHERE order_id = %s"

    consumer, topic_partitions = _make_kafka_consumer(args.brokers, args.orders_topic)
    surviving_orders: list[str] = []
    commit_timestamps_ms: dict[str, int] = {}
    offset_samples: list[dict[str, Any]] = []
    inserted_orders = 0
    updated_orders = 0
    deleted_orders = 0
    events_committed = 0
    transactions_committed = 0
    insert_seq = 0
    max_consumer_lag_messages = 0
    max_capture_lag_messages = 0

    try:
        start_offsets = _poll_end_offsets(consumer, topic_partitions)
        started_at_utc = _utc_now_iso()
        started_epoch_ms = int(time.time() * 1000)
        start_mono = time.monotonic()
        end_mono = start_mono + float(args.duration_seconds)
        next_poll_mono = start_mono + float(args.kafka_poll_interval_seconds)

        with psycopg.connect(
            host=args.pg_host,
            port=args.pg_port,
            user=args.pg_user,
            password=password,
            dbname=args.pg_dbname,
            connect_timeout=10,
            application_name=f"dataforge_lakehouse_bench_{args.label}",
        ) as connection:
            while True:
                now_mono = time.monotonic()
                if now_mono >= end_mono:
                    break

                target_time = start_mono + (events_committed / args.target_rate)
                if now_mono < target_time:
                    sleep_seconds = min(target_time - now_mono, end_mono - now_mono, 0.25)
                    if sleep_seconds > 0.0:
                        time.sleep(sleep_seconds)
                    continue

                remaining_budget = max(1, int(math.ceil((end_mono - now_mono) * args.target_rate)))
                current_batch = min(batch_size, remaining_budget)

                batch_inserts: list[tuple[Any, ...]] = []
                batch_updates: list[tuple[Any, ...]] = []
                batch_deletes: list[tuple[str]] = []
                touched_order_ids: list[str] = []

                for _ in range(current_batch):
                    roll = rng.random()
                    if not surviving_orders or roll < 0.70:
                        insert_seq += 1
                        order_id = f"{order_prefix}-{args.seed}-{insert_seq:07d}"
                        customer_id = rng.choice(CUSTOMER_POOL)
                        order_date = date.today() - timedelta(days=rng.randint(0, 6))
                        province_id = rng.choice(PROVINCE_IDS)
                        status = rng.choice(ORDER_STATUSES[:3])
                        amount = Decimal(rng.randint(5000, 250000)) / Decimal("100")
                        batch_inserts.append(
                            (order_id, customer_id, order_date, province_id, status, amount)
                        )
                        surviving_orders.append(order_id)
                        touched_order_ids.append(order_id)
                        inserted_orders += 1
                    elif roll < 0.90:
                        target_order = rng.choice(surviving_orders)
                        new_status = rng.choice(ORDER_STATUSES[1:])
                        new_amount = Decimal(rng.randint(5000, 300000)) / Decimal("100")
                        batch_updates.append((new_status, new_amount, target_order))
                        touched_order_ids.append(target_order)
                        updated_orders += 1
                    else:
                        target_order = surviving_orders.pop(rng.randrange(len(surviving_orders)))
                        batch_deletes.append((target_order,))
                        touched_order_ids.append(target_order)
                        deleted_orders += 1

                # Execute inserts before updates before deletes inside one transaction so
                # same-batch mutations on a newly inserted order remain referentially valid.
                with connection.cursor() as cursor:
                    if batch_inserts:
                        cursor.executemany(insert_sql, batch_inserts)
                    if batch_updates:
                        cursor.executemany(update_sql, batch_updates)
                    if batch_deletes:
                        cursor.executemany(delete_sql, batch_deletes)
                connection.commit()

                commit_ms = int(time.time() * 1000)
                transactions_committed += 1
                events_committed += current_batch
                for oid in touched_order_ids:
                    if oid in commit_timestamps_ms or len(commit_timestamps_ms) < args.max_recorded_timestamps:
                        commit_timestamps_ms[oid] = commit_ms

                now_after = time.monotonic()
                if now_after >= next_poll_mono:
                    current_offsets = _poll_end_offsets(consumer, topic_partitions)
                    captured = _offset_delta_total(start_offsets, current_offsets)
                    capture_lag = max(0, events_committed - captured)
                    max_consumer_lag_messages = max(max_consumer_lag_messages, captured)
                    max_capture_lag_messages = max(max_capture_lag_messages, capture_lag)
                    offset_samples.append(
                        {
                            "timestamp_ms": int(time.time() * 1000),
                            "events_committed": events_committed,
                            "kafka_events_captured": captured,
                            "consumer_lag_messages": captured,
                            "capture_lag_messages": capture_lag,
                        }
                    )
                    next_poll_mono = now_after + float(args.kafka_poll_interval_seconds)

        elapsed_seconds = max(0.001, time.monotonic() - start_mono)
        ended_at_utc = _utc_now_iso()
        ended_epoch_ms = int(time.time() * 1000)

        # Allow Debezium a brief settle window to flush tail WAL commits into Kafka.
        end_offsets = _poll_end_offsets(consumer, topic_partitions)
        settle_deadline = time.monotonic() + float(args.debezium_settle_seconds)
        stable_polls = 0
        while time.monotonic() < settle_deadline:
            captured = _offset_delta_total(start_offsets, end_offsets)
            if captured >= events_committed and stable_polls >= 1:
                break
            time.sleep(0.5)
            polled = _poll_end_offsets(consumer, topic_partitions)
            if polled == end_offsets:
                stable_polls += 1
            else:
                stable_polls = 0
                end_offsets = polled

        kafka_events_captured = _offset_delta_total(start_offsets, end_offsets)
        final_capture_lag = max(0, events_committed - kafka_events_captured)
        max_consumer_lag_messages = max(max_consumer_lag_messages, kafka_events_captured)
        max_capture_lag_messages = max(max_capture_lag_messages, final_capture_lag)
    finally:
        consumer.close()

    achieved_eps = events_committed / elapsed_seconds
    return {
        "schema_version": 1,
        "command": "run-load",
        "label": args.label,
        "order_prefix": order_prefix,
        "seed": int(args.seed),
        "target_rate_eps": float(args.target_rate),
        "duration_seconds": int(args.duration_seconds),
        "batch_size": int(batch_size),
        "started_at_utc": started_at_utc,
        "ended_at_utc": ended_at_utc,
        "started_epoch_ms": started_epoch_ms,
        "ended_epoch_ms": ended_epoch_ms,
        "elapsed_seconds": round(elapsed_seconds, 3),
        "events_committed": int(events_committed),
        "inserted_orders": int(inserted_orders),
        "updated_orders": int(updated_orders),
        "deleted_orders": int(deleted_orders),
        "transactions_committed": int(transactions_committed),
        "achieved_events_per_second": round(achieved_eps, 3),
        "orders_topic": args.orders_topic,
        "kafka_start_offsets": {str(p): int(off) for p, off in sorted(start_offsets.items())},
        "kafka_end_offsets": {str(p): int(off) for p, off in sorted(end_offsets.items())},
        "kafka_events_captured": int(kafka_events_captured),
        "max_consumer_lag_messages": int(max_consumer_lag_messages),
        "max_capture_lag_messages": int(max_capture_lag_messages),
        "kafka_offset_samples": offset_samples,
        "commit_timestamps_ms_recorded": len(commit_timestamps_ms),
        "commit_timestamps_ms": commit_timestamps_ms,
    }


def _describe_delta_detail(spark: Any, delta_path: str) -> dict[str, int]:
    if "`" in delta_path:
        raise ValueError(f"Unsafe Delta path for SQL interpolation: {delta_path!r}")
    row = spark.sql(f"DESCRIBE DETAIL delta.`{delta_path}`").first()
    if row is None:
        raise RuntimeError(f"DESCRIBE DETAIL returned no row for {delta_path}")
    return {
        "num_files": int(row["numFiles"]),
        "size_bytes": int(row["sizeInBytes"]),
    }


def _describe_delta_history(spark: Any, delta_path: str) -> list[dict[str, Any]]:
    if "`" in delta_path:
        raise ValueError(f"Unsafe Delta path for SQL interpolation: {delta_path!r}")
    rows = spark.sql(f"DESCRIBE HISTORY delta.`{delta_path}`").collect()
    history: list[dict[str, Any]] = []
    for row in rows:
        ts = row["timestamp"]
        if ts is None:
            ts_ms = None
        else:
            if ts.tzinfo is None:
                ts = ts.replace(tzinfo=timezone.utc)
            ts_ms = int(ts.timestamp() * 1000)
        history.append(
            {
                "version": int(row["version"]),
                "operation": str(row["operation"] or ""),
                "timestamp_ms": ts_ms,
            }
        )
    history.sort(key=lambda item: item["version"])
    return history


def run_measure_spark(args: argparse.Namespace) -> dict[str, Any]:
    """Drain CDC in Spark, measure latency & Delta files, optionally OPTIMIZE, and cost."""
    if args.max_offsets_per_trigger is not None and args.max_offsets_per_trigger <= 0:
        raise ValueError("--max-offsets-per-trigger must be a positive integer")
    if args.vm_hourly_usd < 0.0:
        raise ValueError("--vm-hourly-usd must be non-negative")
    if args.bq_scan_tb_per_day < 0.0:
        raise ValueError("--bq-scan-tb-per-day must be non-negative")

    if not args.load_receipt.is_file():
        raise FileNotFoundError(f"Load receipt not found: {args.load_receipt}")
    load_receipt = json.loads(args.load_receipt.read_text(encoding="utf-8"))
    label = str(load_receipt.get("label", "unknown"))
    order_prefix = str(load_receipt.get("order_prefix") or "")
    if not order_prefix:
        raise ValueError("load receipt is missing a non-empty order_prefix")

    from delta.tables import DeltaTable
    from pyspark.sql import functions as F

    from dataforge.lakehouse.config import LakehouseConfig
    from dataforge.lakehouse.stream import build_spark, run_once

    raw_commit_map = load_receipt.get("commit_timestamps_ms") or {}
    commit_ts_by_order: dict[str, int] = {
        str(order_id): int(ts_ms) for order_id, ts_ms in raw_commit_map.items()
    }

    config = LakehouseConfig.from_env()
    overrides: dict[str, Any] = {}
    if args.bucket:
        overrides["bucket"] = args.bucket.strip()
    if args.max_offsets_per_trigger is not None:
        overrides["max_offsets_per_trigger"] = int(args.max_offsets_per_trigger)
    if overrides:
        config = dataclasses.replace(config, **overrides)

    spark = build_spark(config)
    try:
        pre_drain_version = -1
        if DeltaTable.isDeltaTable(spark, config.silver_orders_path):
            pre_history = _describe_delta_history(spark, config.silver_orders_path)
            if pre_history:
                pre_drain_version = pre_history[-1]["version"]

        drain_result: dict[str, Any] | None = None
        spark_drain_seconds = 0.0
        if not args.skip_drain:
            drain_start = time.monotonic()
            drain_result = run_once(spark, config)
            spark_drain_seconds = time.monotonic() - drain_start

        if not DeltaTable.isDeltaTable(spark, config.silver_orders_path):
            raise RuntimeError(f"Silver Delta table does not exist: {config.silver_orders_path}")

        post_history = _describe_delta_history(spark, config.silver_orders_path)
        drain_commits = [
            entry
            for entry in post_history
            if entry["version"] > pre_drain_version and entry["timestamp_ms"] is not None
        ]
        merge_commits = [
            entry for entry in drain_commits if entry["operation"].upper() in {"MERGE", "WRITE"}
        ]
        visibility_entry = (
            merge_commits[-1]
            if merge_commits
            else (drain_commits[-1] if drain_commits else post_history[-1])
        )
        if visibility_entry["timestamp_ms"] is None:
            raise RuntimeError("Silver Delta history entry has no commit timestamp")
        visible_ts_ms = int(visibility_entry["timestamp_ms"])

        silver_df = spark.read.format("delta").load(config.silver_orders_path)
        matched_rows = (
            silver_df.filter(F.col("order_id").startswith(order_prefix))
            .select(
                F.col("order_id").cast("string").alias("order_id"),
                F.col("source_ts_ms").cast("long").alias("source_ts_ms"),
                F.col("is_deleted").cast("boolean").alias("is_deleted"),
            )
            .collect()
        )
        source_ts_by_order: dict[str, int | None] = {
            str(row["order_id"]): (
                int(row["source_ts_ms"]) if row["source_ts_ms"] is not None else None
            )
            for row in matched_rows
        }
        soft_deleted_rows = sum(1 for row in matched_rows if bool(row["is_deleted"]))
        active_rows = len(matched_rows) - soft_deleted_rows

        latencies_ms, negative_skew_count = compute_commit_to_visible_latencies(
            source_ts_by_order,
            visible_ts_ms,
            commit_ts_by_order=commit_ts_by_order,
        )
        commit_to_visible_summary = summarize_commit_to_visible_ms(latencies_ms)

        client_latencies_ms: list[float] = []
        client_skew_count = 0
        if commit_ts_by_order:
            matched_client_map = {
                oid: commit_ts_by_order[oid]
                for oid in source_ts_by_order
                if oid in commit_ts_by_order
            }
            if matched_client_map:
                client_latencies_ms, client_skew_count = compute_commit_to_visible_latencies(
                    matched_client_map, visible_ts_ms
                )
        client_latency_summary = (
            summarize_commit_to_visible_ms(client_latencies_ms) if client_latencies_ms else None
        )

        silver_detail_before = _describe_delta_detail(spark, config.silver_orders_path)
        bronze_detail = (
            _describe_delta_detail(spark, config.bronze_orders_path)
            if DeltaTable.isDeltaTable(spark, config.bronze_orders_path)
            else None
        )

        optimize_report: dict[str, Any] | None = None
        if args.run_optimize:
            if "`" in config.silver_orders_path:
                raise ValueError(f"Unsafe Delta path: {config.silver_orders_path!r}")
            opt_start = time.monotonic()
            spark.sql(f"OPTIMIZE delta.`{config.silver_orders_path}`").collect()
            optimize_seconds = time.monotonic() - opt_start
            silver_detail_after = _describe_delta_detail(spark, config.silver_orders_path)
            compaction_delta = compute_file_compaction_delta(
                files_before=silver_detail_before["num_files"],
                size_bytes_before=silver_detail_before["size_bytes"],
                files_after=silver_detail_after["num_files"],
                size_bytes_after=silver_detail_after["size_bytes"],
            )
            optimize_report = {
                **compaction_delta,
                "optimize_seconds": round(optimize_seconds, 3),
            }
    finally:
        spark.stop()

    achieved_eps = float(load_receipt.get("achieved_events_per_second") or 0.0)
    elapsed_seconds = max(1.0, float(load_receipt.get("elapsed_seconds") or 1.0))
    total_table_bytes = silver_detail_before["size_bytes"] + (
        bronze_detail["size_bytes"] if bronze_detail is not None else 0
    )
    projected_gcs_gb_per_day = (total_table_bytes / BYTES_PER_GIB) * (
        SECONDS_PER_DAY / elapsed_seconds
    )

    unit_economics: dict[str, Any] | None = None
    if achieved_eps > 0.0:
        duty_cycle = (
            min(1.0, max(0.001, spark_drain_seconds / elapsed_seconds))
            if spark_drain_seconds > 0.0
            else 1.0
        )
        unit_economics = {
            "available_now_profile": estimate_unit_economics(
                vm_hourly_usd=args.vm_hourly_usd,
                achieved_eps=achieved_eps,
                drain_duty_cycle_fraction=duty_cycle,
                gcs_gb_per_day=projected_gcs_gb_per_day,
                bq_scan_tb_per_day=args.bq_scan_tb_per_day,
            ),
            "continuous_profile": estimate_unit_economics(
                vm_hourly_usd=args.vm_hourly_usd,
                achieved_eps=achieved_eps,
                drain_duty_cycle_fraction=1.0,
                gcs_gb_per_day=projected_gcs_gb_per_day,
                bq_scan_tb_per_day=args.bq_scan_tb_per_day,
            ),
        }

    return {
        "schema_version": 1,
        "command": "measure-spark",
        "measured_at_utc": _utc_now_iso(),
        "label": label,
        "order_prefix": order_prefix,
        "silver_orders_path": config.silver_orders_path,
        "bronze_orders_path": config.bronze_orders_path,
        "max_offsets_per_trigger": int(config.max_offsets_per_trigger),
        "spark_drain_seconds": round(spark_drain_seconds, 3),
        "drain_result": drain_result,
        "pre_drain_delta_version": pre_drain_version,
        "visible_delta_version": int(visibility_entry["version"]),
        "visible_commit_ts_ms": visible_ts_ms,
        "drain_commit_count": len(drain_commits),
        "matched_silver_rows": len(matched_rows),
        "active_silver_rows": active_rows,
        "soft_deleted_silver_rows": soft_deleted_rows,
        "load_summary": {
            "target_rate_eps": load_receipt.get("target_rate_eps"),
            "achieved_events_per_second": load_receipt.get("achieved_events_per_second"),
            "events_committed": load_receipt.get("events_committed"),
            "kafka_events_captured": load_receipt.get("kafka_events_captured"),
            "max_consumer_lag_messages": load_receipt.get("max_consumer_lag_messages"),
            "max_capture_lag_messages": load_receipt.get("max_capture_lag_messages"),
        },
        "commit_to_visible_ms": commit_to_visible_summary,
        "negative_skew_samples_clamped": negative_skew_count,
        "client_commit_to_visible_ms": client_latency_summary,
        "client_negative_skew_samples_clamped": client_skew_count,
        "silver_detail_before_optimize": silver_detail_before,
        "bronze_detail": bronze_detail,
        "optimize": optimize_report,
        "unit_economics": unit_economics,
    }


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="command", required=True)

    load_parser = subparsers.add_parser(
        "run-load",
        help="Pace Postgres orders transactions and poll Kafka end-offsets for CDC lag.",
    )
    load_parser.add_argument("--label", required=True, help="Benchmark tier label (e.g. 1x, 10x).")
    load_parser.add_argument(
        "--target-rate",
        type=float,
        required=True,
        help="Target operational events per second.",
    )
    load_parser.add_argument(
        "--duration-seconds",
        type=int,
        default=300,
        help="Measurement window duration in seconds (default: 300).",
    )
    load_parser.add_argument("--seed", type=int, default=42, help="Deterministic RNG seed.")
    load_parser.add_argument(
        "--order-prefix",
        default=None,
        help="Order ID prefix to isolate benchmark rows (defaults to bench-<label>).",
    )
    load_parser.add_argument(
        "--batch-size",
        type=int,
        default=None,
        help="Optional transactions batch size override (auto-batched when target-rate >= 50).",
    )
    load_parser.add_argument(
        "--pg-host",
        default=os.environ.get("DATAFORGE_LAKEHOUSE_PG_HOST", "127.0.0.1"),
    )
    load_parser.add_argument(
        "--pg-port",
        type=int,
        default=int(os.environ.get("DATAFORGE_LAKEHOUSE_PG_PORT", "55433")),
    )
    load_parser.add_argument(
        "--pg-user",
        default=os.environ.get("POSTGRES_USER", "dataforge_lakehouse"),
    )
    load_parser.add_argument(
        "--pg-dbname",
        default=os.environ.get("POSTGRES_DB", "dataforge_operational"),
    )
    load_parser.add_argument("--env-file", type=Path, default=DEFAULT_ENV_FILE)
    load_parser.add_argument("--brokers", default=DEFAULT_BROKERS)
    load_parser.add_argument("--orders-topic", default=DEFAULT_ORDERS_TOPIC)
    load_parser.add_argument("--kafka-poll-interval-seconds", type=float, default=2.0)
    load_parser.add_argument("--debezium-settle-seconds", type=float, default=10.0)
    load_parser.add_argument("--max-recorded-timestamps", type=int, default=50_000)
    load_parser.add_argument("--receipt", type=Path, default=None)

    spark_parser = subparsers.add_parser(
        "measure-spark",
        help="Drain CDC in Spark, compute latency percentiles, file stats, and unit economics.",
    )
    spark_parser.add_argument(
        "--load-receipt",
        type=Path,
        required=True,
        help="Path to the JSON receipt produced by `run-load`.",
    )
    spark_parser.add_argument(
        "--run-optimize",
        action="store_true",
        help="Run Delta OPTIMIZE on Silver orders and capture file count/bytes before and after.",
    )
    spark_parser.add_argument("--receipt", type=Path, default=None)
    spark_parser.add_argument("--bucket", default=None)
    spark_parser.add_argument("--max-offsets-per-trigger", type=int, default=None)
    spark_parser.add_argument(
        "--skip-drain",
        action="store_true",
        help="Inspect already-drained Delta tables without executing stream.run_once.",
    )
    spark_parser.add_argument(
        "--vm-hourly-usd",
        type=float,
        default=DEFAULT_VM_HOURLY_USD,
        help="Hourly VM cost in USD for unit-economics calculations (default: 0.134).",
    )
    spark_parser.add_argument(
        "--bq-scan-tb-per-day",
        type=float,
        default=0.0,
        help="Measured daily BigQuery scan volume in TB for unit-economics calculations.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    try:
        if args.command == "run-load":
            receipt = run_load_workload(args)
        else:
            receipt = run_measure_spark(args)
    except (ValueError, FileNotFoundError) as exc:
        print(f"benchmark argument error: {exc}", file=sys.stderr)
        return 2

    if args.receipt is not None:
        args.receipt.parent.mkdir(parents=True, exist_ok=True)
        args.receipt.write_text(
            json.dumps(receipt, sort_keys=True, indent=2) + "\n",
            encoding="utf-8",
        )
    print(json.dumps(receipt, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
