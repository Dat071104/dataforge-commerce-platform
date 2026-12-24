"""Customer CDC validation, quarantine, DLQ publication, and replay helpers."""

from __future__ import annotations

import base64
import hashlib
import json
from collections import defaultdict
from collections.abc import Mapping, Sequence
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

from dataforge.lakehouse.envelopes import decode_debezium_envelope
from dataforge.lakehouse.operations import OP_DELETE, OP_TOMBSTONE, OP_UPSERT
from dataforge.lakehouse.scd2 import apply_changes_spark

CUSTOMERS_TOPIC = "dataforge.dataforge_operational.customers"
CUSTOMERS_DLQ_TOPIC = "dataforge.dataforge_operational.customers.dlq"
DLQ_RATE_THRESHOLD = 0.01


def _as_bytes(value: Any) -> bytes | None:
    if value is None:
        return None
    if isinstance(value, memoryview):
        return value.tobytes()
    if isinstance(value, bytearray):
        return bytes(value)
    if isinstance(value, bytes):
        return value
    raise TypeError("Kafka key and value fields must be bytes or null")


def _utc_timestamp(value: Any) -> str:
    if isinstance(value, datetime):
        timestamp = value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value
    elif value is None:
        timestamp = datetime.now(timezone.utc)
    else:
        timestamp = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        if timestamp.tzinfo is None:
            timestamp = timestamp.replace(tzinfo=timezone.utc)
    return timestamp.astimezone(timezone.utc).isoformat()


def _quarantine_record(
    *,
    error_class: str,
    raw_key: bytes | None,
    raw_value: bytes | None,
    topic: str,
    partition: int,
    offset: int,
    record_timestamp: Any,
) -> dict[str, Any]:
    key_bytes = raw_key or b""
    value_bytes = raw_value or b""
    identity = f"{topic}:{partition}:{offset}".encode("utf-8")
    return {
        "message_id": hashlib.sha256(identity).hexdigest(),
        "error_class": error_class,
        "raw_key_b64": base64.b64encode(key_bytes).decode("ascii"),
        "raw_value_b64": base64.b64encode(value_bytes).decode("ascii"),
        "topic": topic,
        "partition": int(partition),
        "offset": int(offset),
        "timestamp": _utc_timestamp(record_timestamp),
        "quarantined_at": datetime.now(timezone.utc).isoformat(),
        "replayed_at": None,
        "replay_hash": None,
        "replay_applied": False,
    }


def decode_customer_record(
    raw_key: bytes | bytearray | memoryview | None,
    raw_value: bytes | bytearray | memoryview | None,
    *,
    topic: str,
    partition: int,
    offset: int,
    record_timestamp: Any,
) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
    """Decode one raw Kafka customer record into a change or quarantine row."""
    key_bytes = _as_bytes(raw_key)
    value_bytes = _as_bytes(raw_value)
    error_class: str | None = None
    key: Mapping[str, Any] | None = None
    envelope: Any = None

    if key_bytes is None:
        error_class = "NullKeyError"
    else:
        try:
            key_value = json.loads(key_bytes.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            error_class = "DeserializationError"
        else:
            if not isinstance(key_value, Mapping):
                error_class = "SchemaIncompatibleError"
            elif (
                not isinstance(key_value.get("customer_id"), str)
                or not key_value["customer_id"].strip()
            ):
                error_class = "SchemaIncompatibleError"
            else:
                key = key_value

    if error_class is None and value_bytes is not None:
        try:
            envelope = json.loads(value_bytes.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            error_class = "DeserializationError"
        else:
            if not isinstance(envelope, Mapping):
                error_class = "SchemaIncompatibleError"

    if error_class is None and key is not None:
        if value_bytes is None:
            return (
                {
                    "customer_id": str(key["customer_id"]),
                    "op": OP_TOMBSTONE,
                    "source_lsn": None,
                    "transaction_order": None,
                    "source_ts_ms": None,
                },
                None,
            )
        try:
            change = decode_debezium_envelope(envelope, key=key)
        except (TypeError, ValueError):
            error_class = "SchemaIncompatibleError"
        else:
            if (
                change.operation == OP_TOMBSTONE
                or change.source_lsn is None
                or change.transaction_order is None
                or change.source_ts_ms is None
            ):
                error_class = "SchemaIncompatibleError"
            else:
                image = change.before if change.operation == OP_DELETE else change.after
                required = ("customer_id", "segment", "province_id", "signup_date")
                if image is None or any(column not in image for column in required):
                    error_class = "SchemaIncompatibleError"
                elif str(image["customer_id"]) != str(key["customer_id"]):
                    error_class = "SchemaIncompatibleError"
                elif not isinstance(image["customer_id"], str):
                    error_class = "SchemaIncompatibleError"
                elif any(image[column] is None for column in required):
                    error_class = "SchemaIncompatibleError"
                elif not isinstance(image["segment"], str) or not isinstance(
                    image["province_id"], str
                ):
                    error_class = "SchemaIncompatibleError"
                else:
                    try:
                        signup_date = date.fromisoformat(str(image["signup_date"])).isoformat()
                    except ValueError:
                        error_class = "SchemaIncompatibleError"
                    else:
                        operation = OP_DELETE if change.operation == OP_DELETE else OP_UPSERT
                        return (
                            {
                                "customer_id": str(key["customer_id"]),
                                "segment": image["segment"],
                                "province_id": image["province_id"],
                                "signup_date": signup_date,
                                "op": operation,
                                "source_lsn": change.source_lsn,
                                "transaction_order": change.transaction_order,
                                "source_ts_ms": change.source_ts_ms,
                            },
                            None,
                        )

    assert error_class is not None
    quarantine = _quarantine_record(
        error_class=error_class,
        raw_key=key_bytes,
        raw_value=value_bytes,
        topic=topic,
        partition=partition,
        offset=offset,
        record_timestamp=record_timestamp,
    )
    return None, quarantine


def _quarantine_schema() -> Any:
    from pyspark.sql.types import (
        BooleanType,
        IntegerType,
        LongType,
        StringType,
        StructField,
        StructType,
    )

    return StructType(
        [
            StructField("message_id", StringType(), False),
            StructField("error_class", StringType(), False),
            StructField("raw_key_b64", StringType(), False),
            StructField("raw_value_b64", StringType(), False),
            StructField("topic", StringType(), False),
            StructField("partition", IntegerType(), False),
            StructField("offset", LongType(), False),
            StructField("timestamp", StringType(), False),
            StructField("quarantined_at", StringType(), False),
            StructField("replayed_at", StringType(), True),
            StructField("replay_hash", StringType(), True),
            StructField("replay_applied", BooleanType(), False),
        ]
    )


def _quarantine_values(row: Mapping[str, Any]) -> tuple[Any, ...]:
    return (
        row["message_id"],
        row["error_class"],
        row["raw_key_b64"],
        row["raw_value_b64"],
        row["topic"],
        int(row["partition"]),
        int(row["offset"]),
        row["timestamp"],
        row["quarantined_at"],
        row.get("replayed_at"),
        row.get("replay_hash"),
        bool(row.get("replay_applied", False)),
    )


def persist_quarantine(spark: Any, path: str | Path, rows: Sequence[Mapping[str, Any]]) -> None:
    if not rows:
        return
    from delta.tables import DeltaTable

    schema = _quarantine_schema()
    target = str(path)
    if not DeltaTable.isDeltaTable(spark, target):
        spark.createDataFrame([], schema).write.format("delta").mode("errorifexists").save(target)
    source = spark.createDataFrame([_quarantine_values(row) for row in rows], schema)
    (
        DeltaTable.forPath(spark, target)
        .alias("target")
        .merge(source.alias("source"), "target.message_id = source.message_id")
        .whenNotMatchedInsertAll()
        .execute()
    )


def publish_dlq(
    spark: Any,
    rows: Sequence[Mapping[str, Any]],
    *,
    brokers: str,
    topic: str = CUSTOMERS_DLQ_TOPIC,
) -> None:
    if not rows:
        return
    from pyspark.sql.types import BinaryType, StructField, StructType

    schema = StructType(
        [StructField("key", BinaryType(), True), StructField("value", BinaryType(), False)]
    )
    kafka_rows = [
        (
            row["message_id"].encode("ascii"),
            json.dumps(dict(row), sort_keys=True, separators=(",", ":")).encode("utf-8"),
        )
        for row in rows
    ]
    (
        spark.createDataFrame(kafka_rows, schema)
        .write.format("kafka")
        .option("kafka.bootstrap.servers", brokers)
        .option("topic", topic)
        .save()
    )


def _write_json(path: Path, payload: Mapping[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(payload, sort_keys=True, indent=2), encoding="utf-8")
    temporary.replace(path)


def _record_offset_ranges(
    path: Path, batch_id: int, offsets: Sequence[tuple[str, int, int]]
) -> None:
    grouped: dict[tuple[str, int], list[int]] = defaultdict(list)
    for topic, partition, offset in offsets:
        grouped[(topic, partition)].append(offset)
    if not grouped:
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    current: dict[str, Any] = {"batches": []}
    if path.exists():
        current = json.loads(path.read_text(encoding="utf-8"))
    ranges = [
        {
            "topic": topic,
            "partition": partition,
            "start_offset": min(values),
            "end_offset_exclusive": max(values) + 1,
        }
        for (topic, partition), values in sorted(grouped.items())
    ]
    batches = [item for item in current.get("batches", []) if int(item["batch_id"]) != batch_id]
    batches.append({"batch_id": int(batch_id), "ranges": ranges})
    _write_json(path, {"batches": sorted(batches, key=lambda item: item["batch_id"])})


def _write_dlq_metric(
    path: Path,
    *,
    batch_id: int,
    input_count: int,
    quarantined_count: int,
) -> None:
    target = Path(path)
    previous: dict[str, Any] = {}
    if target.exists():
        previous = json.loads(target.read_text(encoding="utf-8"))
    previous_batch_id = previous.get("batch_id")
    if previous_batch_id is not None and batch_id < int(previous_batch_id):
        raise ValueError("DLQ metrics received an out-of-order Spark batch ID")
    total_input = int(previous.get("input_records", 0))
    total_quarantined = int(previous.get("quarantined_records", 0))
    if previous_batch_id is not None and batch_id == int(previous_batch_id):
        total_input -= int(previous.get("batch_input_records", 0))
        total_quarantined -= int(previous.get("batch_quarantined_records", 0))
    total_input += int(input_count)
    total_quarantined += int(quarantined_count)
    rate = 0.0 if total_input == 0 else total_quarantined / total_input
    _write_json(
        target,
        {
            "batch_id": int(batch_id),
            "batch_input_records": int(input_count),
            "batch_quarantined_records": int(quarantined_count),
            "input_records": total_input,
            "quarantined_records": total_quarantined,
            "rate": rate,
            "alert_threshold": DLQ_RATE_THRESHOLD,
            "threshold_exceeded": rate >= DLQ_RATE_THRESHOLD and total_quarantined > 0,
            "window": "all processed records since this stream checkpoint",
            "captured_at": datetime.now(timezone.utc).isoformat(),
        },
    )


def process_customer_batch(
    spark: Any,
    batch_df: Any,
    *,
    batch_id: int,
    customer_table_path: str | Path,
    quarantine_path: str | Path,
    ranges_path: str | Path,
    metrics_path: str | Path,
    brokers: str,
    emit_dlq: bool = True,
    record_ranges: bool = True,
    record_metrics: bool = True,
) -> dict[str, int | float]:
    changes: list[dict[str, Any]] = []
    quarantine: list[dict[str, Any]] = []
    offsets: list[tuple[str, int, int]] = []
    for row in batch_df.select(
        "key", "value", "topic", "partition", "offset", "timestamp"
    ).toLocalIterator():
        offsets.append((str(row.topic), int(row.partition), int(row.offset)))
        change, invalid = decode_customer_record(
            row.key,
            row.value,
            topic=str(row.topic),
            partition=int(row.partition),
            offset=int(row.offset),
            record_timestamp=row.timestamp,
        )
        if change is not None:
            changes.append(change)
        if invalid is not None:
            quarantine.append(invalid)

    if changes:
        apply_changes_spark(spark, str(customer_table_path), [changes])
    if quarantine:
        if emit_dlq:
            publish_dlq(spark, quarantine, brokers=brokers)
        persist_quarantine(spark, quarantine_path, quarantine)
    if record_ranges:
        _record_offset_ranges(Path(ranges_path), int(batch_id), offsets)
    if record_metrics:
        _write_dlq_metric(
            Path(metrics_path),
            batch_id=int(batch_id),
            input_count=len(offsets),
            quarantined_count=len(quarantine),
        )
    rate = 0.0 if not offsets else len(quarantine) / len(offsets)
    return {
        "input_records": len(offsets),
        "valid_records": len(changes),
        "quarantined_records": len(quarantine),
        "dlq_rate": rate,
    }


def _corrected_bytes(value: Any) -> bytes | None:
    if value is None:
        return None
    if isinstance(value, Mapping):
        return json.dumps(dict(value), sort_keys=True, separators=(",", ":")).encode("utf-8")
    if isinstance(value, str):
        return value.encode("utf-8")
    if isinstance(value, bytes):
        return value
    raise ValueError("correction key and value must be JSON objects, strings, bytes, or null")


def replay_quarantined_record(
    spark: Any,
    quarantine_path: str | Path,
    customer_table_path: str | Path,
    correction: Mapping[str, Any],
) -> dict[str, Any]:
    """Replay one corrected quarantined record once into the SCD2 Delta sink."""
    from delta.tables import DeltaTable
    from pyspark.sql import functions as F

    if not isinstance(correction, Mapping):
        raise ValueError("replay correction must be a mapping")
    message_id = str(correction.get("message_id", ""))
    if not message_id:
        raise ValueError("replay correction requires message_id")
    quarantine_table = str(quarantine_path)
    if not DeltaTable.isDeltaTable(spark, quarantine_table):
        raise ValueError("customer quarantine table does not exist")
    found = (
        spark.read.format("delta")
        .load(quarantine_table)
        .filter(F.col("message_id") == F.lit(message_id))
        .limit(1)
        .collect()
    )
    if not found:
        raise ValueError(f"quarantined message {message_id} was not found")
    record = found[0].asDict(recursive=True)
    if record.get("replayed_at") is not None:
        return {"message_id": message_id, "applied": False, "reason": "already_replayed"}

    corrected_key = _corrected_bytes(correction.get("key"))
    corrected_value = _corrected_bytes(correction.get("value"))
    change, invalid = decode_customer_record(
        corrected_key,
        corrected_value,
        topic=record["topic"],
        partition=int(record["partition"]),
        offset=int(record["offset"]),
        record_timestamp=record["timestamp"],
    )
    if invalid is not None or change is None:
        reason = invalid["error_class"] if invalid else "no change"
        raise ValueError(f"corrected quarantined message is still invalid: {reason}")
    if change["op"] != OP_TOMBSTONE:
        apply_changes_spark(spark, str(customer_table_path), [[change]])

    replay_hash = hashlib.sha256(
        (corrected_key or b"") + b"\0" + (corrected_value or b"")
    ).hexdigest()
    replayed_at = datetime.now(timezone.utc).isoformat()
    schema = _quarantine_schema()
    marker = spark.createDataFrame(
        [
            (
                message_id,
                record["error_class"],
                record["raw_key_b64"],
                record["raw_value_b64"],
                record["topic"],
                int(record["partition"]),
                int(record["offset"]),
                record["timestamp"],
                record["quarantined_at"],
                replayed_at,
                replay_hash,
                True,
            )
        ],
        schema,
    )
    (
        DeltaTable.forPath(spark, quarantine_table)
        .alias("target")
        .merge(marker.alias("source"), "target.message_id = source.message_id")
        .whenMatchedUpdate(
            condition="target.replayed_at IS NULL",
            set={
                "replayed_at": "source.replayed_at",
                "replay_hash": "source.replay_hash",
                "replay_applied": "source.replay_applied",
            },
        )
        .execute()
    )
    return {"message_id": message_id, "applied": True, "replay_hash": replay_hash}


def _delta_row_hashes(spark: Any, target_path: str | Path) -> list[str]:
    from delta.tables import DeltaTable

    path = str(target_path)
    if not DeltaTable.isDeltaTable(spark, path):
        return []
    hashes: list[str] = []
    for row in spark.read.format("delta").load(path).collect():
        canonical = json.dumps(
            row.asDict(recursive=True), sort_keys=True, separators=(",", ":"), default=str
        )
        hashes.append(hashlib.sha256(canonical.encode("utf-8")).hexdigest())
    return sorted(hashes)


def replay_customer_offset_ranges(
    spark: Any,
    *,
    brokers: str,
    customer_table_path: str | Path,
    quarantine_path: str | Path,
    ranges_path: str | Path,
    metrics_path: str | Path,
    evidence_path: str | Path,
) -> dict[str, Any]:
    """Re-read the recorded Kafka offset ranges and compare full Delta row hashes."""
    range_file = Path(ranges_path)
    if not range_file.exists():
        raise ValueError("no customer Kafka offset ranges have been recorded")
    recorded = json.loads(range_file.read_text(encoding="utf-8")).get("batches", [])
    if not recorded:
        raise ValueError("no customer Kafka offset ranges have been recorded")
    before = _delta_row_hashes(spark, customer_table_path)

    for batch in recorded:
        ranges = batch["ranges"]
        topics = sorted({item["topic"] for item in ranges})
        if len(topics) != 1:
            raise ValueError("replay only supports one customer topic per micro-batch")
        topic = topics[0]
        assigns = {topic: sorted(int(item["partition"]) for item in ranges)}
        starts = {topic: {str(item["partition"]): int(item["start_offset"]) for item in ranges}}
        ends = {
            topic: {str(item["partition"]): int(item["end_offset_exclusive"]) for item in ranges}
        }
        source = (
            spark.read.format("kafka")
            .option("kafka.bootstrap.servers", brokers)
            .option("assign", json.dumps(assigns, sort_keys=True))
            .option("startingOffsets", json.dumps(starts, sort_keys=True))
            .option("endingOffsets", json.dumps(ends, sort_keys=True))
            .load()
        )
        process_customer_batch(
            spark,
            source,
            batch_id=int(batch["batch_id"]),
            customer_table_path=customer_table_path,
            quarantine_path=quarantine_path,
            ranges_path=ranges_path,
            metrics_path=metrics_path,
            brokers=brokers,
            emit_dlq=False,
            record_ranges=False,
            record_metrics=False,
        )

    after = _delta_row_hashes(spark, customer_table_path)
    receipt = {
        "semantics": "at-least-once delivery + idempotent sink = effectively-once",
        "offset_batches": recorded,
        "before_row_sha256": before,
        "after_row_sha256": after,
        "unchanged": before == after,
    }
    _write_json(Path(evidence_path), receipt)
    if before != after:
        raise RuntimeError("replaying the recorded customer offsets changed the Delta table")
    return receipt
