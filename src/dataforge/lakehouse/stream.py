"""Spark Structured Streaming availableNow runner for the cloud Delta lakehouse."""

from __future__ import annotations

import hashlib
import json
import logging
import os
import threading
import time
from collections import defaultdict
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import requests

from dataforge.lakehouse.config import LakehouseConfig
from dataforge.lakehouse.dlq import (
    _quarantine_record,
    _record_offset_ranges,
    _write_dlq_metric,
    decode_customer_record,
    persist_quarantine,
    publish_dlq,
)
from dataforge.lakehouse.gold import merge_gold_revenue_batch
from dataforge.lakehouse.merge import merge_order_changes
from dataforge.lakehouse.operations import (
    DEBEZIUM_OPERATIONS,
    OP_DELETE,
    OP_TOMBSTONE,
    OP_UPSERT,
)
from dataforge.lakehouse.registry import latest_subject_schema, subject_schemas
from dataforge.lakehouse.scd2 import apply_changes_spark
from dataforge.lakehouse.windows import deduplicate_cdc_events

LOGGER = logging.getLogger("dataforge.lakehouse.stream")

WINDOW_DURATION = "5 minutes"
DEFAULT_GCS_CONNECTOR_JAR = "/opt/spark/jars/gcs-connector-hadoop3-2.2.25-shaded.jar"
GCS_JAR_ENV = "DATAFORGE_LAKEHOUSE_GCS_JAR"
KILL_AFTER_SINK_ORDER_ID_ENV = "DATAFORGE_LAKEHOUSE_KILL_AFTER_SINK_ORDER_ID"
SPARK_LOG_LEVEL_ENV = "DATAFORGE_LAKEHOUSE_SPARK_LOG_LEVEL"

SPARK_PACKAGES: tuple[str, ...] = (
    "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.9",
    "org.apache.spark:spark-avro_2.12:3.5.9",
    "io.delta:delta-spark_2.12:3.3.3",
)
_BRONZE_META_COLUMNS: tuple[str, ...] = (
    "__bronze_topic",
    "__bronze_partition",
    "__bronze_offset",
    "__bronze_op_code",
    "__bronze_before_image",
    "__bronze_after_image",
    "__bronze_key_order_id",
)


def bronze_event_id(topic: str, partition: int, offset: int) -> str:
    """Return the deterministic SHA-256 identity for a Kafka record."""
    return hashlib.sha256(f"{topic}:{int(partition)}:{int(offset)}".encode("utf-8")).hexdigest()


_bronze_event_id = bronze_event_id


def _write_json(path: Path, value: Mapping[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(dict(value), sort_keys=True, indent=2), encoding="utf-8")
    temporary.replace(path)


def _spark_config_map(
    config: LakehouseConfig,
    *,
    environ: Mapping[str, str] | None = None,
    gcs_jar_exists: Callable[[Path], bool] | None = None,
) -> dict[str, str]:
    """Build Spark configuration key/value pairs for Delta Lake and GCS access."""
    source: Mapping[str, str] = os.environ if environ is None else environ
    jar_path_str = source.get(GCS_JAR_ENV, DEFAULT_GCS_CONNECTOR_JAR).strip()
    exists_fn = (lambda p: p.is_file()) if gcs_jar_exists is None else gcs_jar_exists

    settings: dict[str, str] = {
        "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
        "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        "spark.jars.packages": ",".join(SPARK_PACKAGES),
        "spark.jars.ivy": "/tmp/.ivy2",
        "spark.hadoop.fs.gs.impl": "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem",
        "spark.hadoop.fs.AbstractFileSystem.gs.impl": "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFS",
        "spark.hadoop.fs.gs.auth.type": "COMPUTE_ENGINE",
        "spark.hadoop.fs.gs.project.id": config.project_id,
        "spark.sql.shuffle.partitions": "4",
        "spark.driver.memory": "1536m",
        "spark.driver.maxResultSize": "256m",
        "spark.ui.enabled": "false",
        "spark.driver.bindAddress": "127.0.0.1",
        "spark.driver.host": "127.0.0.1",
        "spark.sql.session.timeZone": "UTC",
    }
    if jar_path_str and exists_fn(Path(jar_path_str)):
        settings["spark.jars"] = jar_path_str
        settings["spark.driver.extraClassPath"] = jar_path_str
    return settings


def build_spark(config: LakehouseConfig) -> Any:
    """Create the Spark session configured for Delta Lake, Kafka/Avro, and GCS."""
    from pyspark.sql import SparkSession

    builder = SparkSession.builder.appName("dataforge-lakehouse-cdc").master("local[2]")
    for key, value in _spark_config_map(config).items():
        builder = builder.config(key, value)
    session: Any = builder.getOrCreate()
    session.sparkContext.setLogLevel(os.environ.get(SPARK_LOG_LEVEL_ENV, "WARN"))
    return session


def _confluent_frame_columns(column: str = "value") -> tuple[Any, Any]:
    """Return Spark expressions for the Confluent schema ID and Avro payload."""
    from pyspark.sql import functions as F

    col_expr = F.col(column)
    magic_byte = F.conv(F.hex(F.substring(col_expr, 1, 1)), 16, 10).cast("int")
    schema_id = F.when(
        col_expr.isNotNull() & (F.length(col_expr) >= F.lit(6)) & (magic_byte == F.lit(0)),
        F.conv(F.hex(F.substring(col_expr, 2, 4)), 16, 10).cast("long"),
    )
    payload = F.expr(f"substring(`{column}`, 6, length(`{column}`) - 5)")
    return schema_id, payload


def _try_fetch_subject_schemas(
    registry_url: str, subject: str
) -> tuple[dict[int, dict[str, Any]], dict[str, Any]] | None:
    """Fetch writer schemas and latest reader schema, returning None on HTTP 404."""
    try:
        writers = subject_schemas(registry_url, subject)
        if not writers:
            return None
        reader = latest_subject_schema(registry_url, subject)
        return writers, reader
    except requests.HTTPError as exc:
        if exc.response is not None and exc.response.status_code == 404:
            return None
        raise


def _schema_decoder(
    spark: Any,
    kafka_df: Any,
    registry_url: str,
    subject: str,
    *,
    column: str = "value",
    output_column: str = "event",
    mode: str = "FAILFAST",
    writer_schemas: Mapping[int, Mapping[str, Any]] | None = None,
    reader_schema_dict: Mapping[str, Any] | None = None,
) -> Any:
    """Decode Confluent's 5-byte framing, selecting writer schema by ID.

    Every writer schema is decoded with its own registry schema and the latest
    BACKWARD-compatible reader schema so additive nullable columns flow without
    code changes after a fresh run refreshes its schema map.
    """
    from pyspark.sql import functions as F
    from pyspark.sql.avro.functions import from_avro

    schema_id, payload = _confluent_frame_columns(column)
    resolved_writers = (
        dict(writer_schemas)
        if writer_schemas is not None
        else subject_schemas(registry_url, subject)
    )
    if not resolved_writers:
        if mode == "PERMISSIVE":
            return kafka_df.withColumn(f"{output_column}_frame_valid", F.lit(False)).withColumn(
                output_column, F.lit(None)
            )
        raise RuntimeError(f"Schema Registry has no writer schemas for {subject}")

    resolved_reader = (
        dict(reader_schema_dict)
        if reader_schema_dict is not None
        else latest_subject_schema(registry_url, subject)
    )
    reader_schema = json.dumps(resolved_reader)

    if mode == "FAILFAST":
        fallback = F.raise_error(
            F.concat(
                F.lit("Unknown Confluent schema ID: "),
                F.coalesce(schema_id.cast("string"), F.lit("<null>")),
            )
        )
    else:
        fallback = F.lit(None)

    decoded_expr = fallback
    for schema_id_value, writer_schema in sorted(resolved_writers.items(), reverse=True):
        decoded = from_avro(
            payload,
            json.dumps(writer_schema),
            {"avroSchema": reader_schema, "mode": mode},
        )
        decoded_expr = F.when(schema_id == F.lit(schema_id_value), decoded).otherwise(decoded_expr)

    is_null_col = F.col(column).isNull()
    if column == "value" and output_column == "event":
        result = kafka_df.withColumn("is_tombstone", is_null_col).withColumn(
            output_column, F.when(is_null_col, F.lit(None)).otherwise(decoded_expr)
        )
    else:
        result = kafka_df.withColumn(
            output_column, F.when(is_null_col, F.lit(None)).otherwise(decoded_expr)
        )

    if mode == "PERMISSIVE":
        known_ids = list(resolved_writers.keys())
        frame_valid = (
            ~is_null_col
            & schema_id.isNotNull()
            & schema_id.isin(*known_ids)
            & F.col(output_column).isNotNull()
        )
        result = result.withColumn(f"{output_column}_frame_valid", frame_valid)
    return result


def _normalized_op(op_code: Any, is_tombstone: Any) -> Any:
    from pyspark.sql import functions as F

    return (
        F.when(is_tombstone, F.lit(OP_TOMBSTONE))
        .when(op_code == F.lit("d"), F.lit(OP_DELETE))
        .when(op_code.isin(*DEBEZIUM_OPERATIONS.keys()), F.lit(OP_UPSERT))
        .otherwise(
            F.raise_error(
                F.concat(
                    F.lit("Unsupported Debezium operation: "),
                    F.coalesce(op_code, F.lit("<null>")),
                )
            )
        )
    )


def _normalized_order_changes(event_df: Any) -> Any:
    from pyspark.sql import functions as F
    from pyspark.sql.types import IntegerType

    op_code = F.col("event.op")
    op = _normalized_op(op_code, F.col("is_tombstone"))
    row = F.when(op_code == F.lit("d"), F.col("event.before")).otherwise(F.col("event.after"))
    record_type = event_df.schema["event"].dataType["after"].dataType
    record_columns = []
    for field in record_type.fields:
        value = row[field.name]
        if field.name == "order_date" and isinstance(field.dataType, IntegerType):
            # Debezium encodes io.debezium.time.Date as days since 1970-01-01.
            value = F.date_add(F.lit("1970-01-01").cast("date"), value.cast("int"))
        record_columns.append(value.alias(field.name))
    return event_df.select(
        *record_columns,
        F.col("event.source.lsn").cast("long").alias("source_lsn"),
        F.col("event.transaction.total_order").cast("long").alias("transaction_order"),
        F.col("event.source.ts_ms").cast("long").alias("source_ts_ms"),
        op.alias("op"),
    )


def _orders_stream_with_bronze_meta(event_df: Any, *, has_key_struct: bool) -> Any:
    """Build normalized order changes alongside Bronze lineage columns."""
    from pyspark.sql import functions as F
    from pyspark.sql.types import IntegerType

    op_code = F.col("event.op")
    op = _normalized_op(op_code, F.col("is_tombstone"))
    row = F.when(op_code == F.lit("d"), F.col("event.before")).otherwise(F.col("event.after"))
    record_type = event_df.schema["event"].dataType["after"].dataType
    record_columns = []
    for field in record_type.fields:
        value = row[field.name]
        if field.name == "order_date" and isinstance(field.dataType, IntegerType):
            value = F.date_add(F.lit("1970-01-01").cast("date"), value.cast("int"))
        record_columns.append(value.alias(field.name))

    key_order_id = (
        F.col("key_event.order_id").cast("string")
        if has_key_struct
        else F.lit(None).cast("string")
    )
    return event_df.select(
        *record_columns,
        F.col("event.source.lsn").cast("long").alias("source_lsn"),
        F.col("event.transaction.total_order").cast("long").alias("transaction_order"),
        F.col("event.source.ts_ms").cast("long").alias("source_ts_ms"),
        op.alias("op"),
        F.col("topic").cast("string").alias("__bronze_topic"),
        F.col("partition").cast("int").alias("__bronze_partition"),
        F.col("offset").cast("long").alias("__bronze_offset"),
        op_code.cast("string").alias("__bronze_op_code"),
        F.to_json(F.col("event.before")).alias("__bronze_before_image"),
        F.to_json(F.col("event.after")).alias("__bronze_after_image"),
        key_order_id.alias("__bronze_key_order_id"),
    )


def _gold_event_records(event_df: Any) -> Any:
    from pyspark.sql import functions as F

    op_code = F.col("event.op")
    op = _normalized_op(op_code, F.col("is_tombstone"))
    source_ts = F.col("event.source.ts_ms").cast("long")
    event_time = F.when(
        op == F.lit(OP_TOMBSTONE), F.lit(None).cast("timestamp")
    ).otherwise(F.to_timestamp(F.from_unixtime(source_ts.cast("double") / F.lit(1000.0))))
    order_id = F.coalesce(F.col("event.after.order_id"), F.col("event.before.order_id"))
    return (
        event_df.select(
            order_id.cast("string").alias("order_id"),
            F.col("event.source.lsn").cast("long").alias("source_lsn"),
            F.col("event.transaction.total_order").cast("long").alias("transaction_order"),
            event_time.alias("event_time"),
            op.alias("op"),
            F.col("event.before.province_id").cast("string").alias("before_province_id"),
            F.col("event.before.order_net_amount").alias("before_order_net_amount"),
            F.col("event.after.province_id").cast("string").alias("after_province_id"),
            F.col("event.after.order_net_amount").alias("after_order_net_amount"),
        )
        .filter(F.col("op") != F.lit(OP_TOMBSTONE))
    )


def _bronze_orders_schema() -> Any:
    from pyspark.sql.types import (
        DateType,
        DecimalType,
        IntegerType,
        LongType,
        StringType,
        StructField,
        StructType,
        TimestampType,
    )

    return StructType(
        [
            StructField("bronze_event_id", StringType(), False),
            StructField("topic", StringType(), False),
            StructField("kafka_partition", IntegerType(), False),
            StructField("kafka_offset", LongType(), False),
            StructField("op", StringType(), False),
            StructField("op_code", StringType(), True),
            StructField("order_id", StringType(), True),
            StructField("customer_id", StringType(), True),
            StructField("order_date", DateType(), True),
            StructField("province_id", StringType(), True),
            StructField("status", StringType(), True),
            StructField("order_net_amount", DecimalType(18, 2), True),
            StructField("event_time", TimestampType(), True),
            StructField("source_lsn", LongType(), True),
            StructField("transaction_order", LongType(), True),
            StructField("source_ts_ms", LongType(), True),
            StructField("before_image", StringType(), True),
            StructField("after_image", StringType(), True),
            StructField("ingested_at", TimestampType(), False),
        ]
    )


def _bronze_customers_schema() -> Any:
    from pyspark.sql.types import (
        DateType,
        IntegerType,
        LongType,
        StringType,
        StructField,
        StructType,
        TimestampType,
    )

    return StructType(
        [
            StructField("bronze_event_id", StringType(), False),
            StructField("topic", StringType(), False),
            StructField("kafka_partition", IntegerType(), False),
            StructField("kafka_offset", LongType(), False),
            StructField("op", StringType(), False),
            StructField("customer_id", StringType(), True),
            StructField("segment", StringType(), True),
            StructField("province_id", StringType(), True),
            StructField("signup_date", DateType(), True),
            StructField("source_lsn", LongType(), True),
            StructField("transaction_order", LongType(), True),
            StructField("source_ts_ms", LongType(), True),
            StructField("before_image", StringType(), True),
            StructField("after_image", StringType(), True),
            StructField("ingested_at", TimestampType(), False),
        ]
    )


def append_bronze_orders(spark: Any, batch_df: Any, *, path: str) -> int:
    """MERGE-upsert raw order CDC events into Bronze keyed by bronze_event_id."""
    from delta.tables import DeltaTable
    from pyspark.sql import functions as F

    if batch_df.rdd.isEmpty():
        return 0

    cols = set(batch_df.columns)

    def _opt(name: str, data_type: str) -> Any:
        if name in cols:
            return F.col(name).cast(data_type)
        return F.lit(None).cast(data_type)

    event_time_expr = (
        F.to_timestamp(F.col("event_time")) if "event_time" in cols else F.lit(None).cast("timestamp")
    )
    order_id_expr = F.coalesce(_opt("order_id", "string"), _opt("__bronze_key_order_id", "string"))
    topic_col = F.col("__bronze_topic").cast("string")
    partition_col = F.col("__bronze_partition").cast("int")
    offset_col = F.col("__bronze_offset").cast("long")

    source = batch_df.select(
        F.sha2(
            F.concat_ws(":", topic_col, partition_col.cast("string"), offset_col.cast("string")),
            256,
        ).alias("bronze_event_id"),
        topic_col.alias("topic"),
        partition_col.alias("kafka_partition"),
        offset_col.alias("kafka_offset"),
        F.col("op").cast("string").alias("op"),
        _opt("__bronze_op_code", "string").alias("op_code"),
        order_id_expr.alias("order_id"),
        _opt("customer_id", "string").alias("customer_id"),
        _opt("order_date", "date").alias("order_date"),
        _opt("province_id", "string").alias("province_id"),
        _opt("status", "string").alias("status"),
        _opt("order_net_amount", "decimal(18,2)").alias("order_net_amount"),
        event_time_expr.alias("event_time"),
        _opt("source_lsn", "long").alias("source_lsn"),
        _opt("transaction_order", "long").alias("transaction_order"),
        _opt("source_ts_ms", "long").alias("source_ts_ms"),
        _opt("__bronze_before_image", "string").alias("before_image"),
        _opt("__bronze_after_image", "string").alias("after_image"),
        F.current_timestamp().alias("ingested_at"),
    ).dropDuplicates(["bronze_event_id"])

    row_count = int(source.count())
    if row_count == 0:
        return 0

    if not DeltaTable.isDeltaTable(spark, path):
        spark.createDataFrame([], _bronze_orders_schema()).write.format("delta").mode(
            "errorifexists"
        ).save(path)

    (
        DeltaTable.forPath(spark, path)
        .alias("t")
        .merge(source.alias("s"), "t.bronze_event_id = s.bronze_event_id")
        .whenNotMatchedInsertAll()
        .execute()
    )
    return row_count


def append_bronze_customers(
    spark: Any, rows: Sequence[Mapping[str, Any]], *, path: str
) -> int:
    """MERGE-upsert raw customer CDC arrivals into Bronze keyed by bronze_event_id."""
    if not rows:
        return 0
    from delta.tables import DeltaTable

    schema = _bronze_customers_schema()
    if not DeltaTable.isDeltaTable(spark, path):
        spark.createDataFrame([], schema).write.format("delta").mode("errorifexists").save(path)

    tuples = [
        (
            str(row["bronze_event_id"]),
            str(row["topic"]),
            int(row["kafka_partition"]),
            int(row["kafka_offset"]),
            str(row["op"]),
            row.get("customer_id"),
            row.get("segment"),
            row.get("province_id"),
            row.get("signup_date"),
            row.get("source_lsn"),
            row.get("transaction_order"),
            row.get("source_ts_ms"),
            row.get("before_image"),
            row.get("after_image"),
            row["ingested_at"],
        )
        for row in rows
    ]
    source = spark.createDataFrame(tuples, schema).dropDuplicates(["bronze_event_id"])
    (
        DeltaTable.forPath(spark, path)
        .alias("t")
        .merge(source.alias("s"), "t.bronze_event_id = s.bronze_event_id")
        .whenNotMatchedInsertAll()
        .execute()
    )
    return len(tuples)


# --- Customers Avro -> JSON -> decode_customer_record bridge (pure helpers) ---


def _normalize_avro_customer_image(image: Mapping[str, Any] | None) -> dict[str, Any] | None:
    if image is None:
        return None
    normalized = dict(image)
    raw_date = normalized.get("signup_date")
    if isinstance(raw_date, int) and not isinstance(raw_date, bool):
        normalized["signup_date"] = (date(1970, 1, 1) + timedelta(days=raw_date)).isoformat()
    elif isinstance(raw_date, date) and not isinstance(raw_date, datetime):
        normalized["signup_date"] = raw_date.isoformat()
    return normalized


def _serialize_avro_customer_key(decoded_key: Mapping[str, Any]) -> bytes:
    payload = dict(decoded_key)
    return json.dumps(payload, sort_keys=True, separators=(",", ":"), default=str).encode("utf-8")


def _serialize_avro_customer_envelope(decoded_value: Mapping[str, Any]) -> bytes:
    op_code = decoded_value.get("op")
    raw_source = decoded_value.get("source")
    source_dict: dict[str, Any] | None = (
        dict(raw_source) if isinstance(raw_source, Mapping) else None
    )
    raw_txn = decoded_value.get("transaction")
    txn_dict: dict[str, Any] | None = dict(raw_txn) if isinstance(raw_txn, Mapping) else None

    # Initial Debezium snapshots (op="r") do not carry WAL transaction metadata.
    # Normalize missing snapshot lsn/total_order to 0 so valid snapshot rows enter SCD2
    # while any subsequent WAL event (lsn > 0) strictly supersedes them.
    if op_code == "r":
        if source_dict is not None and source_dict.get("lsn") is None:
            source_dict["lsn"] = 0
        if txn_dict is None:
            txn_dict = {"total_order": 0}
        elif txn_dict.get("total_order") is None:
            txn_dict["total_order"] = 0

    envelope: dict[str, Any] = {
        "op": op_code,
        "before": _normalize_avro_customer_image(decoded_value.get("before")),
        "after": _normalize_avro_customer_image(decoded_value.get("after")),
        "source": source_dict if source_dict is not None else raw_source,
        "transaction": txn_dict if txn_dict is not None else raw_txn,
        "ts_ms": decoded_value.get("ts_ms"),
    }
    return json.dumps(envelope, sort_keys=True, separators=(",", ":"), default=str).encode("utf-8")


def _best_effort_json_mapping(raw: bytes | bytearray | memoryview | None) -> Mapping[str, Any] | None:
    if raw is None:
        return None
    try:
        parsed = json.loads(bytes(raw).decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return None
    return parsed if isinstance(parsed, Mapping) else None


def _parse_optional_date(value: Any) -> date | None:
    if value is None:
        return None
    if isinstance(value, date) and not isinstance(value, datetime):
        return value
    if isinstance(value, int) and not isinstance(value, bool):
        return date(1970, 1, 1) + timedelta(days=value)
    if isinstance(value, str):
        try:
            return date.fromisoformat(value)
        except ValueError:
            return None
    return None


def _to_json_or_none(value: Any) -> str | None:
    if value is None:
        return None
    return json.dumps(value, sort_keys=True, separators=(",", ":"), default=str)


def _optional_bytes(value: bytes | bytearray | memoryview | None) -> bytes | None:
    if value is None:
        return None
    if isinstance(value, memoryview):
        return value.tobytes()
    return bytes(value)


@dataclass(frozen=True)
class _PreparedCustomerChange:
    """Valid decoded customer change paired with its source Kafka identity for fail-closed DLQ."""

    change: dict[str, Any]
    raw_key: bytes | None
    raw_value: bytes | None
    topic: str
    partition: int
    offset: int
    record_timestamp: Any


def _is_out_of_order_scd2_error(exc: ValueError) -> bool:
    """Return True when scd2.apply_changes rejected a late or tied-timestamp transition."""
    message = str(exc)
    return (
        "source timestamp moved backward" in message
        or "must start after the current version" in message
    )


def _order_customer_change_waves(
    prepared: Sequence[_PreparedCustomerChange],
) -> list[list[_PreparedCustomerChange]]:
    """Pack non-tombstone changes into LSN-ordered waves (at most one change per customer per wave).

    Preserves multi-step customer lifecycles arriving inside one availableNow micro-batch
    instead of letting scd2._latest_by_key collapse intermediate transitions, while keeping
    single-event batches as one Delta MERGE wave.
    """
    per_customer: dict[str, list[_PreparedCustomerChange]] = defaultdict(list)
    for item in prepared:
        if item.change.get("op") == OP_TOMBSTONE:
            continue
        per_customer[str(item.change["customer_id"])].append(item)

    waves: list[list[_PreparedCustomerChange]] = []
    for customer_id in sorted(per_customer):
        ordered = sorted(
            per_customer[customer_id],
            key=lambda item: (
                int(item.change["source_lsn"]),
                int(item.change["transaction_order"]),
                item.partition,
                item.offset,
            ),
        )
        for wave_index, item in enumerate(ordered):
            if wave_index == len(waves):
                waves.append([])
            waves[wave_index].append(item)
    return waves


def _apply_customer_changes_fail_closed(
    spark: Any,
    target_path: str,
    prepared: Sequence[_PreparedCustomerChange],
    *,
    apply_fn: Callable[[Any, str, Sequence[Sequence[Mapping[str, Any]]]], Any] = apply_changes_spark,
) -> tuple[int, list[dict[str, Any]]]:
    """Apply customer SCD2 waves, quarantining late out-of-order events without failing clean rows."""
    tombstone_count = sum(1 for item in prepared if item.change.get("op") == OP_TOMBSTONE)
    waves = _order_customer_change_waves(prepared)
    applied_count = tombstone_count
    out_of_order_quarantine: list[dict[str, Any]] = []

    for wave in waves:
        wave_changes = [item.change for item in wave]
        try:
            apply_fn(spark, target_path, [wave_changes])
        except ValueError as exc:
            if not _is_out_of_order_scd2_error(exc):
                raise
            for item in wave:
                try:
                    apply_fn(spark, target_path, [[item.change]])
                except ValueError as item_exc:
                    if not _is_out_of_order_scd2_error(item_exc):
                        raise
                    quarantined = _quarantine_record(
                        error_class="OutOfOrderEventError",
                        raw_key=item.raw_key,
                        raw_value=item.raw_value,
                        topic=item.topic,
                        partition=item.partition,
                        offset=item.offset,
                        record_timestamp=item.record_timestamp,
                    )
                    LOGGER.warning(
                        "Quarantined late out-of-order customer event "
                        "customer_id=%s topic=%s partition=%s offset=%s message_id=%s: %s",
                        item.change.get("customer_id"),
                        item.topic,
                        item.partition,
                        item.offset,
                        quarantined["message_id"],
                        item_exc,
                    )
                    out_of_order_quarantine.append(quarantined)
                else:
                    applied_count += 1
        else:
            applied_count += len(wave)

    return applied_count, out_of_order_quarantine


def bridge_customer_record(
    raw_key: bytes | bytearray | memoryview | None,
    raw_value: bytes | bytearray | memoryview | None,
    *,
    topic: str,
    partition: int,
    offset: int,
    record_timestamp: Any,
    decoded_key: Mapping[str, Any] | None = None,
    decoded_value: Mapping[str, Any] | None = None,
    key_frame_valid: bool = False,
    value_frame_valid: bool = False,
) -> tuple[dict[str, Any] | None, dict[str, Any] | None, dict[str, Any]]:
    """Bridge Confluent Avro or raw JSON customer records into decode_customer_record and Bronze.

    Valid Confluent Avro frames are re-serialized to JSON bytes so the proven
    `dlq.decode_customer_record` validator handles both Avro Debezium events and
    raw JSON / corrupt injections through one contract-checking code path.
    """
    validator_key: bytes | bytearray | memoryview | None = (
        _serialize_avro_customer_key(decoded_key)
        if key_frame_valid and decoded_key is not None
        else raw_key
    )
    if raw_value is None:
        validator_value: bytes | bytearray | memoryview | None = None
    elif value_frame_valid and decoded_value is not None:
        validator_value = _serialize_avro_customer_envelope(decoded_value)
    else:
        validator_value = raw_value

    change, quarantine = decode_customer_record(
        validator_key,
        validator_value,
        topic=topic,
        partition=partition,
        offset=offset,
        record_timestamp=record_timestamp,
    )

    envelope_obj: Mapping[str, Any] | None
    if value_frame_valid and decoded_value is not None:
        envelope_obj = {
            "before": _normalize_avro_customer_image(decoded_value.get("before")),
            "after": _normalize_avro_customer_image(decoded_value.get("after")),
        }
    else:
        envelope_obj = _best_effort_json_mapping(validator_value)

    before_obj = envelope_obj.get("before") if isinstance(envelope_obj, Mapping) else None
    after_obj = envelope_obj.get("after") if isinstance(envelope_obj, Mapping) else None
    key_obj = (
        decoded_key
        if key_frame_valid and decoded_key is not None
        else _best_effort_json_mapping(validator_key)
    )

    customer_id: str | None = None
    if change is not None:
        customer_id = str(change["customer_id"])
    elif key_obj is not None and key_obj.get("customer_id") is not None:
        customer_id = str(key_obj["customer_id"])

    bronze_op = (
        str(change["op"])
        if change is not None
        else (OP_TOMBSTONE if raw_value is None else "quarantined")
    )
    bronze_row: dict[str, Any] = {
        "bronze_event_id": bronze_event_id(topic, partition, offset),
        "topic": str(topic),
        "kafka_partition": int(partition),
        "kafka_offset": int(offset),
        "op": bronze_op,
        "customer_id": customer_id,
        "segment": change.get("segment") if change is not None else None,
        "province_id": change.get("province_id") if change is not None else None,
        "signup_date": _parse_optional_date(change.get("signup_date")) if change is not None else None,
        "source_lsn": change.get("source_lsn") if change is not None else None,
        "transaction_order": change.get("transaction_order") if change is not None else None,
        "source_ts_ms": change.get("source_ts_ms") if change is not None else None,
        "before_image": _to_json_or_none(before_obj),
        "after_image": _to_json_or_none(after_obj),
        "ingested_at": datetime.now(timezone.utc),
    }
    return change, quarantine, bronze_row


def _apply_customer_batch(
    spark: Any,
    batch_df: Any,
    *,
    batch_id: int,
    config: LakehouseConfig,
) -> dict[str, int | float]:
    """Decode, Bronze-persist, validate/SCD2-apply, and DLQ-route one customer batch."""
    from pyspark.sql import functions as F

    if batch_df.rdd.isEmpty():
        return {
            "input_records": 0,
            "valid_records": 0,
            "quarantined_records": 0,
            "dlq_rate": 0.0,
        }

    key_subject = f"{config.customers_topic}-key"
    value_subject = f"{config.customers_topic}-value"
    key_schemas = _try_fetch_subject_schemas(config.registry_url, key_subject)
    value_schemas = _try_fetch_subject_schemas(config.registry_url, value_subject)

    enriched = batch_df
    if key_schemas is not None:
        enriched = _schema_decoder(
            spark,
            enriched,
            config.registry_url,
            key_subject,
            column="key",
            output_column="__decoded_key",
            mode="PERMISSIVE",
            writer_schemas=key_schemas[0],
            reader_schema_dict=key_schemas[1],
        )
    else:
        enriched = enriched.withColumn("__decoded_key", F.lit(None)).withColumn(
            "__decoded_key_frame_valid", F.lit(False)
        )

    if value_schemas is not None:
        enriched = _schema_decoder(
            spark,
            enriched,
            config.registry_url,
            value_subject,
            column="value",
            output_column="__decoded_value",
            mode="PERMISSIVE",
            writer_schemas=value_schemas[0],
            reader_schema_dict=value_schemas[1],
        )
    else:
        enriched = enriched.withColumn("__decoded_value", F.lit(None)).withColumn(
            "__decoded_value_frame_valid", F.lit(False)
        )

    bronze_rows: list[dict[str, Any]] = []
    prepared_changes: list[_PreparedCustomerChange] = []
    quarantine: list[dict[str, Any]] = []
    offsets: list[tuple[str, int, int]] = []

    selected = enriched.select(
        "key",
        "value",
        "topic",
        "partition",
        "offset",
        "timestamp",
        "__decoded_key",
        "__decoded_key_frame_valid",
        "__decoded_value",
        "__decoded_value_frame_valid",
    )
    for row in selected.toLocalIterator():
        topic = str(row.topic)
        partition = int(row.partition)
        offset = int(row.offset)
        offsets.append((topic, partition, offset))

        raw_decoded_key = row["__decoded_key"]
        raw_decoded_value = row["__decoded_value"]
        decoded_key = (
            raw_decoded_key.asDict(recursive=True) if raw_decoded_key is not None else None
        )
        decoded_value = (
            raw_decoded_value.asDict(recursive=True) if raw_decoded_value is not None else None
        )
        key_frame_valid = bool(row["__decoded_key_frame_valid"])
        value_frame_valid = bool(row["__decoded_value_frame_valid"])
        change, invalid, bronze_row = bridge_customer_record(
            row["key"],
            row["value"],
            topic=topic,
            partition=partition,
            offset=offset,
            record_timestamp=row["timestamp"],
            decoded_key=decoded_key,
            decoded_value=decoded_value,
            key_frame_valid=key_frame_valid,
            value_frame_valid=value_frame_valid,
        )
        bronze_rows.append(bronze_row)
        if change is not None:
            quarantine_key = (
                _serialize_avro_customer_key(decoded_key)
                if key_frame_valid and decoded_key is not None
                else _optional_bytes(row["key"])
            )
            if row["value"] is None:
                quarantine_value: bytes | None = None
            elif value_frame_valid and decoded_value is not None:
                quarantine_value = _serialize_avro_customer_envelope(decoded_value)
            else:
                quarantine_value = _optional_bytes(row["value"])
            prepared_changes.append(
                _PreparedCustomerChange(
                    change=change,
                    raw_key=quarantine_key,
                    raw_value=quarantine_value,
                    topic=topic,
                    partition=partition,
                    offset=offset,
                    record_timestamp=row["timestamp"],
                )
            )
        if invalid is not None:
            quarantine.append(invalid)

    if bronze_rows:
        append_bronze_customers(spark, bronze_rows, path=config.bronze_customers_path)
    valid_records = 0
    if prepared_changes:
        valid_records, late_quarantine = _apply_customer_changes_fail_closed(
            spark,
            config.customer_scd2_path,
            prepared_changes,
        )
        quarantine.extend(late_quarantine)
    if quarantine:
        publish_dlq(
            spark,
            quarantine,
            brokers=config.brokers,
            topic=config.customers_dlq_topic,
        )
        persist_quarantine(spark, config.quarantine_path, quarantine)

    _record_offset_ranges(config.customer_ranges_path, int(batch_id), offsets)
    _write_dlq_metric(
        config.dlq_metrics_path,
        batch_id=int(batch_id),
        input_count=len(offsets),
        quarantined_count=len(quarantine),
    )
    rate = 0.0 if not offsets else len(quarantine) / len(offsets)
    return {
        "input_records": len(offsets),
        "valid_records": valid_records,
        "quarantined_records": len(quarantine),
        "dlq_rate": rate,
    }


def _wait_if_paused(
    state_dir: Path,
    batch_id: int,
    contains_order: Callable[[str], bool],
    *,
    target_order_id: str | None = None,
    poll_interval_seconds: float = 0.5,
) -> bool:
    """Block after Silver commit and before checkpoint advance when a kill drill is armed."""
    pause = state_dir / "control" / "pause_after_sink"
    if target_order_id is not None:
        target = target_order_id.strip()
    else:
        env_target = os.environ.get(KILL_AFTER_SINK_ORDER_ID_ENV, "").strip()
        if env_target:
            target = env_target
        else:
            try:
                target = pause.read_text(encoding="utf-8").strip()
            except FileNotFoundError:
                return False

    if not target or not contains_order(target):
        return False

    _write_json(
        state_dir / "control" / "sink_applied.json",
        {
            "batch_id": int(batch_id),
            "order_id": target,
            "applied_at": datetime.now(timezone.utc).isoformat(),
        },
    )
    LOGGER.warning(
        "Kill-drill pause armed after Silver commit for batch %s (order_id=%s)",
        batch_id,
        target,
    )
    while pause.exists():
        time.sleep(poll_interval_seconds)
    return True


def _kafka_topic_is_empty(spark: Any, brokers: str, topic: str) -> bool:
    """Return True when a Kafka topic currently has zero readable records."""
    sample = (
        spark.read.format("kafka")
        .option("kafka.bootstrap.servers", brokers)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .option("endingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
        .limit(1)
    )
    return bool(sample.rdd.isEmpty())


def run_once(spark: Any, config: LakehouseConfig) -> dict[str, Any]:
    """Drain all currently available CDC offsets into Bronze, Silver, and Gold Delta tables."""
    config.state_dir.mkdir(parents=True, exist_ok=True)
    batches_processed: dict[str, int] = {
        "silver_orders_cdc": 0,
        "gold_revenue_5m": 0,
        "customer_scd2_cdc": 0,
    }
    query_statuses: dict[str, Any] = {}
    queries: dict[str, Any] = {}

    orders_value_subject = f"{config.orders_topic}-value"
    orders_key_subject = f"{config.orders_topic}-key"
    orders_schemas = _try_fetch_subject_schemas(config.registry_url, orders_value_subject)

    if orders_schemas is None:
        if _kafka_topic_is_empty(spark, config.brokers, config.orders_topic):
            LOGGER.info(
                "Orders topic %s is empty and subject %s is not registered; skipping orders/gold queries",
                config.orders_topic,
                orders_value_subject,
            )
            query_statuses["silver_orders_cdc"] = {"status": "skipped_empty_no_schema"}
            query_statuses["gold_revenue_5m"] = {"status": "skipped_empty_no_schema"}
        else:
            raise RuntimeError(f"Schema Registry has no writer schemas for {orders_value_subject}")
    else:
        raw_orders = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", config.brokers)
            .option("subscribe", config.orders_topic)
            .option("startingOffsets", "earliest")
            .option("maxOffsetsPerTrigger", str(config.max_offsets_per_trigger))
            .option("failOnDataLoss", "false")
            .load()
        )
        decoded_orders = _schema_decoder(
            spark,
            raw_orders,
            config.registry_url,
            orders_value_subject,
            mode="FAILFAST",
            writer_schemas=orders_schemas[0],
            reader_schema_dict=orders_schemas[1],
        )
        orders_key_schemas = _try_fetch_subject_schemas(config.registry_url, orders_key_subject)
        has_order_key_struct = orders_key_schemas is not None
        if orders_key_schemas is not None:
            decoded_orders = _schema_decoder(
                spark,
                decoded_orders,
                config.registry_url,
                orders_key_subject,
                column="key",
                output_column="key_event",
                mode="PERMISSIVE",
                writer_schemas=orders_key_schemas[0],
                reader_schema_dict=orders_key_schemas[1],
            )

        order_stream = _orders_stream_with_bronze_meta(
            decoded_orders, has_key_struct=has_order_key_struct
        )
        gold_events = deduplicate_cdc_events(
            _gold_event_records(decoded_orders),
            watermark_duration=config.watermark_duration,
        )

        silver_query_id: dict[str, str | None] = {"id": None}
        silver_query_ready = threading.Event()

        def apply_silver_batch(batch_df: Any, batch_id: int) -> None:
            if not silver_query_ready.wait(timeout=30) or silver_query_id["id"] is None:
                raise RuntimeError("Silver StreamingQuery ID was not ready for its batch callback")
            persisted = batch_df.persist()
            try:
                if persisted.rdd.isEmpty():
                    return
                append_bronze_orders(spark, persisted, path=config.bronze_orders_path)
                silver_df = persisted.drop(*_BRONZE_META_COLUMNS)
                merge_order_changes(
                    silver_df,
                    config.silver_orders_path,
                    batch_id=int(batch_id),
                    transaction_app_id=silver_query_id["id"],
                    partition_by=("order_date",),
                )
                batches_processed["silver_orders_cdc"] += 1
                _wait_if_paused(
                    config.state_dir,
                    int(batch_id),
                    lambda target: not silver_df.filter(silver_df["order_id"] == target)
                    .limit(1)
                    .rdd.isEmpty(),
                )
            finally:
                persisted.unpersist()

        def apply_gold_batch(batch_df: Any, _batch_id: int) -> None:
            applied = merge_gold_revenue_batch(
                batch_df,
                config.gold_revenue_path,
                config.gold_changes_path,
                window_duration=WINDOW_DURATION,
            )
            if applied:
                batches_processed["gold_revenue_5m"] += 1

        silver_query = (
            order_stream.writeStream.queryName("silver_orders_cdc")
            .outputMode("append")
            .option("checkpointLocation", config.checkpoint_silver)
            .foreachBatch(apply_silver_batch)
            .trigger(availableNow=True)
            .start()
        )
        queries["silver_orders_cdc"] = silver_query
        silver_query_id["id"] = str(silver_query.id)
        silver_query_ready.set()

        gold_query = (
            gold_events.writeStream.queryName("gold_revenue_5m")
            .outputMode("append")
            .option("checkpointLocation", config.checkpoint_gold)
            .foreachBatch(apply_gold_batch)
            .trigger(availableNow=True)
            .start()
        )
        queries["gold_revenue_5m"] = gold_query

    raw_customers = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", config.brokers)
        .option("subscribe", config.customers_topic)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", str(config.max_offsets_per_trigger))
        .option("failOnDataLoss", "false")
        .load()
    )

    def apply_customer_batch(batch_df: Any, batch_id: int) -> None:
        result = _apply_customer_batch(
            spark,
            batch_df,
            batch_id=int(batch_id),
            config=config,
        )
        if int(result["input_records"]) > 0:
            batches_processed["customer_scd2_cdc"] += 1

    customer_query = (
        raw_customers.writeStream.queryName("customer_scd2_cdc")
        .outputMode("append")
        .option("checkpointLocation", config.checkpoint_customers)
        .foreachBatch(apply_customer_batch)
        .trigger(availableNow=True)
        .start()
    )
    queries["customer_scd2_cdc"] = customer_query

    failures: dict[str, str] = {}
    for name, query in queries.items():
        query.awaitTermination()
        exc = query.exception()
        if exc is not None:
            failures[name] = str(exc)
        query_statuses[name] = query.status

    if failures:
        raise RuntimeError(f"Lakehouse streaming query failed: {failures}")

    return {
        "queries": query_statuses,
        "batches_processed": batches_processed,
    }
