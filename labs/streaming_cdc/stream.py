"""Spark Structured Streaming jobs for the Week 8 CDC lab."""

from __future__ import annotations

import json
import logging
import os
import threading
import time
from collections.abc import Callable
from datetime import UTC, datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

from labs.streaming_cdc.dlq import (
    CUSTOMERS_TOPIC,
    process_customer_batch,
    replay_customer_offset_ranges,
    replay_quarantined_record,
)
from labs.streaming_cdc.gold import merge_gold_revenue_batch
from labs.streaming_cdc.latency import record_silver_batch_visibility
from labs.streaming_cdc.merge import CURRENT_ORDERS_VIEW, merge_order_changes
from labs.streaming_cdc.operations import (
    DEBEZIUM_OPERATIONS,
    OP_DELETE,
    OP_TOMBSTONE,
    OP_UPSERT,
)
from labs.streaming_cdc.registry import latest_subject_schema, subject_schemas
from labs.streaming_cdc.windows import deduplicate_cdc_events

LOGGER = logging.getLogger("dataforge.week8.streaming")
TOPIC = "dataforge.dataforge_operational.orders"
VALUE_SUBJECT = f"{TOPIC}-value"
WINDOW_DURATION = "5 minutes"
WATERMARK_DURATION = "10 minutes"
MAX_OFFSETS_PER_TRIGGER = 1000
TRIGGER_INTERVAL = "1 second"
HTTP_PORT = 7079
SPARK_EXTRA_PACKAGES = (
    "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.9",
    "org.apache.spark:spark-avro_2.12:3.5.9",
)


def _stream_tuning(environ: dict[str, str] | None = None) -> dict[str, Any]:
    """Read validated settings used by the latency and watermark sweeps."""
    settings = os.environ if environ is None else environ
    try:
        max_offsets = int(
            settings.get(
                "DATAFORGE_W8_MAX_OFFSETS_PER_TRIGGER", str(MAX_OFFSETS_PER_TRIGGER)
            )
        )
    except ValueError as exc:
        raise ValueError("DATAFORGE_W8_MAX_OFFSETS_PER_TRIGGER must be an integer") from exc
    trigger_interval = settings.get("DATAFORGE_W8_TRIGGER_INTERVAL", TRIGGER_INTERVAL).strip()
    watermark_duration = settings.get("DATAFORGE_W8_WATERMARK_DURATION", WATERMARK_DURATION).strip()
    if max_offsets <= 0:
        raise ValueError("DATAFORGE_W8_MAX_OFFSETS_PER_TRIGGER must be positive")
    if not trigger_interval or not watermark_duration:
        raise ValueError("trigger interval and watermark duration must be non-empty")
    return {
        "max_offsets_per_trigger": max_offsets,
        "trigger_interval": trigger_interval,
        "watermark_duration": watermark_duration,
    }


def _write_json(path: Path, value: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(value, sort_keys=True, indent=2), encoding="utf-8")
    temporary.replace(path)


def _configure_spark_builder(builder: Any, delta_configurator: Any) -> Any:
    """Add Spark Kafka/Avro packages through Delta's builder wrapper."""
    return delta_configurator(builder, extra_packages=list(SPARK_EXTRA_PACKAGES))


def _schema_decoder(spark: Any, kafka_df: Any, registry_url: str) -> Any:
    """Decode Confluent's 5-byte framing, selecting writer schema by ID.

    Every writer schema is decoded with its own registry schema and the latest
    BACKWARD-compatible reader schema. That lets an added nullable field flow
    into the Spark struct after the query restarts and refreshes its schema map.
    """
    from pyspark.sql import functions as F
    from pyspark.sql.avro.functions import from_avro

    schema_id, payload = _confluent_frame_columns()
    writer_schemas = subject_schemas(registry_url, VALUE_SUBJECT)
    if not writer_schemas:
        raise RuntimeError(f"Schema Registry has no writer schemas for {VALUE_SUBJECT}")
    reader_schema = json.dumps(latest_subject_schema(registry_url, VALUE_SUBJECT))

    unknown_schema = F.raise_error(
        F.concat(
            F.lit("Unknown Confluent schema ID: "),
            F.coalesce(schema_id.cast("string"), F.lit("<null>")),
        )
    )
    event = unknown_schema
    for schema_id_value, writer_schema in sorted(writer_schemas.items(), reverse=True):
        decoded = from_avro(
            payload,
            json.dumps(writer_schema),
            {"avroSchema": reader_schema, "mode": "FAILFAST"},
        )
        event = F.when(schema_id == F.lit(schema_id_value), decoded).otherwise(event)
    is_tombstone = F.col("value").isNull()
    return kafka_df.withColumn("is_tombstone", is_tombstone).withColumn(
        "event", F.when(is_tombstone, F.lit(None)).otherwise(event)
    )


def _confluent_frame_columns() -> tuple[Any, Any]:
    """Return Spark expressions for the Confluent schema ID and Avro payload."""
    from pyspark.sql import functions as F

    schema_id = F.conv(F.hex(F.substring(F.col("value"), 2, 4)), 16, 10).cast("long")
    payload = F.expr("substring(value, 6, length(value) - 5)")
    return schema_id, payload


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


def _gold_test_event_schema() -> Any:
    from pyspark.sql.types import (
        DecimalType,
        LongType,
        StringType,
        StructField,
        StructType,
        TimestampType,
    )

    return StructType(
        [
            StructField("order_id", StringType(), False),
            StructField("source_lsn", LongType(), True),
            StructField("transaction_order", LongType(), True),
            StructField("event_time", TimestampType(), True),
            StructField("op", StringType(), False),
            StructField("before_province_id", StringType(), True),
            StructField("before_order_net_amount", DecimalType(18, 2), True),
            StructField("after_province_id", StringType(), True),
            StructField("after_order_net_amount", DecimalType(18, 2), True),
        ]
    )


def _wait_if_paused(state_dir: Path, batch_id: int, contains_order: Callable[[str], bool]) -> None:
    pause = state_dir / "control" / "pause_after_sink"
    try:
        target = pause.read_text(encoding="utf-8").strip()
    except FileNotFoundError:
        return
    if not target or not contains_order(target):
        return
    _write_json(
        state_dir / "control" / "sink_applied.json",
        {"batch_id": int(batch_id), "order_id": target, "applied_at": datetime.now(UTC).isoformat()},
    )
    LOGGER.warning("Test pause after sink commit for Spark batch %s", batch_id)
    while pause.exists():
        time.sleep(0.1)


def _make_http_handler(
    *,
    spark: Any,
    state_dir: Path,
    evidence_dir: Path,
    silver_path: Path,
    gold_path: Path,
    customer_path: Path,
    quarantine_path: Path,
    dlq_metrics_path: Path,
    customer_ranges_path: Path,
    brokers: str,
    queries: dict[str, Any],
):
    class Handler(BaseHTTPRequestHandler):
        def _send(self, status: int, payload: Any) -> None:
            body = json.dumps(payload, default=str).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _table_rows(self, path: Path) -> list[dict[str, Any]]:
            from delta.tables import DeltaTable

            if not DeltaTable.isDeltaTable(spark, str(path)):
                return []
            frame = spark.read.format("delta").load(str(path))
            if path == silver_path:
                from pyspark.sql import functions as F

                frame = frame.filter(~F.coalesce(F.col("is_deleted"), F.lit(False))).drop(
                    "is_deleted"
                )
                frame.createOrReplaceTempView(CURRENT_ORDERS_VIEW)
                frame = spark.table(CURRENT_ORDERS_VIEW)
                order_by = "order_id"
            else:
                order_by = "window_start"
            rows = frame.orderBy(order_by).toJSON().collect()
            return [json.loads(row) for row in rows]

        def do_GET(self) -> None:  # noqa: N802 - BaseHTTPRequestHandler API
            route = urlparse(self.path).path
            if route == "/health":
                self._send(
                    200,
                    {
                        "status": "ready" if all(query.isActive for query in queries.values()) else "starting",
                        "updated_at": datetime.now(UTC).isoformat(),
                        "queries": {name: query.status for name, query in queries.items()},
                    },
                )
                return
            if route == "/tables/silver":
                self._send(200, self._table_rows(silver_path))
                return
            if route == "/history/silver":
                from delta.tables import DeltaTable

                if not DeltaTable.isDeltaTable(spark, str(silver_path)):
                    self._send(200, [])
                    return
                history = (
                    spark.sql(f"DESCRIBE HISTORY delta.`{silver_path}`")
                    .limit(20)
                    .orderBy("version")
                    .toJSON()
                    .collect()
                )
                self._send(200, [json.loads(row) for row in history])
                return
            if route == "/tables/gold":
                from delta.tables import DeltaTable

                if not DeltaTable.isDeltaTable(spark, str(gold_path)):
                    self._send(200, [])
                    return
                rows = (
                    spark.read.format("delta")
                    .load(str(gold_path))
                    .orderBy("window_start", "window_end", "province_id")
                    .toJSON()
                    .collect()
                )
                self._send(200, [json.loads(row) for row in rows])
                return
            if route == "/tables/customer-scd2":
                from delta.tables import DeltaTable

                if not DeltaTable.isDeltaTable(spark, str(customer_path)):
                    self._send(200, [])
                    return
                rows = (
                    spark.read.format("delta")
                    .load(str(customer_path))
                    .orderBy("customer_id", "valid_from")
                    .collect()
                )
                self._send(200, [row.asDict(recursive=True) for row in rows])
                return
            if route == "/tables/customer-quarantine":
                from delta.tables import DeltaTable

                if not DeltaTable.isDeltaTable(spark, str(quarantine_path)):
                    self._send(200, [])
                    return
                rows = (
                    spark.read.format("delta")
                    .load(str(quarantine_path))
                    .orderBy("partition", "offset")
                    .toJSON()
                    .collect()
                )
                self._send(200, [json.loads(row) for row in rows])
                return
            if route == "/metrics/customer-dlq":
                self._send(
                    200,
                    json.loads(dlq_metrics_path.read_text(encoding="utf-8"))
                    if dlq_metrics_path.exists()
                    else {},
                )
                return
            if route in {"/progress/silver", "/progress/gold"}:
                name = route.rsplit("/", 1)[1]
                path = evidence_dir / f"{name}_progress.json"
                self._send(200, json.loads(path.read_text(encoding="utf-8")) if path.exists() else {})
                return
            if route == "/progress/customers":
                path = evidence_dir / "customer_progress.json"
                self._send(200, json.loads(path.read_text(encoding="utf-8")) if path.exists() else {})
                return
            if route == "/batch/latest":
                path = state_dir / "replay" / "latest.json"
                self._send(
                    200, json.loads(path.read_text(encoding="utf-8")) if path.exists() else {}
                )
                return
            self._send(404, {"error": "not found"})

        def do_POST(self) -> None:  # noqa: N802 - BaseHTTPRequestHandler API
            route = urlparse(self.path).path
            if route == "/admin/replay/customers":
                receipt = replay_customer_offset_ranges(
                    spark,
                    brokers=brokers,
                    customer_table_path=customer_path,
                    quarantine_path=quarantine_path,
                    ranges_path=customer_ranges_path,
                    metrics_path=dlq_metrics_path,
                    evidence_path=evidence_dir / "m7_scd2_replay.json",
                )
                self._send(200, receipt)
                return
            if route == "/admin/replay/dlq":
                size = int(self.headers.get("Content-Length", "0"))
                try:
                    request_body = json.loads(self.rfile.read(size) or b"{}")
                except json.JSONDecodeError:
                    self._send(400, {"error": "request body must be JSON"})
                    return
                if not isinstance(request_body, dict) or not isinstance(
                    request_body.get("corrections"), list
                ):
                    self._send(400, {"error": "request body must contain a corrections list"})
                    return
                try:
                    results = [
                        replay_quarantined_record(
                            spark,
                            quarantine_path,
                            customer_path,
                            correction,
                        )
                        for correction in request_body["corrections"]
                    ]
                except (KeyError, TypeError, ValueError) as exc:
                    self._send(400, {"error": str(exc)})
                    return
                self._send(200, {"results": results})
                return
            if route != "/admin/replay":
                self._send(404, {"error": "not found"})
                return
            size = int(self.headers.get("Content-Length", "0"))
            request_body = json.loads(self.rfile.read(size) or b"{}")
            metadata_path = state_dir / "replay" / "latest.json"
            metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
            batch_id = int(request_body.get("batch_id", metadata["batch_id"]))
            if batch_id != int(metadata["batch_id"]):
                self._send(400, {"error": "only the most recent batch is retained for replay"})
                return
            batch = spark.read.parquet(metadata["path"])
            applied = merge_order_changes(
                batch,
                silver_path,
                batch_id=batch_id,
                transaction_app_id=str(queries["silver_orders_cdc"].id),
            )
            self._send(200, {"batch_id": batch_id, "applied": applied})

        def log_message(self, format: str, *args: Any) -> None:
            LOGGER.info("stream status API: " + format, *args)

    return Handler


def _start_status_server(
    *,
    spark: Any,
    state_dir: Path,
    evidence_dir: Path,
    silver_path: Path,
    gold_path: Path,
    customer_path: Path,
    quarantine_path: Path,
    dlq_metrics_path: Path,
    customer_ranges_path: Path,
    brokers: str,
    queries: dict[str, Any],
) -> ThreadingHTTPServer:
    handler = _make_http_handler(
        spark=spark,
        state_dir=state_dir,
        evidence_dir=evidence_dir,
        silver_path=silver_path,
        gold_path=gold_path,
        customer_path=customer_path,
        quarantine_path=quarantine_path,
        dlq_metrics_path=dlq_metrics_path,
        customer_ranges_path=customer_ranges_path,
        brokers=brokers,
        queries=queries,
    )
    server = ThreadingHTTPServer(("0.0.0.0", HTTP_PORT), handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True, name="w8-status-api")
    thread.start()
    return server


def _start_progress_listener(spark: Any, evidence_dir: Path):
    from pyspark.sql.streaming import StreamingQueryListener

    class Listener(StreamingQueryListener):
        def onQueryStarted(self, event: Any) -> None:  # noqa: N802 - Spark API
            LOGGER.info("Started query %s (%s)", event.name, event.id)

        def onQueryProgress(self, event: Any) -> None:  # noqa: N802 - Spark API
            progress = json.loads(event.progress.json)
            name = progress.get("name") or "unknown"
            outputs = {
                "silver_orders_cdc": "silver_progress.json",
                "gold_revenue_5m": "gold_progress.json",
                "customer_scd2_cdc": "customer_progress.json",
            }
            output = outputs.get(name, "unknown_progress.json")
            _write_json(evidence_dir / output, progress)
            history_path = evidence_dir / "streaming_progress.jsonl"
            history_path.parent.mkdir(parents=True, exist_ok=True)
            with history_path.open("a", encoding="utf-8") as history:
                history.write(json.dumps(progress, sort_keys=True) + "\n")

        def onQueryTerminated(self, event: Any) -> None:  # noqa: N802 - Spark API
            LOGGER.error("Query %s terminated: %s", event.id, event.exception)

    listener = Listener()
    spark.streams.addListener(listener)
    return listener


def _health_heartbeat(state_dir: Path, queries: dict[str, Any], stop: threading.Event) -> None:
    path = state_dir / "health.json"
    while not stop.is_set():
        active = bool(queries) and all(query.isActive for query in queries.values())
        _write_json(
            path,
            {
                "status": "ready" if active else "starting",
                "updated_at": datetime.now(UTC).isoformat(),
                "queries": {name: query.status for name, query in queries.items()},
            },
        )
        stop.wait(5)


def run_streaming_app() -> None:
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    logging.basicConfig(level=os.environ.get("DATAFORGE_W8_LOG_LEVEL", "INFO"))
    tuning = _stream_tuning()
    state_dir = Path(os.environ.get("DATAFORGE_W8_STATE_DIR", "labs/streaming_cdc/_state"))
    evidence_dir = Path(os.environ.get("DATAFORGE_W8_EVIDENCE_DIR", "docs/week8/evidence"))
    state_dir.mkdir(parents=True, exist_ok=True)
    evidence_dir.mkdir(parents=True, exist_ok=True)

    builder = (
        SparkSession.builder.appName("dataforge-week8-cdc")
        .master("local[2]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "true")
        .config("spark.ui.port", "4040")
        .config("spark.ui.bindAddress", "0.0.0.0")
        .config("spark.driver.bindAddress", "0.0.0.0")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.memory", "1g")
        .config("spark.driver.maxResultSize", "256m")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
    )
    spark = _configure_spark_builder(builder, configure_spark_with_delta_pip).getOrCreate()
    spark.sparkContext.setLogLevel(os.environ.get("DATAFORGE_W8_SPARK_LOG_LEVEL", "WARN"))

    brokers = os.environ.get("DATAFORGE_W8_BROKERS", "kafka:9092")
    registry_url = os.environ.get(
        "DATAFORGE_W8_SCHEMA_REGISTRY", "http://schema-registry:8081"
    )
    silver_path = state_dir / "delta" / "silver_orders_cdc"
    gold_path = state_dir / "delta" / "gold_revenue_5m"
    gold_changes_path = state_dir / "delta" / "gold_revenue_changes"
    customer_path = state_dir / "delta" / "dim_customer_scd2"
    quarantine_path = state_dir / "delta" / "customer_cdc_quarantine"
    dlq_metrics_path = state_dir / "metrics" / "customer_dlq_rate.json"
    customer_ranges_path = state_dir / "replay" / "customer_offset_ranges.json"
    checkpoint_root = state_dir / "checkpoints"

    topic = os.environ.get("DATAFORGE_W8_TOPIC", TOPIC)
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", brokers)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", str(tuning["max_offsets_per_trigger"]))
        .option("failOnDataLoss", "false")
        .load()
    )
    decoded = _schema_decoder(spark, raw, registry_url)
    order_changes = _normalized_order_changes(decoded)
    gold_events = _gold_event_records(decoded)
    test_event_dir = os.environ.get("DATAFORGE_W8_TEST_EVENTS_DIR")
    if test_event_dir:
        Path(test_event_dir).mkdir(parents=True, exist_ok=True)
        injected_events = (
            spark.readStream.schema(_gold_test_event_schema())
            .option("maxFilesPerTrigger", 1)
            .json(test_event_dir)
        )
        gold_events = gold_events.unionByName(injected_events)
    watermarked_gold_events = deduplicate_cdc_events(
        gold_events, watermark_duration=tuning["watermark_duration"]
    )
    customer_changes = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", brokers)
        .option("subscribe", CUSTOMERS_TOPIC)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", str(tuning["max_offsets_per_trigger"]))
        .option("failOnDataLoss", "false")
        .load()
    )

    silver_query_id: dict[str, str | None] = {"id": None}
    silver_query_ready = threading.Event()

    def apply_silver_batch(batch_df: Any, batch_id: int) -> None:
        if not silver_query_ready.wait(timeout=30) or silver_query_id["id"] is None:
            raise RuntimeError("Silver StreamingQuery ID was not ready for its batch callback")
        if batch_df.rdd.isEmpty():
            return
        replay_path = state_dir / "replay" / "silver_latest"
        batch_df.write.mode("overwrite").parquet(str(replay_path))
        _write_json(
            state_dir / "replay" / "latest.json",
            {"batch_id": int(batch_id), "path": str(replay_path)},
        )
        applied = merge_order_changes(
            batch_df,
            silver_path,
            batch_id=int(batch_id),
            transaction_app_id=silver_query_id["id"],
        )
        latency_prefix = os.environ.get("DATAFORGE_W8_LATENCY_ORDER_PREFIX", "").strip()
        latency_receipt = os.environ.get("DATAFORGE_W8_LATENCY_RECEIPT", "").strip()
        if applied and latency_prefix and latency_receipt:
            record_silver_batch_visibility(
                batch_df,
                silver_path=silver_path,
                order_prefix=latency_prefix,
                receipt_path=latency_receipt,
            )
        _wait_if_paused(
            state_dir,
            int(batch_id),
            lambda target: not batch_df.filter(batch_df["order_id"] == target).limit(1).rdd.isEmpty(),
        )

    def apply_gold_batch(batch_df: Any, _batch_id: int) -> None:
        merge_gold_revenue_batch(
            batch_df,
            gold_path,
            gold_changes_path,
            window_duration=WINDOW_DURATION,
        )

    def apply_customer_batch(batch_df: Any, batch_id: int) -> None:
        process_customer_batch(
            spark,
            batch_df,
            batch_id=int(batch_id),
            customer_table_path=customer_path,
            quarantine_path=quarantine_path,
            ranges_path=customer_ranges_path,
            metrics_path=dlq_metrics_path,
            brokers=brokers,
        )

    _start_progress_listener(spark, evidence_dir)
    queries: dict[str, Any] = {}
    silver_query = (
        order_changes.writeStream.queryName("silver_orders_cdc")
        .outputMode("append")
        .option("checkpointLocation", str(checkpoint_root / "silver"))
        .foreachBatch(apply_silver_batch)
        .trigger(processingTime=tuning["trigger_interval"])
        .start()
    )
    queries["silver_orders_cdc"] = silver_query
    silver_query_id["id"] = str(silver_query.id)
    silver_query_ready.set()
    gold_query = (
        watermarked_gold_events.writeStream.queryName("gold_revenue_5m")
        .outputMode("append")
        .option("checkpointLocation", str(checkpoint_root / "gold"))
        .foreachBatch(apply_gold_batch)
        .trigger(processingTime=tuning["trigger_interval"])
        .start()
    )
    queries["gold_revenue_5m"] = gold_query
    customer_query = (
        customer_changes.writeStream.queryName("customer_scd2_cdc")
        .outputMode("append")
        .option("checkpointLocation", str(checkpoint_root / "customer_scd2"))
        .foreachBatch(apply_customer_batch)
        .trigger(processingTime=tuning["trigger_interval"])
        .start()
    )
    queries["customer_scd2_cdc"] = customer_query

    server = _start_status_server(
        spark=spark,
        state_dir=state_dir,
        evidence_dir=evidence_dir,
        silver_path=silver_path,
        gold_path=gold_path,
        customer_path=customer_path,
        quarantine_path=quarantine_path,
        dlq_metrics_path=dlq_metrics_path,
        customer_ranges_path=customer_ranges_path,
        brokers=brokers,
        queries=queries,
    )
    heartbeat_stop = threading.Event()
    heartbeat = threading.Thread(
        target=_health_heartbeat,
        args=(state_dir, queries, heartbeat_stop),
        daemon=True,
        name="w8-health-heartbeat",
    )
    heartbeat.start()
    LOGGER.info(
        "Week 8 streams started: silver checkpoint=%s, gold checkpoint=%s",
        checkpoint_root / "silver",
        checkpoint_root / "gold",
    )
    try:
        spark.streams.awaitAnyTermination()
        failures = [query.exception() for query in queries.values() if query.exception()]
        if failures:
            raise RuntimeError(f"Week 8 streaming query failed: {failures}")
    finally:
        heartbeat_stop.set()
        heartbeat.join(timeout=5)
        server.shutdown()
        for query in queries.values():
            if query.isActive:
                query.stop()
        spark.stop()


if __name__ == "__main__":  # pragma: no cover - launched by Docker Compose
    run_streaming_app()
