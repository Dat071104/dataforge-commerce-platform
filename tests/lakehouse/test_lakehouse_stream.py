"""Unit tests for lakehouse stream runner helpers, Bronze identity, and Avro->DLQ bridge."""

from __future__ import annotations

import base64
import hashlib
import json
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

import pytest
import requests

from dataforge.lakehouse import stream as stream_module
from dataforge.lakehouse.config import LakehouseConfig
from dataforge.lakehouse.dlq import _quarantine_record
from dataforge.lakehouse.operations import OP_DELETE, OP_TOMBSTONE, OP_UPSERT
from dataforge.lakehouse.scd2 import apply_changes
from dataforge.lakehouse.stream import (
    DEFAULT_GCS_CONNECTOR_JAR,
    GCS_JAR_ENV,
    KILL_AFTER_SINK_ORDER_ID_ENV,
    SPARK_PACKAGES,
    _apply_customer_changes_fail_closed,
    _confluent_frame_columns,
    _gold_event_records,
    _normalized_order_changes,
    _PreparedCustomerChange,
    _schema_decoder,
    _spark_config_map,
    _try_fetch_subject_schemas,
    _wait_if_paused,
    bridge_customer_record,
    bronze_event_id,
)

SAMPLE_CONFIG = LakehouseConfig(
    project_id="sample-lakehouse-project",
    bucket="sample-lakehouse-project-dataforge-lakehouse-v2",
    region="us-central1",
)
EVENT_TS = datetime(2026, 1, 1, tzinfo=timezone.utc)


def test_bronze_event_id_is_deterministic_and_matches_dlq_message_id() -> None:
    topic = "dataforge.dataforge_operational.customers"
    event_id = bronze_event_id(topic, 2, 41)
    expected = hashlib.sha256(f"{topic}:2:41".encode("utf-8")).hexdigest()

    assert event_id == expected
    assert event_id != bronze_event_id(topic, 2, 42)
    assert event_id != bronze_event_id(topic, 1, 41)

    quarantine = _quarantine_record(
        error_class="DeserializationError",
        raw_key=b"k",
        raw_value=b"v",
        topic=topic,
        partition=2,
        offset=41,
        record_timestamp=EVENT_TS,
    )
    assert quarantine["message_id"] == event_id


def test_spark_config_map_sets_delta_gcs_and_conditional_connector_jar() -> None:
    without_jar = _spark_config_map(
        SAMPLE_CONFIG,
        environ={},
        gcs_jar_exists=lambda _p: False,
    )
    assert without_jar["spark.sql.extensions"] == "io.delta.sql.DeltaSparkSessionExtension"
    assert (
        without_jar["spark.sql.catalog.spark_catalog"]
        == "org.apache.spark.sql.delta.catalog.DeltaCatalog"
    )
    assert without_jar["spark.jars.packages"] == ",".join(SPARK_PACKAGES)
    assert without_jar["spark.jars.ivy"] == "/tmp/.ivy2"
    assert (
        without_jar["spark.hadoop.fs.gs.impl"]
        == "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem"
    )
    assert (
        without_jar["spark.hadoop.fs.AbstractFileSystem.gs.impl"]
        == "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFS"
    )
    assert without_jar["spark.hadoop.fs.gs.auth.type"] == "COMPUTE_ENGINE"
    assert without_jar["spark.hadoop.fs.gs.project.id"] == SAMPLE_CONFIG.project_id
    assert without_jar["spark.sql.shuffle.partitions"] == "4"
    assert without_jar["spark.driver.memory"] == "1536m"
    assert without_jar["spark.driver.maxResultSize"] == "256m"
    assert without_jar["spark.ui.enabled"] == "false"
    assert without_jar["spark.sql.session.timeZone"] == "UTC"
    assert "spark.jars" not in without_jar
    assert "spark.driver.extraClassPath" not in without_jar

    with_default_jar = _spark_config_map(
        SAMPLE_CONFIG,
        environ={},
        gcs_jar_exists=lambda p: str(p).replace("\\", "/") == DEFAULT_GCS_CONNECTOR_JAR,
    )
    assert with_default_jar["spark.jars"] == DEFAULT_GCS_CONNECTOR_JAR
    assert with_default_jar["spark.driver.extraClassPath"] == DEFAULT_GCS_CONNECTOR_JAR

    custom_jar = "/custom/jars/gcs-connector.jar"
    with_env_jar = _spark_config_map(
        SAMPLE_CONFIG,
        environ={GCS_JAR_ENV: custom_jar},
        gcs_jar_exists=lambda p: str(p).replace("\\", "/") == custom_jar,
    )
    assert with_env_jar["spark.jars"] == custom_jar
    assert with_env_jar["spark.driver.extraClassPath"] == custom_jar


def test_wait_if_paused_uses_kill_env_writes_marker_and_blocks_until_unpaused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    control = tmp_path / "control"
    control.mkdir()
    pause = control / "pause_after_sink"
    applied = control / "sink_applied.json"
    pause.write_text("", encoding="utf-8")
    monkeypatch.setenv(KILL_AFTER_SINK_ORDER_ID_ENV, "kill-ord-001")

    assert not _wait_if_paused(tmp_path, 1, lambda target: target == "other-order")
    assert not applied.exists()
    assert pause.exists()

    def release(_seconds: float) -> None:
        marker = json.loads(applied.read_text(encoding="utf-8"))
        assert marker["order_id"] == "kill-ord-001"
        assert marker["batch_id"] == 2
        assert "applied_at" in marker
        pause.unlink()

    monkeypatch.setattr(stream_module.time, "sleep", release)
    assert _wait_if_paused(tmp_path, 2, lambda target: target == "kill-ord-001")
    assert not pause.exists()


def test_wait_if_paused_supports_pause_file_order_id_fallback(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv(KILL_AFTER_SINK_ORDER_ID_ENV, raising=False)
    control = tmp_path / "control"
    control.mkdir()
    pause = control / "pause_after_sink"
    applied = control / "sink_applied.json"
    pause.write_text("fallback-order", encoding="utf-8")

    def release(_seconds: float) -> None:
        assert json.loads(applied.read_text(encoding="utf-8"))["order_id"] == "fallback-order"
        pause.unlink()

    monkeypatch.setattr(stream_module.time, "sleep", release)
    assert _wait_if_paused(tmp_path, 3, lambda target: target == "fallback-order")


def test_bridge_customer_record_decodes_avro_insert_with_debezium_epoch_days() -> None:
    signup_days = (date(2025, 1, 10) - date(1970, 1, 1)).days
    change, quarantine, bronze = bridge_customer_record(
        b"\x00\x00\x00\x00\x01avro-key",
        b"\x00\x00\x00\x00\x02avro-val",
        topic=SAMPLE_CONFIG.customers_topic,
        partition=0,
        offset=10,
        record_timestamp=EVENT_TS,
        decoded_key={"customer_id": "CUST-001"},
        decoded_value={
            "op": "c",
            "before": None,
            "after": {
                "customer_id": "CUST-001",
                "segment": "Regular",
                "province_id": "P01",
                "signup_date": signup_days,
            },
            "source": {"lsn": 5000, "ts_ms": 1767226600000},
            "transaction": {"total_order": 1},
            "ts_ms": 1767226600200,
        },
        key_frame_valid=True,
        value_frame_valid=True,
    )

    assert quarantine is None
    assert change == {
        "customer_id": "CUST-001",
        "segment": "Regular",
        "province_id": "P01",
        "signup_date": "2025-01-10",
        "op": OP_UPSERT,
        "source_lsn": 5000,
        "transaction_order": 1,
        "source_ts_ms": 1767226600000,
    }
    assert bronze["bronze_event_id"] == bronze_event_id(SAMPLE_CONFIG.customers_topic, 0, 10)
    assert bronze["op"] == OP_UPSERT
    assert bronze["customer_id"] == "CUST-001"
    assert bronze["signup_date"] == date(2025, 1, 10)
    assert bronze["before_image"] is None
    assert json.loads(bronze["after_image"])["signup_date"] == "2025-01-10"


def test_bridge_customer_record_handles_avro_initial_snapshot_without_txn_metadata() -> None:
    signup_days = (date(2025, 1, 10) - date(1970, 1, 1)).days
    change, quarantine, bronze = bridge_customer_record(
        b"\x00\x00\x00\x00\x01avro-key",
        b"\x00\x00\x00\x00\x02avro-val",
        topic=SAMPLE_CONFIG.customers_topic,
        partition=0,
        offset=0,
        record_timestamp=EVENT_TS,
        decoded_key={"customer_id": "CUST-SEED-1"},
        decoded_value={
            "op": "r",
            "before": None,
            "after": {
                "customer_id": "CUST-SEED-1",
                "segment": "VIP",
                "province_id": "P01",
                "signup_date": signup_days,
            },
            "source": {"lsn": None, "ts_ms": 1767226600000},
            "transaction": None,
            "ts_ms": 1767226600100,
        },
        key_frame_valid=True,
        value_frame_valid=True,
    )

    assert quarantine is None
    assert change is not None
    assert change["op"] == OP_UPSERT
    assert change["source_lsn"] == 0
    assert change["transaction_order"] == 0
    assert bronze["op"] == OP_UPSERT


def test_bridge_customer_record_handles_avro_delete_and_tombstone() -> None:
    signup_days = (date(2025, 1, 10) - date(1970, 1, 1)).days
    delete_change, delete_quarantine, delete_bronze = bridge_customer_record(
        b"\x00\x00\x00\x00\x01avro-key",
        b"\x00\x00\x00\x00\x02avro-val",
        topic=SAMPLE_CONFIG.customers_topic,
        partition=1,
        offset=5,
        record_timestamp=EVENT_TS,
        decoded_key={"customer_id": "CUST-002"},
        decoded_value={
            "op": "d",
            "before": {
                "customer_id": "CUST-002",
                "segment": "Premium",
                "province_id": "P02",
                "signup_date": signup_days,
            },
            "after": None,
            "source": {"lsn": 6000, "ts_ms": 1767227600000},
            "transaction": {"total_order": 2},
            "ts_ms": 1767227600200,
        },
        key_frame_valid=True,
        value_frame_valid=True,
    )

    assert delete_quarantine is None
    assert delete_change is not None
    assert delete_change["op"] == OP_DELETE
    assert delete_bronze["op"] == OP_DELETE
    assert json.loads(delete_bronze["before_image"])["customer_id"] == "CUST-002"
    assert delete_bronze["after_image"] is None

    tomb_change, tomb_quarantine, tomb_bronze = bridge_customer_record(
        b"\x00\x00\x00\x00\x01avro-key",
        None,
        topic=SAMPLE_CONFIG.customers_topic,
        partition=1,
        offset=6,
        record_timestamp=EVENT_TS,
        decoded_key={"customer_id": "CUST-002"},
        decoded_value=None,
        key_frame_valid=True,
        value_frame_valid=False,
    )

    assert tomb_quarantine is None
    assert tomb_change is not None
    assert tomb_change["op"] == OP_TOMBSTONE
    assert tomb_change["customer_id"] == "CUST-002"
    assert tomb_bronze["op"] == OP_TOMBSTONE
    assert tomb_bronze["customer_id"] == "CUST-002"


def test_bridge_customer_record_quarantines_avro_contract_violation_and_raw_injections() -> None:
    # 1. Valid Avro frame with null tracked attribute -> SchemaIncompatibleError + Bronze arrival
    change1, q1, bronze1 = bridge_customer_record(
        b"\x00\x00\x00\x00\x01avro-key",
        b"\x00\x00\x00\x00\x02avro-val",
        topic=SAMPLE_CONFIG.customers_topic,
        partition=0,
        offset=20,
        record_timestamp=EVENT_TS,
        decoded_key={"customer_id": "CUST-BAD-AVRO"},
        decoded_value={
            "op": "c",
            "before": None,
            "after": {
                "customer_id": "CUST-BAD-AVRO",
                "segment": None,
                "province_id": "P01",
                "signup_date": 20098,
            },
            "source": {"lsn": 7000, "ts_ms": 1767228600000},
            "transaction": {"total_order": 1},
        },
        key_frame_valid=True,
        value_frame_valid=True,
    )
    assert change1 is None
    assert q1 is not None
    assert q1["error_class"] == "SchemaIncompatibleError"
    assert q1["message_id"] == bronze1["bronze_event_id"]
    assert bronze1["op"] == "quarantined"
    assert bronze1["customer_id"] == "CUST-BAD-AVRO"

    # 2. Raw JSON DLQ drill injection (null segment, non-Avro bytes)
    raw_key = b'{"customer_id":"lakehouse-bad-001"}'
    raw_val = json.dumps(
        {
            "op": "c",
            "before": None,
            "after": {
                "customer_id": "lakehouse-bad-001",
                "segment": None,
                "province_id": "P01",
                "signup_date": "2025-01-10",
            },
            "source": {"lsn": 8000, "ts_ms": 1767229600000},
            "transaction": {"total_order": 1},
        }
    ).encode("utf-8")
    change2, q2, bronze2 = bridge_customer_record(
        raw_key,
        raw_val,
        topic=SAMPLE_CONFIG.customers_topic,
        partition=0,
        offset=21,
        record_timestamp=EVENT_TS,
    )
    assert change2 is None
    assert q2 is not None
    assert q2["error_class"] == "SchemaIncompatibleError"
    assert q2["raw_value_b64"] == base64.b64encode(raw_val).decode("ascii")
    assert q2["message_id"] == bronze2["bronze_event_id"]
    assert bronze2["op"] == "quarantined"

    # 3. Corrupt garbage bytes -> DeserializationError + Bronze arrival
    garbage = b"{invalid-json"
    change3, q3, bronze3 = bridge_customer_record(
        raw_key,
        garbage,
        topic=SAMPLE_CONFIG.customers_topic,
        partition=0,
        offset=22,
        record_timestamp=EVENT_TS,
    )
    assert change3 is None
    assert q3 is not None
    assert q3["error_class"] == "DeserializationError"
    assert q3["raw_value_b64"] == base64.b64encode(garbage).decode("ascii")
    assert bronze3["op"] == "quarantined"

    # 4. Null key -> NullKeyError
    change4, q4, bronze4 = bridge_customer_record(
        None,
        raw_val,
        topic=SAMPLE_CONFIG.customers_topic,
        partition=0,
        offset=23,
        record_timestamp=EVENT_TS,
    )
    assert change4 is None
    assert q4 is not None
    assert q4["error_class"] == "NullKeyError"
    assert bronze4["op"] == "quarantined"


def test_try_fetch_subject_schemas_returns_none_on_404_and_reraises_500(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def raise_404(_url: str, _subject: str) -> dict[int, dict[str, Any]]:
        response = requests.Response()
        response.status_code = 404
        raise requests.HTTPError("not found", response=response)

    monkeypatch.setattr(stream_module, "subject_schemas", raise_404)
    assert _try_fetch_subject_schemas("http://schema-registry:8081", "missing-value") is None

    def raise_500(_url: str, _subject: str) -> dict[int, dict[str, Any]]:
        response = requests.Response()
        response.status_code = 500
        raise requests.HTTPError("server error", response=response)

    monkeypatch.setattr(stream_module, "subject_schemas", raise_500)
    with pytest.raises(requests.HTTPError):
        _try_fetch_subject_schemas("http://schema-registry:8081", "broken-value")


# --- Spark-dependent framing and decoder tests (auto-skipped if pyspark unavailable) ---


def test_confluent_spark_frame_extracts_schema_id_and_binary_payload(spark: Any) -> None:
    framed_value = b"\x00\x00\x00\x00\x2aavro"
    source = spark.createDataFrame([(framed_value,)], ["value"])
    schema_id, payload = _confluent_frame_columns()

    decoded = source.select(schema_id.alias("schema_id"), payload.alias("payload")).first()

    assert decoded.schema_id == 42
    assert decoded.payload == b"avro"


def test_normalized_order_changes_converts_debezium_date_days_to_spark_date(spark: Any) -> None:
    from pyspark.sql.types import (
        BooleanType,
        IntegerType,
        LongType,
        StringType,
        StructField,
        StructType,
    )

    order_record = StructType(
        [
            StructField("order_id", StringType(), True),
            StructField("order_date", IntegerType(), True),
        ]
    )
    event = StructType(
        [
            StructField("op", StringType(), True),
            StructField("before", order_record, True),
            StructField("after", order_record, True),
            StructField(
                "source",
                StructType(
                    [
                        StructField("lsn", LongType(), True),
                        StructField("ts_ms", LongType(), True),
                    ]
                ),
                True,
            ),
            StructField(
                "transaction",
                StructType([StructField("total_order", LongType(), True)]),
                True,
            ),
        ]
    )
    source = spark.createDataFrame(
        [
            (
                {
                    "op": "c",
                    "before": None,
                    "after": {"order_id": "lakehouse-date-001", "order_date": 20774},
                    "source": {"lsn": 1, "ts_ms": 1_794_904_320_000},
                    "transaction": {"total_order": 1},
                },
                False,
            )
        ],
        StructType(
            [
                StructField("event", event, True),
                StructField("is_tombstone", BooleanType(), False),
            ]
        ),
    )

    normalized = _normalized_order_changes(source)
    row = normalized.first()

    assert normalized.schema["order_date"].dataType.typeName() == "date"
    assert row.order_date == date(2026, 11, 17)


def test_gold_event_records_use_debezium_source_ts_ms_not_envelope_ts_ms(spark: Any) -> None:
    from decimal import Decimal

    from pyspark.sql import functions as F
    from pyspark.sql.types import (
        BooleanType,
        DecimalType,
        LongType,
        StringType,
        StructField,
        StructType,
    )

    source_ts_ms = 1_760_000_000_000
    envelope_ts_ms = source_ts_ms + 5_000
    order_record = StructType(
        [
            StructField("order_id", StringType(), True),
            StructField("province_id", StringType(), True),
            StructField("order_net_amount", DecimalType(18, 2), True),
        ]
    )
    event = StructType(
        [
            StructField("op", StringType(), True),
            StructField("before", order_record, True),
            StructField("after", order_record, True),
            StructField(
                "source",
                StructType(
                    [
                        StructField("lsn", LongType(), True),
                        StructField("ts_ms", LongType(), True),
                    ]
                ),
                True,
            ),
            StructField(
                "transaction",
                StructType([StructField("total_order", LongType(), True)]),
                True,
            ),
            StructField("ts_ms", LongType(), True),
        ]
    )
    source = spark.createDataFrame(
        [
            (
                {
                    "op": "u",
                    "before": {
                        "order_id": "lakehouse-time-001",
                        "province_id": "province-a",
                        "order_net_amount": Decimal("10.00"),
                    },
                    "after": {
                        "order_id": "lakehouse-time-001",
                        "province_id": "province-b",
                        "order_net_amount": Decimal("12.50"),
                    },
                    "source": {"lsn": 10, "ts_ms": source_ts_ms},
                    "transaction": {"total_order": 1},
                    "ts_ms": envelope_ts_ms,
                },
                False,
            )
        ],
        StructType(
            [
                StructField("event", event, True),
                StructField("is_tombstone", BooleanType(), False),
            ]
        ),
    )

    normalized = _gold_event_records(source)
    event_time_epoch = normalized.select(F.col("event_time").cast("long")).first()[0]

    assert event_time_epoch == source_ts_ms // 1000
    assert event_time_epoch != envelope_ts_ms // 1000


def test_schema_decoder_distinguishes_tombstones_and_fails_unknown_ids(
    spark: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    import pyspark.sql.avro.functions as avro_functions
    from pyspark.sql import functions as F
    from pyspark.sql.types import IntegerType, LongType, StringType, StructField, StructType

    order_record = StructType(
        [
            StructField("order_id", StringType(), True),
            StructField("order_date", IntegerType(), True),
        ]
    )
    event_schema = StructType(
        [
            StructField("op", StringType(), True),
            StructField("before", order_record, True),
            StructField("after", order_record, True),
            StructField(
                "source",
                StructType(
                    [
                        StructField("lsn", LongType(), True),
                        StructField("ts_ms", LongType(), True),
                    ]
                ),
                True,
            ),
            StructField(
                "transaction",
                StructType([StructField("total_order", LongType(), True)]),
                True,
            ),
        ]
    )
    schema = {"type": "record", "name": "TestEnvelope"}
    decoder_options: list[dict[str, Any]] = []

    def json_decoder(payload: Any, _writer_schema: str, options: dict[str, Any]) -> Any:
        decoder_options.append(options)
        return F.from_json(payload.cast("string"), event_schema)

    monkeypatch.setattr(avro_functions, "from_avro", json_decoder)
    monkeypatch.setattr(stream_module, "subject_schemas", lambda *_args: {42: schema})
    monkeypatch.setattr(stream_module, "latest_subject_schema", lambda *_args: schema)

    event = {
        "op": "c",
        "before": None,
        "after": {"order_id": "lakehouse-schema-001", "order_date": 20774},
        "source": {"lsn": 1, "ts_ms": 1_794_904_320_000},
        "transaction": {"total_order": 1},
    }

    def frame(schema_id: int, value: dict[str, Any]) -> bytes:
        payload = json.dumps(value).encode("utf-8")
        return b"\x00" + schema_id.to_bytes(4, "big") + payload

    raw = spark.createDataFrame([(frame(42, event),), (None,)], "value BINARY")
    decoded = _schema_decoder(spark, raw, "http://schema-registry", "orders-value")
    normalized = _normalized_order_changes(decoded).select("order_id", "order_date", "op")
    rows = normalized.collect()

    upsert = next(row for row in rows if row.op == "upsert")
    tombstone = next(row for row in rows if row.op == "tombstone")
    assert upsert.order_date == date(2026, 11, 17)
    assert tombstone.order_id is None
    assert decoder_options and all(option["mode"] == "FAILFAST" for option in decoder_options)

    unknown_id = spark.createDataFrame([(frame(99, event),)], "value BINARY")
    with pytest.raises(Exception, match="Unknown Confluent schema ID"):
        _schema_decoder(spark, unknown_id, "http://schema-registry", "orders-value").collect()


def _prepared_change(
    *,
    customer_id: str,
    segment: str,
    province_id: str,
    signup_date: str,
    op: str,
    lsn: int,
    event_date: str,
    offset: int,
) -> _PreparedCustomerChange:
    ts_ms = int(datetime.fromisoformat(f"{event_date}T00:00:00+00:00").timestamp() * 1000)
    change = {
        "customer_id": customer_id,
        "segment": segment,
        "province_id": province_id,
        "signup_date": signup_date,
        "op": op,
        "source_lsn": lsn,
        "transaction_order": 1,
        "source_ts_ms": ts_ms,
    }
    raw_key = json.dumps({"customer_id": customer_id}, sort_keys=True).encode("utf-8")
    raw_val = json.dumps(change, sort_keys=True).encode("utf-8")
    return _PreparedCustomerChange(
        change=change,
        raw_key=raw_key,
        raw_value=raw_val,
        topic=SAMPLE_CONFIG.customers_topic,
        partition=0,
        offset=offset,
        record_timestamp=EVENT_TS,
    )


def test_apply_customer_changes_fail_closed_quarantines_late_event_and_preserves_clean_lifecycle() -> (
    None
):
    state: list[dict[str, Any]] = []

    def in_memory_apply(_spark: Any, _path: str, batches: Any) -> list[dict[str, Any]]:
        nonlocal state
        state = apply_changes(state, batches)
        return state

    prepared = [
        _prepared_change(
            customer_id="lakehouse-scd2-life-001",
            segment="Regular",
            province_id="province-01",
            signup_date="2025-01-01",
            op=OP_UPSERT,
            lsn=100,
            event_date="2025-02-01",
            offset=0,
        ),
        _prepared_change(
            customer_id="lakehouse-scd2-life-001",
            segment="VIP",
            province_id="province-01",
            signup_date="2025-01-01",
            op=OP_UPSERT,
            lsn=200,
            event_date="2025-02-10",
            offset=1,
        ),
        _prepared_change(
            customer_id="lakehouse-scd2-life-001",
            segment="Premium",
            province_id="province-01",
            signup_date="2025-01-01",
            op=OP_UPSERT,
            lsn=300,
            event_date="2025-02-20",
            offset=2,
        ),
        _prepared_change(
            customer_id="lakehouse-scd2-life-001",
            segment="Premium",
            province_id="province-01",
            signup_date="2025-01-01",
            op=OP_DELETE,
            lsn=400,
            event_date="2025-03-01",
            offset=3,
        ),
        _prepared_change(
            customer_id="lakehouse-scd2-life-001",
            segment="VIP",
            province_id="province-01",
            signup_date="2025-01-01",
            op=OP_UPSERT,
            lsn=500,
            event_date="2025-03-10",
            offset=4,
        ),
        _prepared_change(
            customer_id="lakehouse-scd2-del-001",
            segment="Regular",
            province_id="province-02",
            signup_date="2025-01-05",
            op=OP_UPSERT,
            lsn=600,
            event_date="2025-02-05",
            offset=5,
        ),
        _prepared_change(
            customer_id="lakehouse-scd2-del-001",
            segment="Regular",
            province_id="province-02",
            signup_date="2025-01-05",
            op=OP_DELETE,
            lsn=700,
            event_date="2025-02-15",
            offset=6,
        ),
        # Late out-of-order event with higher LSN and earlier timestamp (2025-02-15 < 2025-03-10)
        _prepared_change(
            customer_id="lakehouse-scd2-life-001",
            segment="Regular",
            province_id="province-01",
            signup_date="2025-01-01",
            op=OP_UPSERT,
            lsn=800,
            event_date="2025-02-15",
            offset=7,
        ),
        # Clean customer in the exact same late wave must still be applied cleanly
        _prepared_change(
            customer_id="lakehouse-scd2-clean-001",
            segment="VIP",
            province_id="province-03",
            signup_date="2025-01-01",
            op=OP_UPSERT,
            lsn=900,
            event_date="2025-03-12",
            offset=8,
        ),
    ]

    applied_count, quarantined = _apply_customer_changes_fail_closed(
        None,
        "memory://dim_customer_scd2",
        prepared,
        apply_fn=in_memory_apply,
    )

    assert applied_count == 8
    assert len(quarantined) == 1
    assert quarantined[0]["error_class"] == "OutOfOrderEventError"
    assert quarantined[0]["message_id"] == bronze_event_id(SAMPLE_CONFIG.customers_topic, 0, 7)

    life_rows = [r for r in state if r["customer_id"] == "lakehouse-scd2-life-001"]
    del_rows = [r for r in state if r["customer_id"] == "lakehouse-scd2-del-001"]
    clean_rows = [r for r in state if r["customer_id"] == "lakehouse-scd2-clean-001"]

    assert len(life_rows) == 5
    assert sum(1 for r in life_rows if not r["is_deleted"]) == 4
    assert life_rows[-1]["segment"] == "VIP"
    assert life_rows[-1]["is_current"] is True
    assert life_rows[-1]["is_deleted"] is False
    late_ms = int(datetime.fromisoformat("2025-02-15T00:00:00+00:00").timestamp() * 1000)
    assert all(r["valid_from"] != late_ms for r in life_rows)

    assert len(del_rows) == 2
    assert del_rows[0]["is_current"] is False and del_rows[0]["is_deleted"] is False
    assert del_rows[1]["is_current"] is True and del_rows[1]["is_deleted"] is True

    assert len(clean_rows) == 1
    assert clean_rows[0]["segment"] == "VIP"


def test_apply_customer_changes_fail_closed_quarantines_same_timestamp_tie_but_reraises_conflict() -> (
    None
):
    state: list[dict[str, Any]] = []

    def in_memory_apply(_spark: Any, _path: str, batches: Any) -> list[dict[str, Any]]:
        nonlocal state
        state = apply_changes(state, batches)
        return state

    first = _prepared_change(
        customer_id="CUST-TIE",
        segment="Regular",
        province_id="province-01",
        signup_date="2025-01-01",
        op=OP_UPSERT,
        lsn=100,
        event_date="2025-02-01",
        offset=10,
    )
    same_ts_tie = _prepared_change(
        customer_id="CUST-TIE",
        segment="VIP",
        province_id="province-01",
        signup_date="2025-01-01",
        op=OP_UPSERT,
        lsn=200,
        event_date="2025-02-01",
        offset=11,
    )
    clean_peer = _prepared_change(
        customer_id="CUST-PEER",
        segment="Premium",
        province_id="province-01",
        signup_date="2025-01-01",
        op=OP_UPSERT,
        lsn=201,
        event_date="2025-02-02",
        offset=12,
    )

    applied_count, quarantined = _apply_customer_changes_fail_closed(
        None,
        "memory://dim_customer_scd2",
        [first, same_ts_tie, clean_peer],
        apply_fn=in_memory_apply,
    )
    assert applied_count == 2
    assert len(quarantined) == 1
    assert quarantined[0]["error_class"] == "OutOfOrderEventError"
    assert quarantined[0]["message_id"] == bronze_event_id(SAMPLE_CONFIG.customers_topic, 0, 11)
    assert any(r["customer_id"] == "CUST-PEER" for r in state)

    conflicting_same_lsn = _prepared_change(
        customer_id="CUST-TIE",
        segment="Premium",
        province_id="province-01",
        signup_date="2025-01-01",
        op=OP_UPSERT,
        lsn=100,
        event_date="2025-02-01",
        offset=13,
    )
    with pytest.raises(ValueError, match="conflicting payload"):
        _apply_customer_changes_fail_closed(
            None,
            "memory://dim_customer_scd2",
            [conflicting_same_lsn],
            apply_fn=in_memory_apply,
        )
