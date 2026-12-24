"""Unit tests for idempotent Silver order Delta MERGE helpers."""

from __future__ import annotations

from datetime import date
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest

from dataforge.lakehouse.envelopes import decode_debezium_envelope, to_order_change_row
from dataforge.lakehouse.merge import (
    CURRENT_ORDERS_VIEW,
    build_merge_condition,
    build_newer_version_condition,
    merge_order_changes,
    prepare_merge_batch,
)
from dataforge.lakehouse.operations import OP_DELETE, OP_TOMBSTONE, OP_UPSERT


def test_merge_builder_uses_pk_and_monotonic_source_version() -> None:
    assert build_merge_condition() == "t.order_id = s.order_id"
    version_guard = build_newer_version_condition()
    assert "coalesce(s.source_lsn, -1) > coalesce(t.source_lsn, -1)" in version_guard
    assert "coalesce(s.source_lsn, -1) = coalesce(t.source_lsn, -1)" in version_guard
    assert "coalesce(s.transaction_order, -1) > coalesce(t.transaction_order, -1)" in version_guard


def test_merge_builder_rejects_unsafe_identifiers() -> None:
    with pytest.raises(ValueError, match="invalid SQL identifier"):
        build_merge_condition(key_column="order_id OR 1=1")


def test_merge_order_changes_validates_arguments_before_spark() -> None:
    with pytest.raises(ValueError, match="batch_id"):
        merge_order_changes(None, "/tmp/unused", batch_id=-1, transaction_app_id="app-1")
    with pytest.raises(ValueError, match="transaction_app_id"):
        merge_order_changes(None, "/tmp/unused", batch_id=0, transaction_app_id="   ")
    with pytest.raises(ValueError, match="invalid SQL identifier"):
        merge_order_changes(
            None,
            "/tmp/unused",
            batch_id=0,
            transaction_app_id="app-1",
            partition_by=("order_date; DROP TABLE x",),
        )


def _spark_schema() -> Any:
    from pyspark.sql.types import DecimalType, LongType, StringType, StructField, StructType

    return StructType(
        [
            StructField("order_id", StringType(), False),
            StructField("status", StringType(), True),
            StructField("order_net_amount", DecimalType(18, 2), True),
            StructField("source_lsn", LongType(), True),
            StructField("transaction_order", LongType(), True),
            StructField("op", StringType(), False),
        ]
    )


def _row(
    order_id: str,
    status: str | None,
    amount: str | None,
    lsn: int | None,
    txn_order: int | None,
    op: str,
) -> tuple[Any, ...]:
    parsed_amount = None if amount is None else Decimal(amount)
    return (order_id, status, parsed_amount, lsn, txn_order, op)


def test_static_dataframe_dedupes_by_lsn_and_delta_merge_is_replay_safe(
    spark: Any, tmp_path: Path
) -> None:
    schema = _spark_schema()
    batch = spark.createDataFrame(
        [
            _row("ord-1", "created", "10.00", 101, 1, OP_UPSERT),
            _row("ord-1", "paid", "12.00", 110, 2, OP_UPSERT),
            _row("ord-1", "stale", "11.00", 109, 1, OP_UPSERT),
            _row("ord-2", "created", "30.00", 200, 1, OP_UPSERT),
            _row("ord-2", "deleted", "30.00", 201, 1, OP_DELETE),
            _row("ord-3", None, None, 202, 1, OP_TOMBSTONE),
        ],
        schema,
    )
    prepared = prepare_merge_batch(batch).collect()
    assert len(prepared) == 2
    assert {row.order_id: row.source_lsn for row in prepared} == {"ord-1": 110, "ord-2": 201}
    assert {row.order_id: row.op for row in prepared} == {
        "ord-1": OP_UPSERT,
        "ord-2": OP_DELETE,
    }

    target = tmp_path / "silver_orders"
    assert merge_order_changes(batch, target, batch_id=0, transaction_app_id="unit-silver")
    table = spark.read.format("delta").load(str(target))
    table_rows = {row.order_id: row for row in table.collect()}
    assert table_rows["ord-1"].status == "paid"
    assert table_rows["ord-1"].order_net_amount == Decimal("12.00")
    assert table_rows["ord-1"].is_deleted is False
    assert table_rows["ord-2"].is_deleted is True
    assert [row.order_id for row in spark.table(CURRENT_ORDERS_VIEW).collect()] == ["ord-1"]

    assert not merge_order_changes(batch, target, batch_id=0, transaction_app_id="unit-silver")
    assert merge_order_changes(batch, target, batch_id=1, transaction_app_id="unit-silver")
    assert spark.read.format("delta").load(str(target)).count() == 2
    assert spark.table(CURRENT_ORDERS_VIEW).count() == 1

    delete = spark.createDataFrame(
        [_row("ord-1", "paid", "12.00", 111, 1, OP_DELETE)],
        schema,
    )
    assert merge_order_changes(delete, target, batch_id=2, transaction_app_id="unit-silver")
    assert (
        spark.read.format("delta").load(str(target)).filter("order_id = 'ord-1'").first().is_deleted
    )

    stale_insert = spark.createDataFrame(
        [_row("ord-1", "stale-after-delete", "13.00", 110, 4, OP_UPSERT)],
        schema,
    )
    assert merge_order_changes(stale_insert, target, batch_id=3, transaction_app_id="unit-silver")
    deleted = spark.read.format("delta").load(str(target)).filter("order_id = 'ord-1'").first()
    assert deleted.is_deleted is True
    assert deleted.source_lsn == 111
    assert not any(
        row.order_id == "ord-1" for row in spark.table(CURRENT_ORDERS_VIEW).collect()
    )

    snapshot = spark.createDataFrame(
        [_row("ord-4", "created", "1.00", None, None, OP_UPSERT)],
        schema,
    )
    assert merge_order_changes(snapshot, target, batch_id=4, transaction_app_id="unit-silver")
    update = spark.createDataFrame(
        [_row("ord-4", "paid", "2.00", 300, 1, OP_UPSERT)],
        schema,
    )
    assert merge_order_changes(update, target, batch_id=5, transaction_app_id="unit-silver")
    row = spark.read.format("delta").load(str(target)).filter("order_id = 'ord-4'").first()
    assert row.order_id == "ord-4"
    assert row.status == "paid"
    assert row.order_net_amount == Decimal("2.00")


def test_decoded_delete_flows_through_shared_operation_into_soft_delete(
    spark: Any, tmp_path: Path
) -> None:
    from pyspark.sql.types import StructType

    schema = _spark_schema()
    source_row = {
        "order_id": "ord-decoded-delete",
        "status": "paid",
        "order_net_amount": Decimal("15.00"),
    }
    change = decode_debezium_envelope(
        {
            "op": "d",
            "before": source_row,
            "after": None,
            "source": {"lsn": 900, "ts_ms": 1_760_000_000_000},
            "transaction": {"total_order": 2},
        },
        key={"order_id": "ord-decoded-delete"},
    )
    normalized = to_order_change_row(change)
    assert normalized["op"] == OP_DELETE
    row = tuple(normalized[column] for column in schema.fieldNames() if column in normalized)
    sub_schema = StructType([field for field in schema.fields if field.name in normalized])
    batch = spark.createDataFrame([row], sub_schema)

    target = tmp_path / "decoded-delete"
    assert merge_order_changes(batch, target, batch_id=0, transaction_app_id="decoded-query-id")
    stored = spark.read.format("delta").load(str(target)).first()
    assert stored.order_id == "ord-decoded-delete"
    assert stored.is_deleted is True
    assert spark.table(CURRENT_ORDERS_VIEW).count() == 0


def test_merge_order_changes_creates_partitioned_delta_table(spark: Any, tmp_path: Path) -> None:
    from pyspark.sql.types import (
        DateType,
        DecimalType,
        LongType,
        StringType,
        StructField,
        StructType,
    )

    schema = StructType(
        [
            StructField("order_id", StringType(), False),
            StructField("order_date", DateType(), False),
            StructField("status", StringType(), True),
            StructField("order_net_amount", DecimalType(18, 2), True),
            StructField("source_lsn", LongType(), True),
            StructField("transaction_order", LongType(), True),
            StructField("source_ts_ms", LongType(), True),
            StructField("op", StringType(), False),
        ]
    )
    batch = spark.createDataFrame(
        [
            (
                "ord-part-1",
                date(2026, 11, 17),
                "created",
                Decimal("25.00"),
                500,
                1,
                1_765_000_000_000,
                OP_UPSERT,
            )
        ],
        schema,
    )
    target = tmp_path / "partitioned_orders"
    assert merge_order_changes(
        batch,
        target,
        batch_id=0,
        transaction_app_id="part-query",
        partition_by=("order_date",),
    )
    assert (target / "order_date=2026-11-17").is_dir()
    stored = spark.read.format("delta").load(str(target)).first()
    assert stored.source_ts_ms == 1_765_000_000_000
