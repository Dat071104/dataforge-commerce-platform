"""Spark + Delta Lake writers for the isolated GCS lakehouse spike."""

from __future__ import annotations

import hashlib
import time
from collections.abc import Iterable
from datetime import date, datetime, timedelta, timezone
from typing import Any

from dataforge.lakehouse.config import LakehouseConfig

ORDERS_COLUMNS: tuple[str, ...] = (
    "order_id",
    "customer_id",
    "order_date",
    "province_id",
    "status",
    "quantity",
    "net_amount_vnd",
    "is_deleted",
    "change_seq",
    "source_updated_at",
)
TYPE_PROBE_COLUMNS: tuple[str, ...] = (
    "customer_id",
    "valid_from_ms",
    "valid_to_ms",
    "order_date_days",
    "is_current",
    "segment",
)
BASE_DATE = date(2026, 1, 1)
BASE_EPOCH_MS = 1767225600000
BASE_EPOCH_DAYS = BASE_DATE.toordinal() - date(1970, 1, 1).toordinal()
PARTITION_DAYS = 30
LOYALTY_TIERS: tuple[str, ...] = ("BRONZE", "SILVER", "GOLD", "PLATINUM")
SEGMENTS: tuple[str, ...] = ("STANDARD", "VIP", "WHOLESALE")


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def canonical_hash_from_row_hashes(row_hashes: Iterable[str]) -> str:
    """Hash sorted per-row SHA-256 hex digests into one deterministic table digest."""
    ordered = sorted(row_hashes)
    return hashlib.sha256("".join(ordered).encode("utf-8")).hexdigest()


def orders_expected_partition_rows(row_count: int) -> dict[str, int]:
    """Return the deterministic per-order_date row distribution for the synthetic generator."""
    if row_count < 0:
        raise ValueError("row_count must be non-negative")
    counts: dict[str, int] = {}
    remainder = row_count % PARTITION_DAYS
    base = row_count // PARTITION_DAYS
    for day_offset in range(PARTITION_DAYS):
        day = BASE_DATE + timedelta(days=day_offset)
        counts[day.isoformat()] = base + (1 if day_offset < remainder else 0)
    return counts


def type_probe_expected_summary(customer_count: int = 50) -> dict[str, int]:
    """Return expected aggregates for the deterministic dim_customer_scd2 type probe table."""
    if customer_count < 1:
        raise ValueError("customer_count must be positive")
    span_days = 30
    return {
        "row_count": customer_count * 2,
        "closed_rows": customer_count,
        "open_rows": customer_count,
        "min_valid_from_ms": BASE_EPOCH_MS,
        "max_valid_to_ms": BASE_EPOCH_MS + (customer_count - 1 + span_days) * 86_400_000,
        "min_order_date_days": BASE_EPOCH_DAYS,
        "max_order_date_days": BASE_EPOCH_DAYS + min(customer_count, PARTITION_DAYS) - 1,
    }


def create_spark_session(config: LakehouseConfig) -> Any:
    """Build the Spark session configured for Delta Lake and metadata-authenticated GCS access."""
    from pyspark.sql import SparkSession  # type: ignore[import-not-found]

    builder = (
        SparkSession.builder.appName("dataforge-lakehouse-spike")
        .master("local[4]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.ui.enabled", "false")
        .config("spark.hadoop.fs.gs.impl", "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem")
        .config(
            "spark.hadoop.fs.AbstractFileSystem.gs.impl",
            "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFS",
        )
        .config("spark.hadoop.fs.gs.auth.type", "COMPUTE_ENGINE")
        .config("spark.hadoop.fs.gs.project.id", config.project_id)
    )
    session: Any = builder.getOrCreate()
    session.sparkContext.setLogLevel("WARN")
    return session


def _orders_dataframe(
    spark: Any,
    *,
    start_id: int,
    row_count: int,
    with_loyalty_tier: bool,
) -> Any:
    from pyspark.sql import functions as F

    ids = spark.range(start_id, start_id + row_count)
    id_col = F.col("id")
    day_offset = id_col % F.lit(PARTITION_DAYS)
    quantity = ((id_col % F.lit(5)) + F.lit(1)).cast("int")
    statuses = ("completed", "shipped", "pending", "cancelled")
    columns = [
        F.format_string("ORD-%07d", (id_col + F.lit(1)).cast("int")).alias("order_id"),
        F.format_string(
            "CUST-%06d",
            (((id_col * F.lit(37)) % F.lit(5000)) + F.lit(1)).cast("int"),
        ).alias("customer_id"),
        F.date_add(F.to_date(F.lit(BASE_DATE.isoformat())), day_offset.cast("int")).alias(
            "order_date"
        ),
        F.format_string(
            "PROV-%02d",
            (((id_col * F.lit(7)) % F.lit(63)) + F.lit(1)).cast("int"),
        ).alias("province_id"),
        F.element_at(
            F.array(*[F.lit(status) for status in statuses]),
            ((id_col % F.lit(4)) + F.lit(1)).cast("int"),
        ).alias("status"),
        quantity.alias("quantity"),
        (
            quantity * (F.lit(100_000) + ((id_col * F.lit(7919)) % F.lit(900_000)))
        ).cast("bigint").alias("net_amount_vnd"),
        ((id_col % F.lit(97)) == F.lit(0)).alias("is_deleted"),
        ((id_col % F.lit(50)) + F.lit(1)).cast("bigint").alias("change_seq"),
        F.to_timestamp(
            F.from_unixtime(
                F.lit(BASE_EPOCH_MS // 1000)
                + day_offset * F.lit(86_400)
                + ((id_col * F.lit(13)) % F.lit(86_400))
            )
        ).alias("source_updated_at"),
    ]
    if with_loyalty_tier:
        columns.append(
            F.element_at(
                F.array(*[F.lit(tier) for tier in LOYALTY_TIERS]),
                ((id_col % F.lit(4)) + F.lit(1)).cast("int"),
            ).alias("loyalty_tier")
        )
    return ids.select(*columns)


def _type_probe_dataframe(spark: Any, customer_count: int) -> Any:
    from pyspark.sql import functions as F

    ids = spark.range(0, customer_count * 2)
    customer_idx = F.floor(F.col("id") / F.lit(2)).cast("bigint")
    version = F.col("id") % F.lit(2)
    valid_from_ms = (
        F.lit(BASE_EPOCH_MS)
        + customer_idx * F.lit(86_400_000)
        + version * F.lit(30 * 86_400_000)
    )
    valid_to_ms = (
        F.when(version == F.lit(0), valid_from_ms + F.lit(30 * 86_400_000))
        .otherwise(F.lit(None).cast("long"))
        .cast("bigint")
    )
    order_date_days = (
        F.lit(BASE_EPOCH_DAYS) + (customer_idx % F.lit(PARTITION_DAYS))
    ).cast("int")
    segment = F.element_at(
        F.array(*[F.lit(value) for value in SEGMENTS]),
        ((customer_idx % F.lit(3)) + F.lit(1)).cast("int"),
    )
    return ids.select(
        F.format_string("CUST-%06d", (customer_idx + F.lit(1)).cast("int")).alias(
            "customer_id"
        ),
        valid_from_ms.cast("bigint").alias("valid_from_ms"),
        valid_to_ms.alias("valid_to_ms"),
        order_date_days.alias("order_date_days"),
        (version == F.lit(1)).alias("is_current"),
        segment.alias("segment"),
    )


def _canonical_row_hash_col(F: Any) -> Any:
    payload = F.concat_ws(
        "|",
        F.col("order_id"),
        F.col("customer_id"),
        F.date_format(F.col("order_date"), "yyyy-MM-dd"),
        F.col("province_id"),
        F.col("status"),
        F.col("quantity").cast("string"),
        F.col("net_amount_vnd").cast("string"),
        F.when(F.col("is_deleted"), F.lit("true")).otherwise(F.lit("false")),
        F.col("change_seq").cast("string"),
        (F.unix_timestamp(F.col("source_updated_at")) * F.lit(1000)).cast("string"),
    )
    return F.lower(F.sha2(payload, 256))


def _latest_delta_history(spark: Any, uri: str) -> dict[str, Any] | None:
    from pyspark.sql import functions as F

    try:
        rows = (
            spark.sql(f"DESCRIBE HISTORY delta.`{uri}`")
            .orderBy(F.col("version").desc())
            .limit(1)
            .collect()
        )
    except Exception:  # noqa: BLE001 - history is supporting evidence, not a write gate
        return None
    if not rows:
        return None
    row = rows[0]
    timestamp_value = row["timestamp"]
    timestamp_text = (
        timestamp_value.strftime("%Y-%m-%dT%H:%M:%SZ")
        if hasattr(timestamp_value, "strftime")
        else str(timestamp_value)
    )
    return {
        "version": int(row["version"]),
        "operation": str(row["operation"]),
        "timestamp_utc": timestamp_text,
    }


def compute_orders_canonical_hash(spark: Any, uri: str) -> dict[str, Any]:
    """Read the Delta table back and compute its canonical hash and partition inventory."""
    from pyspark.sql import functions as F

    data = spark.read.format("delta").load(uri)
    rows = (
        data.select(_canonical_row_hash_col(F).alias("row_hash"))
        .orderBy("row_hash")
        .collect()
    )
    row_hashes = [str(row["row_hash"]) for row in rows]
    partition_rows = {
        str(row["order_date"]): int(row["count"])
        for row in data.groupBy("order_date").count().orderBy("order_date").collect()
    }
    totals = data.agg(
        F.count("*").alias("row_count"),
        F.coalesce(F.sum("net_amount_vnd"), F.lit(0)).alias("total_net_amount_vnd"),
        F.coalesce(F.sum("quantity"), F.lit(0)).alias("total_quantity"),
    ).collect()[0]
    return {
        "row_count": len(row_hashes),
        "canonical_sha256": canonical_hash_from_row_hashes(row_hashes),
        "partition_count": len(partition_rows),
        "partition_rows": partition_rows,
        "total_net_amount_vnd": int(totals["total_net_amount_vnd"]),
        "total_quantity": int(totals["total_quantity"]),
    }


def write_orders_delta(
    spark: Any,
    config: LakehouseConfig,
    row_count: int = 120_000,
) -> dict[str, Any]:
    """Write the partitioned synthetic orders Delta table and return read-back measures."""
    started_at = utc_now_iso()
    started = time.monotonic()
    frame = _orders_dataframe(
        spark,
        start_id=0,
        row_count=row_count,
        with_loyalty_tier=False,
    )
    (
        frame.write.format("delta")
        .mode("overwrite")
        .partitionBy("order_date")
        .option("overwriteSchema", "true")
        .save(config.orders_uri)
    )
    readback = compute_orders_canonical_hash(spark, config.orders_uri)
    expected_partitions = orders_expected_partition_rows(row_count)
    if readback["row_count"] != row_count:
        raise RuntimeError(
            f"Delta row count mismatch: expected {row_count}, got {readback['row_count']}"
        )
    if readback["partition_rows"] != expected_partitions:
        raise RuntimeError("Delta partition distribution does not match the deterministic generator")
    return {
        "started_at_utc": started_at,
        "finished_at_utc": utc_now_iso(),
        "elapsed_seconds": round(time.monotonic() - started, 3),
        "uri": config.orders_uri,
        **readback,
        "expected_partition_rows_match": True,
        "delta_history": _latest_delta_history(spark, config.orders_uri),
    }


def write_type_probe_delta(
    spark: Any,
    config: LakehouseConfig,
    customer_count: int = 50,
) -> dict[str, Any]:
    """Write the dim_customer_scd2 type probe table and return read-back measures."""
    from pyspark.sql import functions as F

    started_at = utc_now_iso()
    started = time.monotonic()
    frame = _type_probe_dataframe(spark, customer_count)
    (
        frame.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(config.type_probe_uri)
    )
    probe = spark.read.format("delta").load(config.type_probe_uri)
    summary_row = probe.agg(
        F.count("*").alias("row_count"),
        F.sum(F.when(F.col("valid_to_ms").isNull(), F.lit(1)).otherwise(F.lit(0))).alias(
            "open_rows"
        ),
        F.min("valid_from_ms").alias("min_valid_from_ms"),
        F.max("valid_to_ms").alias("max_valid_to_ms"),
        F.min("order_date_days").alias("min_order_date_days"),
        F.max("order_date_days").alias("max_order_date_days"),
    ).collect()[0]
    actual = {
        "row_count": int(summary_row["row_count"]),
        "open_rows": int(summary_row["open_rows"]),
        "min_valid_from_ms": int(summary_row["min_valid_from_ms"]),
        "max_valid_to_ms": int(summary_row["max_valid_to_ms"]),
        "min_order_date_days": int(summary_row["min_order_date_days"]),
        "max_order_date_days": int(summary_row["max_order_date_days"]),
    }
    expected = type_probe_expected_summary(customer_count)
    expected_actual = {key: expected[key] for key in actual}
    expected_actual["closed_rows"] = expected["closed_rows"]
    actual_with_closed = dict(actual)
    actual_with_closed["closed_rows"] = actual["row_count"] - actual["open_rows"]
    if actual_with_closed != expected_actual:
        raise RuntimeError(
            f"Type probe read-back mismatch: expected {expected_actual}, got {actual_with_closed}"
        )
    schema = [
        {
            "name": field.name,
            "type": field.dataType.simpleString(),
            "nullable": bool(field.nullable),
        }
        for field in probe.schema.fields
    ]
    return {
        "started_at_utc": started_at,
        "finished_at_utc": utc_now_iso(),
        "elapsed_seconds": round(time.monotonic() - started, 3),
        "uri": config.type_probe_uri,
        "row_count": actual["row_count"],
        "closed_rows": actual_with_closed["closed_rows"],
        "open_rows": actual["open_rows"],
        "min_valid_from_ms": actual["min_valid_from_ms"],
        "max_valid_to_ms": actual["max_valid_to_ms"],
        "min_order_date_days": actual["min_order_date_days"],
        "max_order_date_days": actual["max_order_date_days"],
        "schema": schema,
        "delta_history": _latest_delta_history(spark, config.type_probe_uri),
    }


def evolve_add_loyalty_tier(
    spark: Any,
    config: LakehouseConfig,
    existing_rows: int = 120_000,
    new_rows: int = 1_000,
) -> dict[str, Any]:
    """Add nullable loyalty_tier to the Delta table and append a new populated batch."""
    from pyspark.sql import functions as F

    started_at = utc_now_iso()
    started = time.monotonic()
    before_frame = spark.read.format("delta").load(config.orders_uri)
    schema_before = [field.name for field in before_frame.schema.fields]
    if "loyalty_tier" in schema_before:
        raise RuntimeError("loyalty_tier already exists; evolve expects a pre-evolution table")
    before_count = int(before_frame.count())
    if before_count != existing_rows:
        raise RuntimeError(
            f"Pre-evolution row count mismatch: expected {existing_rows}, got {before_count}"
        )
    spark.sql(f"ALTER TABLE delta.`{config.orders_uri}` ADD COLUMNS (loyalty_tier STRING)")
    new_frame = _orders_dataframe(
        spark,
        start_id=existing_rows,
        row_count=new_rows,
        with_loyalty_tier=True,
    )
    new_frame.write.format("delta").mode("append").save(config.orders_uri)
    after_frame = spark.read.format("delta").load(config.orders_uri)
    schema_after = [field.name for field in after_frame.schema.fields]
    if "loyalty_tier" not in schema_after:
        raise RuntimeError("loyalty_tier was not added to the Delta schema")
    expected_total = existing_rows + new_rows
    readback = compute_orders_canonical_hash(spark, config.orders_uri)
    if readback["row_count"] != expected_total:
        raise RuntimeError(
            f"Post-evolution row count mismatch: expected {expected_total}, got {readback['row_count']}"
        )
    expected_partitions = orders_expected_partition_rows(expected_total)
    if readback["partition_rows"] != expected_partitions:
        raise RuntimeError("Post-evolution partition distribution does not match the generator")
    non_null_rows = int(after_frame.filter(F.col("loyalty_tier").isNotNull()).count())
    if non_null_rows != new_rows:
        raise RuntimeError(
            f"loyalty_tier non-null rows mismatch: expected {new_rows}, got {non_null_rows}"
        )
    loyalty_tier_counts = {
        ("NULL" if row["loyalty_tier"] is None else str(row["loyalty_tier"])): int(row["count"])
        for row in after_frame.groupBy("loyalty_tier").count().orderBy("loyalty_tier").collect()
    }
    return {
        "started_at_utc": started_at,
        "finished_at_utc": utc_now_iso(),
        "elapsed_seconds": round(time.monotonic() - started, 3),
        "uri": config.orders_uri,
        "schema_before": schema_before,
        "schema_after": schema_after,
        "added_column": "loyalty_tier",
        "added_column_type": "string",
        "existing_rows": existing_rows,
        "new_rows": new_rows,
        **readback,
        "loyalty_tier_non_null_rows": non_null_rows,
        "loyalty_tier_counts": loyalty_tier_counts,
        "expected_partition_rows_match": True,
        "delta_history": _latest_delta_history(spark, config.orders_uri),
    }
