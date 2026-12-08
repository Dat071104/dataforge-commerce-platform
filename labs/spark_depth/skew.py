"""Skew measurement, deterministic Zipf transform, and join strategies."""

from __future__ import annotations

import hashlib
import json
import math
import statistics
from bisect import bisect_left
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

SKEW_STRATEGIES: tuple[str, ...] = (
    "default_no_aqe",
    "aqe_skew",
    "manual_salting",
    "broadcast",
)


def order_items_schema() -> Any:
    """Return the Spark StructType for ``order_items`` CSV/Parquet inputs."""
    from pyspark.sql import types as T

    return T.StructType(
        [
            T.StructField("order_item_id", T.StringType(), False),
            T.StructField("order_id", T.StringType(), False),
            T.StructField("product_id", T.StringType(), False),
            T.StructField("quantity", T.LongType(), False),
            T.StructField("unit_price", T.DecimalType(18, 2), False),
            T.StructField("discount_pct", T.DecimalType(8, 4), False),
        ]
    )


def products_schema() -> Any:
    """Return the Spark StructType for ``products`` CSV/Parquet inputs."""
    from pyspark.sql import types as T

    return T.StructType(
        [
            T.StructField("product_id", T.StringType(), False),
            T.StructField("category", T.StringType(), False),
            T.StructField("subcategory", T.StringType(), False),
            T.StructField("base_price", T.DecimalType(18, 2), False),
            T.StructField("unit_cogs", T.DecimalType(18, 2), False),
        ]
    )


def summarize_key_counts(counts: list[tuple[str, int]]) -> dict[str, Any]:
    """Compute skew summary statistics from ``(key, count)`` pairs."""
    if not counts:
        raise ValueError("cannot summarize an empty key-count distribution")
    ordered = sorted(counts, key=lambda item: (-int(item[1]), str(item[0])))
    total_rows = sum(int(count) for _, count in ordered)
    if total_rows <= 0:
        raise ValueError("total_rows must be positive")
    values = [int(count) for _, count in ordered]
    median_count = float(statistics.median(values))
    top1_key, top1_count = ordered[0]
    top10 = [
        {
            "product_id": str(key),
            "count": int(count),
            "share": round(int(count) / total_rows, 6),
        }
        for key, count in ordered[:10]
    ]
    return {
        "total_rows": total_rows,
        "distinct_products": len(ordered),
        "top1_product_id": str(top1_key),
        "top1_count": int(top1_count),
        "top1_share": round(int(top1_count) / total_rows, 6),
        "top10_share": round(sum(item["count"] for item in top10) / total_rows, 6),
        "median_count": median_count,
        "min_count": min(values),
        "max_to_median_ratio": round(int(top1_count) / median_count, 2) if median_count else None,
        "top10": top10,
    }


def measure_product_skew(order_items: DataFrame) -> dict[str, Any]:
    """Measure ``product_id`` frequency distribution across ``order_items``."""
    from pyspark.sql import functions as F

    grouped = (
        order_items.groupBy("product_id")
        .agg(F.count(F.lit(1)).cast("long").alias("row_count"))
        .collect()
    )
    pairs = [(str(row["product_id"]), int(row["row_count"])) for row in grouped]
    return summarize_key_counts(pairs)


def build_zipf_cdf(num_keys: int, *, s: float = 1.1) -> list[float]:
    """Return a normalized Zipf cumulative distribution over ``num_keys`` ranks."""
    if num_keys < 1:
        raise ValueError("num_keys must be positive")
    if s <= 0:
        raise ValueError("Zipf exponent s must be positive")
    weights = [math.pow(rank, -s) for rank in range(1, num_keys + 1)]
    total = sum(weights)
    cumulative: list[float] = []
    running = 0.0
    for weight in weights:
        running += weight / total
        cumulative.append(running)
    cumulative[-1] = 1.0
    return cumulative


def map_unit_interval_to_key(unit_value: float, sorted_keys: list[str], cdf: list[float]) -> str:
    """Deterministically map a ``[0, 1)`` value to a Zipf-ranked key."""
    if len(sorted_keys) != len(cdf) or not sorted_keys:
        raise ValueError("sorted_keys and cdf must be non-empty and equal length")
    clamped = min(max(float(unit_value), 0.0), math.nextafter(1.0, 0.0))
    index = bisect_left(cdf, clamped)
    if index >= len(sorted_keys):
        index = len(sorted_keys) - 1
    return sorted_keys[index]


def ensure_skewed_order_items(
    spark: SparkSession,
    order_items: DataFrame,
    products: DataFrame,
    *,
    min_top1_share: float = 0.05,
    zipf_s: float = 1.1,
    seed: int = 42,
) -> tuple[DataFrame, dict[str, Any]]:
    """Verify natural product skew or apply a deterministic Zipf remap if weak."""
    from pyspark.sql import functions as F
    from pyspark.sql import types as T

    natural = measure_product_skew(order_items)
    if natural["top1_share"] >= min_top1_share:
        return order_items, {
            "transform_applied": False,
            "reason": "natural_skew_meets_threshold",
            "min_top1_share": min_top1_share,
            "natural_distribution": natural,
            "effective_distribution": natural,
            "transform_sha256": None,
        }

    sorted_keys = [
        str(row["product_id"])
        for row in products.select("product_id").distinct().orderBy("product_id").collect()
    ]
    cdf = build_zipf_cdf(len(sorted_keys), s=zipf_s)
    cdf_bc = spark.sparkContext.broadcast(cdf)
    keys_bc = spark.sparkContext.broadcast(sorted_keys)

    @F.udf(T.StringType())
    def _zipf_product(item_id: str) -> str:
        digest = hashlib.sha256(f"{seed}:{item_id}".encode("utf-8")).digest()
        unit = int.from_bytes(digest[:8], "big") / float(1 << 64)
        return map_unit_interval_to_key(unit, keys_bc.value, cdf_bc.value)

    remapped = order_items.withColumn("product_id", _zipf_product(F.col("order_item_id")))
    effective = measure_product_skew(remapped)
    spec = {
        "transform": "deterministic_zipf_product_remap",
        "zipf_s": zipf_s,
        "seed": seed,
        "distinct_products": len(sorted_keys),
        "row_count": effective["total_rows"],
    }
    transform_sha = hashlib.sha256(json.dumps(spec, sort_keys=True).encode("utf-8")).hexdigest()
    return remapped, {
        "transform_applied": True,
        "reason": "natural_skew_below_threshold",
        "min_top1_share": min_top1_share,
        "zipf_s": zipf_s,
        "seed": seed,
        "natural_distribution": natural,
        "effective_distribution": effective,
        "transform_sha256": transform_sha,
    }


def configure_strategy_session(
    spark: SparkSession,
    strategy: str,
    *,
    shuffle_partitions: int = 96,
    skew_threshold: str = "16m",
    advisory_size: str = "8m",
    skew_factor: float = 2.0,
) -> None:
    """Apply runtime Spark SQL join/AQE parameters for one strategy."""
    if strategy not in SKEW_STRATEGIES:
        raise ValueError(f"unsupported skew strategy {strategy!r}")
    spark.conf.set("spark.sql.shuffle.partitions", str(shuffle_partitions))
    if strategy == "default_no_aqe":
        spark.conf.set("spark.sql.adaptive.enabled", "false")
        spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "false")
        spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
        spark.conf.set("spark.sql.adaptive.autoBroadcastJoinThreshold", "-1")
    elif strategy == "aqe_skew":
        spark.conf.set("spark.sql.adaptive.enabled", "true")
        spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
        spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
        spark.conf.set("spark.sql.adaptive.skewJoin.skewedPartitionFactor", str(skew_factor))
        spark.conf.set("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", skew_threshold)
        spark.conf.set("spark.sql.adaptive.advisoryPartitionSizeInBytes", advisory_size)
        spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
        spark.conf.set("spark.sql.adaptive.autoBroadcastJoinThreshold", "-1")
    elif strategy == "manual_salting":
        spark.conf.set("spark.sql.adaptive.enabled", "false")
        spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "false")
        spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
        spark.conf.set("spark.sql.adaptive.autoBroadcastJoinThreshold", "-1")
    elif strategy == "broadcast":
        spark.conf.set("spark.sql.adaptive.enabled", "true")
        spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
        spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
        spark.conf.set("spark.sql.autoBroadcastJoinThreshold", str(64 * 1024 * 1024))
        spark.conf.set("spark.sql.adaptive.autoBroadcastJoinThreshold", str(64 * 1024 * 1024))


def join_and_aggregate(
    order_items: DataFrame,
    products: DataFrame,
    *,
    strategy: str,
    salt_factor: int = 16,
    include_percentile_metric: bool = False,
) -> DataFrame:
    """Join ``order_items`` with ``products`` using one strategy and aggregate by category."""
    from pyspark.sql import functions as F
    from pyspark.sql import types as T

    if strategy not in SKEW_STRATEGIES:
        raise ValueError(f"unsupported skew strategy {strategy!r}")
    if salt_factor < 2:
        raise ValueError("salt_factor must be at least 2")

    items = order_items.alias("li")
    prod = products.select("product_id", "category", "subcategory", "unit_cogs")

    if strategy == "manual_salting":
        salted_items = order_items.withColumn(
            "_salt",
            F.pmod(F.xxhash64(F.col("order_item_id")), F.lit(salt_factor)).cast("int"),
        ).alias("li")
        salted_prod = (
            prod.withColumn("_salt", F.explode(F.sequence(F.lit(0), F.lit(salt_factor - 1))))
            .hint("MERGE")
            .alias("p")
        )
        joined = salted_items.join(
            salted_prod,
            (F.col("li.product_id") == F.col("p.product_id"))
            & (F.col("li._salt") == F.col("p._salt")),
            "inner",
        )
    elif strategy == "broadcast":
        joined = items.join(F.broadcast(prod.alias("p")), "product_id", "inner")
    else:
        joined = items.join(prod.hint("MERGE").alias("p"), "product_id", "inner")

    line_gross = (F.col("li.quantity") * F.col("li.unit_price")).cast(T.DecimalType(22, 2))
    line_net = (
        F.col("li.quantity")
        * F.col("li.unit_price")
        * (F.lit(1) - F.col("li.discount_pct"))
    ).cast(T.DecimalType(24, 4))
    line_margin = (
        line_net - (F.col("li.quantity") * F.col("p.unit_cogs")).cast(T.DecimalType(24, 4))
    ).cast(T.DecimalType(24, 4))

    aggs = [
        F.count(F.lit(1)).cast("long").alias("line_count"),
        F.sum(F.col("li.quantity")).cast("long").alias("total_quantity"),
        F.sum(line_gross).cast(T.DecimalType(24, 2)).alias("gross_revenue"),
        F.sum(line_net).cast(T.DecimalType(26, 4)).alias("net_revenue"),
        F.sum(line_margin).cast(T.DecimalType(26, 4)).alias("total_margin"),
    ]
    if include_percentile_metric:
        aggs.append(
            F.percentile_approx(line_gross.cast("double"), 0.95, 10_000).alias(
                "line_gross_p95"
            )
        )

    return joined.groupBy(F.col("p.category"), F.col("p.subcategory")).agg(*aggs)
