"""Distributed PySpark skew benchmark for the v1.1 GCP Dataproc burst.

This job runs on a Dataproc YARN cluster (no local-mode master URL hardcoding). It
generates a deterministic synthetic commerce dataset directly to GCS Parquet
with the M6 skew profile (5,000 products; top-1 product ~15.8334%, top-10
~42.4177% of order items), then times three join strategies with cache cleared
between runs and collects real Spark REST stage/task metrics.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import statistics
import time
import urllib.parse
from collections.abc import Mapping, Sequence
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any

try:  # pragma: no cover - package import in tests, flat import on Dataproc
    from .finops_cost import calculate_run_cost
    from .metrics_collector import MetricsCollectorError, collect_live_job_metrics
    from .report_renderer import SCHEMA_VERSION, validate_receipt
except ImportError:  # pragma: no cover - Dataproc --py-files flat modules
    from finops_cost import calculate_run_cost
    from metrics_collector import MetricsCollectorError, collect_live_job_metrics
    from report_renderer import SCHEMA_VERSION, validate_receipt

DEFAULT_ROWS = 20_000_000
MAX_ROWS = 50_000_000
PRODUCT_COUNT = 5_000
TOP1_PRODUCT_ID = "P000001"
TOP1_SHARE = 0.158334
TOP10_SHARE = 0.424177
U_SCALE = 1_000_000
TOP1_CUTOFF = 158_334
TOP10_CUTOFF = 424_177
TAIL_PRODUCT_START = 11
TAIL_PRODUCT_COUNT = 4_990
TAIL_EXPONENT = 1.8
DEFAULT_SHUFFLE_PARTITIONS = 96
DEFAULT_ITERATIONS = 3
DEFAULT_WARMUPS = 1
DEFAULT_SALT_FACTOR = 16
DEFAULT_CLUSTER_NAME = "dataforge-v11-skew-bench"
DEFAULT_REGION = "us-central1"
DEFAULT_IMAGE_VERSION = "2.2-debian12"
DEFAULT_WORKER_COUNT = 2
DEFAULT_SPOT_WORKER_COUNT = 0
DEFAULT_MACHINE_TYPE = "n2-standard-4"

DEFAULT_STRATEGIES: tuple[str, ...] = (
    "baseline_default",
    "aqe_skew_join",
    "broadcast_join",
)
ALL_STRATEGIES: tuple[str, ...] = (
    "baseline_default",
    "aqe_skew_join",
    "broadcast_join",
    "salted_join",
)

STRATEGY_DESCRIPTIONS: dict[str, dict[str, Any]] = {
    "baseline_default": {
        "description": "Sort-merge shuffle join with AQE disabled and no auto-broadcast",
        "aqe_enabled": False,
        "skew_join_enabled": False,
        "join_mode": "sort_merge",
        "explicit_broadcast": False,
    },
    "aqe_skew_join": {
        "description": "Sort-merge shuffle join with AQE and AQE skew join enabled",
        "aqe_enabled": True,
        "skew_join_enabled": True,
        "join_mode": "sort_merge",
        "explicit_broadcast": False,
    },
    "broadcast_join": {
        "description": "Explicit F.broadcast(dim_products) join",
        "aqe_enabled": False,
        "skew_join_enabled": False,
        "join_mode": "broadcast",
        "explicit_broadcast": True,
    },
    "salted_join": {
        "description": "Manual salting of the hot product key with AQE disabled",
        "aqe_enabled": False,
        "skew_join_enabled": False,
        "join_mode": "salted",
        "explicit_broadcast": False,
    },
}


def validate_dataset_rows(rows: int) -> int:
    """Validate the synthetic dataset scale (default 20M, hard cap 50M)."""
    if isinstance(rows, bool) or not isinstance(rows, int):
        raise ValueError("rows must be an integer")
    if rows <= 0:
        raise ValueError("rows must be positive")
    if rows > MAX_ROWS:
        raise ValueError(f"rows must be <= {MAX_ROWS:,} (hard FinOps dataset cap)")
    return rows


def validate_iterations(iterations: int) -> int:
    if isinstance(iterations, bool) or not isinstance(iterations, int) or iterations < 1:
        raise ValueError("iterations must be a positive integer")
    if iterations > 10:
        raise ValueError("iterations must be <= 10 to bound burst duration")
    return iterations


def resolve_strategies(raw: str | None) -> tuple[str, ...]:
    if raw is None or not raw.strip():
        return DEFAULT_STRATEGIES
    names = tuple(part.strip() for part in raw.split(",") if part.strip())
    if not names:
        raise ValueError("strategies must contain at least one strategy")
    for name in names:
        if name not in ALL_STRATEGIES:
            raise ValueError(f"unsupported strategy {name!r}; allowed: {ALL_STRATEGIES}")
    if len(set(names)) != len(names):
        raise ValueError("strategies must be unique")
    return names


def derive_project_id(staging_root: str) -> str:
    parsed = urllib.parse.urlparse(staging_root)
    if parsed.scheme != "gs" or not parsed.netloc:
        raise ValueError("staging_root must be a gs://bucket/prefix URI")
    bucket = parsed.netloc
    suffix = "-df-v11-dataproc-bench"
    if not bucket.endswith(suffix) or len(bucket) <= len(suffix):
        raise ValueError(
            f"staging bucket {bucket!r} must end with {suffix!r} to derive project_id"
        )
    return bucket[: -len(suffix)]


def strategy_spark_config(strategy: str, shuffle_partitions: int) -> dict[str, str]:
    """Return explicit Spark SQL configuration for one benchmark strategy."""
    if strategy not in STRATEGY_DESCRIPTIONS:
        raise ValueError(f"unsupported strategy {strategy!r}")
    spec = STRATEGY_DESCRIPTIONS[strategy]
    aqe_enabled = bool(spec["aqe_enabled"])
    skew_join_enabled = bool(spec["skew_join_enabled"])
    return {
        "spark.sql.shuffle.partitions": str(int(shuffle_partitions)),
        "spark.sql.adaptive.enabled": str(aqe_enabled).lower(),
        "spark.sql.adaptive.coalescePartitions.enabled": str(aqe_enabled).lower(),
        "spark.sql.adaptive.skewJoin.enabled": str(skew_join_enabled).lower(),
        "spark.sql.adaptive.skewJoin.skewedPartitionFactor": "2.0",
        "spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes": "16m",
        "spark.sql.adaptive.advisoryPartitionSizeInBytes": "8m",
        "spark.sql.adaptive.localShuffleReader.enabled": "true",
        "spark.sql.autoBroadcastJoinThreshold": "-1",
        "spark.sql.adaptive.autoBroadcastJoinThreshold": "-1",
    }


def apply_strategy_spark_config(spark: Any, strategy: str, shuffle_partitions: int) -> None:
    for key, value in strategy_spark_config(strategy, shuffle_partitions).items():
        spark.conf.set(key, value)


def generate_synthetic_dataset(
    spark: Any,
    staging_root: str,
    rows: int,
    *,
    seed: int = 42,
    partitions: int = 64,
) -> dict[str, Any]:
    """Generate deterministic skewed order_items + dim_products Parquet to GCS."""
    from pyspark.sql import functions as F
    from pyspark.sql import types as T

    rows = validate_dataset_rows(rows)
    if isinstance(partitions, bool) or not isinstance(partitions, int) or partitions < 1:
        raise ValueError("partitions must be a positive integer")
    root = staging_root.rstrip("/")
    dim_uri = f"{root}/input/dim_products"
    items_uri = f"{root}/input/order_items"

    categories = ["Fashion", "Footwear", "Beauty", "Accessories", "Electronics"]
    dim_base = spark.range(0, PRODUCT_COUNT, numPartitions=1).select(
        F.col("id").cast("long").alias("_pidx")
    )
    dim_base = dim_base.withColumn(
        "product_id", F.concat(F.lit("P"), F.lpad((F.col("_pidx") + 1).cast("string"), 6, "0"))
    ).withColumn(
        "category",
        F.element_at(
            F.array(*[F.lit(name) for name in categories]),
            (F.pmod(F.col("_pidx"), F.lit(len(categories))) + 1).cast("int"),
        ),
    )
    dim_base = dim_base.withColumn(
        "subcategory",
        F.concat(
            F.col("category"),
            F.lit(" / Line "),
            (F.pmod(F.col("_pidx"), F.lit(10)) + 1).cast("string"),
        ),
    ).withColumn(
        "base_price",
        F.round(
            F.lit(50.0)
            + F.pmod(F.col("_pidx") * 137 + 5000, F.lit(45000)) / F.lit(100.0),
            2,
        ).cast(T.DecimalType(18, 2)),
    )
    dim_products = dim_base.withColumn(
        "unit_cogs",
        F.round(F.col("base_price") * F.lit(0.55), 2).cast(T.DecimalType(18, 2)),
    ).select("product_id", "category", "subcategory", "base_price", "unit_cogs")

    rid = spark.range(0, rows, numPartitions=partitions).select(
        F.col("id").cast("long").alias("_rid")
    )
    u = F.pmod(F.col("_rid"), F.lit(U_SCALE))
    tail_den = float(U_SCALE - TOP10_CUTOFF)
    tail_v = F.when(
        u >= F.lit(TOP10_CUTOFF),
        F.greatest(
            F.lit(0.0),
            F.least(
                F.lit(0.999_999_999),
                (u - F.lit(TOP10_CUTOFF)).cast("double") / F.lit(tail_den),
            ),
        ),
    ).otherwise(F.lit(0.0))
    tail_rank_long = (
        F.floor(F.lit(float(TAIL_PRODUCT_COUNT)) * F.pow(tail_v, F.lit(TAIL_EXPONENT)))
        + F.lit(TAIL_PRODUCT_START)
    ).cast("long")
    top2to10_id = F.pmod(u - F.lit(TOP1_CUTOFF), F.lit(9)) + F.lit(2)
    product_id_expr = (
        F.when(u < F.lit(TOP1_CUTOFF), F.lit(TOP1_PRODUCT_ID))
        .when(
            u < F.lit(TOP10_CUTOFF),
            F.concat(F.lit("P"), F.lpad(top2to10_id.cast("string"), 6, "0")),
        )
        .otherwise(
            F.concat(
                F.lit("P"),
                F.lpad(
                    F.least(tail_rank_long, F.lit(11 + TAIL_PRODUCT_COUNT - 1)).cast("string"),
                    6,
                    "0",
                ),
            )
        )
    )
    order_items = rid.select(
        F.concat(F.lit("I"), F.lpad((F.col("_rid") + 1).cast("string"), 10, "0")).alias(
            "order_item_id"
        ),
        F.concat(
            F.lit("O"),
            F.lpad((F.floor(F.col("_rid") / F.lit(3)) + 1).cast("long").cast("string"), 10, "0"),
        ).alias("order_id"),
        product_id_expr.alias("product_id"),
        (F.pmod(F.col("_rid") * F.lit(7) + F.lit(3), F.lit(5)) + F.lit(1))
        .cast("long")
        .alias("quantity"),
        F.round(
            F.lit(50.0) + F.pmod(F.col("_rid") * F.lit(13) + F.lit(7), F.lit(45000)) / F.lit(100.0),
            2,
        )
        .cast(T.DecimalType(18, 2))
        .alias("unit_price"),
        (F.pmod(F.col("_rid") * F.lit(17) + F.lit(11), F.lit(2500)) / F.lit(10000.0))
        .cast(T.DecimalType(8, 4))
        .alias("discount_pct"),
    )

    dim_products.coalesce(1).write.mode("overwrite").parquet(dim_uri)
    order_items.write.mode("overwrite").option("compression", "snappy").parquet(items_uri)

    return {
        "staging_uri": root,
        "order_items_uri": items_uri,
        "dim_products_uri": dim_uri,
        "rows": rows,
        "products": PRODUCT_COUNT,
        "seed": int(seed),
        "partitions": partitions,
        "top1_product_id": TOP1_PRODUCT_ID,
        "expected_top1_share": TOP1_SHARE,
        "expected_top10_share": TOP10_SHARE,
        "distribution": "deterministic_m6_skew_profile_5k_products",
    }


def build_join_aggregate(
    order_items: Any,
    dim_products: Any,
    strategy: str,
    *,
    salt_factor: int = DEFAULT_SALT_FACTOR,
) -> Any:
    """Build the semantic-equivalent skewed join + category aggregation query."""
    from pyspark.sql import functions as F
    from pyspark.sql import types as T

    if strategy not in STRATEGY_DESCRIPTIONS:
        raise ValueError(f"unsupported strategy {strategy!r}")
    if salt_factor < 2:
        raise ValueError("salt_factor must be at least 2")

    items = order_items.alias("li")
    prod = dim_products.select("product_id", "category", "subcategory", "unit_cogs")

    if strategy == "broadcast_join":
        joined = items.join(
            F.broadcast(prod.alias("p")),
            F.col("li.product_id") == F.col("p.product_id"),
            "inner",
        )
    elif strategy == "salted_join":
        salted_items = order_items.withColumn(
            "_salt",
            F.pmod(F.xxhash64(F.col("order_item_id")), F.lit(salt_factor)).cast("int"),
        ).alias("li")
        salted_prod = (
            prod.withColumn(
                "_salt",
                F.explode(F.sequence(F.lit(0), F.lit(salt_factor - 1))),
            )
            .alias("p")
        )
        joined = salted_items.join(
            salted_prod,
            (F.col("li.product_id") == F.col("p.product_id"))
            & (F.col("li._salt") == F.col("p._salt")),
            "inner",
        )
    else:
        joined = items.join(
            prod.alias("p").hint("MERGE"),
            F.col("li.product_id") == F.col("p.product_id"),
            "inner",
        )

    line_gross = (F.col("li.quantity") * F.col("li.unit_price")).cast(T.DecimalType(22, 2))
    line_net = (
        F.col("li.quantity")
        * F.col("li.unit_price")
        * (F.lit(1) - F.col("li.discount_pct"))
    ).cast(T.DecimalType(24, 4))
    line_margin = (
        line_net - (F.col("li.quantity") * F.col("p.unit_cogs")).cast(T.DecimalType(24, 4))
    ).cast(T.DecimalType(24, 4))

    return joined.groupBy(F.col("p.category"), F.col("p.subcategory")).agg(
        F.count(F.lit(1)).cast("long").alias("line_count"),
        F.sum(F.col("li.quantity")).cast("long").alias("total_quantity"),
        F.sum(line_gross).cast(T.DecimalType(24, 2)).alias("gross_revenue"),
        F.sum(line_net).cast(T.DecimalType(26, 4)).alias("net_revenue"),
        F.sum(line_margin).cast(T.DecimalType(26, 4)).alias("total_margin"),
    )


def compute_result_signature(rows: Sequence[Any]) -> dict[str, Any]:
    """Compute deterministic row-count and revenue checksums from collected rows."""
    normalized: list[dict[str, Any]] = []
    for row in rows:
        record = row.asDict(recursive=True) if hasattr(row, "asDict") else dict(row)
        gross = Decimal(str(record["gross_revenue"])).quantize(Decimal("0.01"))
        net = Decimal(str(record["net_revenue"])).quantize(Decimal("0.0001"))
        margin = Decimal(str(record["total_margin"])).quantize(Decimal("0.0001"))
        normalized.append(
            {
                "category": str(record["category"]),
                "subcategory": str(record["subcategory"]),
                "line_count": int(record["line_count"]),
                "total_quantity": int(record.get("total_quantity") or 0),
                "gross_revenue": format(gross, "f"),
                "net_revenue": format(net, "f"),
                "total_margin": format(margin, "f"),
            }
        )
    normalized.sort(key=lambda item: (item["category"], item["subcategory"]))
    canonical_rows = json.dumps(normalized, sort_keys=True, separators=(",", ":"))
    row_hash = hashlib.sha256(canonical_rows.encode("utf-8")).hexdigest()

    total_gross = sum((Decimal(item["gross_revenue"]) for item in normalized), Decimal("0.00"))
    total_net = sum((Decimal(item["net_revenue"]) for item in normalized), Decimal("0.0000"))
    total_margin = sum((Decimal(item["total_margin"]) for item in normalized), Decimal("0.0000"))
    revenue_payload = json.dumps(
        {
            "total_gross_revenue": format(total_gross.quantize(Decimal("0.01")), "f"),
            "total_net_revenue": format(total_net.quantize(Decimal("0.0001")), "f"),
            "total_margin": format(total_margin.quantize(Decimal("0.0001")), "f"),
        },
        sort_keys=True,
        separators=(",", ":"),
    )
    revenue_hash = hashlib.sha256(revenue_payload.encode("utf-8")).hexdigest()
    return {
        "result_row_count": int(sum(item["line_count"] for item in normalized)),
        "group_row_count": len(normalized),
        "total_gross_revenue": format(total_gross.quantize(Decimal("0.01")), "f"),
        "total_net_revenue": format(total_net.quantize(Decimal("0.0001")), "f"),
        "total_margin": format(total_margin.quantize(Decimal("0.0001")), "f"),
        "total_revenue_checksum_sha256": revenue_hash,
        "row_checksum_sha256": row_hash,
    }


def _collect_stage_ids(
    spark: Any,
    job_group: str,
    *,
    attempts: int = 5,
    delay_seconds: float = 0.5,
) -> list[int]:
    tracker = spark.sparkContext.statusTracker()
    stage_ids: set[int] = set()
    for attempt in range(1, attempts + 1):
        stage_ids = set()
        job_ids = tracker.getJobIdsForGroup(job_group)
        for job_id in job_ids:
            info = tracker.getJobInfo(job_id)
            if info is None:
                continue
            for stage_id in getattr(info, "stageIds", []) or []:
                stage_ids.add(int(stage_id))
        if stage_ids or attempt >= attempts:
            break
        # SparkStatusTracker is weakly consistent right after collect();
        # briefly retry so stage IDs are visible before giving up.
        time.sleep(delay_seconds)
    return sorted(stage_ids)


def _collect_metrics_with_retry(
    base_url: str,
    application_id: str,
    stage_ids: Sequence[int],
    *,
    attempts: int = 4,
    timeout: float = 30.0,
) -> dict[str, Any]:
    last_error: Exception | None = None
    for attempt in range(1, attempts + 1):
        try:
            return collect_live_job_metrics(
                base_url,
                application_id,
                stage_ids=stage_ids,
                timeout=timeout,
            )
        except MetricsCollectorError as exc:
            last_error = exc
            if attempt < attempts:
                time.sleep(float(attempt))
    raise MetricsCollectorError(
        f"failed to collect Spark REST metrics after {attempts} attempts: {last_error}"
    )


def _rest_base_url_candidates(base_url: str) -> list[str]:
    """Primary Spark UI URL plus a driver-localhost fallback on the same port.

    On Dataproc the driver runs on the master node, so the Spark UI is also
    reachable via localhost even when the proxy/hostname UI URL is not
    reachable from the driver process itself.
    """
    candidates = [base_url.rstrip("/")]
    parsed = urllib.parse.urlparse(base_url)
    host = (parsed.hostname or "").lower()
    if host not in ("localhost", "::1"):
        candidates.append(f"http://localhost:{parsed.port or 4040}")
    return candidates


def run_timed_iteration(
    spark: Any,
    dataset: Mapping[str, Any],
    strategy: str,
    iteration: int,
    *,
    shuffle_partitions: int,
    salt_factor: int,
    rest_base_url: str | None,
    rest_timeout: float = 30.0,
) -> dict[str, Any]:
    """Execute one timed strategy iteration and collect real Spark metrics."""
    apply_strategy_spark_config(spark, strategy, shuffle_partitions)
    spark.catalog.clearCache()
    order_items = spark.read.parquet(str(dataset["order_items_uri"]))
    dim_products = spark.read.parquet(str(dataset["dim_products_uri"]))
    query = build_join_aggregate(order_items, dim_products, strategy, salt_factor=salt_factor)
    job_group = f"dataforge-v11-{strategy}-iter-{iteration}"
    started = time.perf_counter()
    # PySpark SparkContext.setJobGroup returns None (it is not a context
    # manager): set the job group, collect, then always clear it.
    spark.sparkContext.setJobGroup(
        job_group,
        f"DataForge v1.1 {strategy} iteration {iteration}",
        interruptOnCancel=False,
    )
    try:
        result_rows = query.collect()
    finally:
        # PySpark 3.5 SparkContext has no clearJobGroup() and no
        # removeLocalProperty(); setLocalProperty(key, None) is the official
        # way to clear the job-group local properties.
        for _property in (
            "spark.jobGroup.id",
            "spark.jobGroup.description",
            "spark.jobGroup.interruptOnCancel",
        ):
            spark.sparkContext.setLocalProperty(_property, None)
    elapsed_seconds = time.perf_counter() - started
    result = compute_result_signature(result_rows)
    stage_ids = _collect_stage_ids(spark, job_group)
    if not stage_ids:
        raise MetricsCollectorError(
            f"SparkStatusTracker returned no stage IDs for job group {job_group!r}"
        )
    base_url = rest_base_url or spark.sparkContext.uiWebUrl
    if not base_url:
        raise MetricsCollectorError(
            "Spark UI REST base URL unavailable; pass --rest-base-url for stage metrics"
        )
    candidates = _rest_base_url_candidates(str(base_url))
    metrics: dict[str, Any] | None = None
    last_error: Exception | None = None
    for candidate in candidates:
        try:
            metrics = _collect_metrics_with_retry(
                candidate,
                str(spark.sparkContext.applicationId),
                stage_ids,
                timeout=rest_timeout,
            )
            break
        except MetricsCollectorError as exc:
            last_error = exc
    if metrics is None:
        raise MetricsCollectorError(
            f"failed to collect Spark REST metrics from {candidates}: {last_error}"
        ) from last_error
    spark.catalog.clearCache()
    return {
        "iteration": int(iteration),
        "wall_clock_seconds": round(float(elapsed_seconds), 6),
        "metrics": metrics,
        "result": result,
    }


def _median(values: Sequence[float]) -> float:
    return float(statistics.median(float(value) for value in values))


def _nearest_rank_p95(values: Sequence[float]) -> float:
    ordered = sorted(float(value) for value in values)
    if not ordered:
        raise ValueError("cannot compute p95 of empty values")
    rank = max(1, int(-(-0.95 * len(ordered) // 1)))
    return ordered[min(rank - 1, len(ordered) - 1)]


def summarize_strategy_runs(runs: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    """Compute median/p95 summary fields from timed strategy iterations."""
    if not runs:
        raise ValueError("cannot summarize zero iterations")
    elapsed = [float(run["wall_clock_seconds"]) for run in runs]
    metrics_list = [run["metrics"] for run in runs]
    result_list = [run["result"] for run in runs]

    def metric_median(key: str) -> float:
        return round(_median([float(item[key]) for item in metrics_list]), 6)

    return {
        "iterations": len(runs),
        "elapsed_seconds_median": round(_median(elapsed), 6),
        "elapsed_seconds_p95": round(_nearest_rank_p95(elapsed), 6),
        "shuffle_read_bytes_median": metric_median("shuffle_read_bytes"),
        "shuffle_remote_bytes_read_median": metric_median("shuffle_remote_bytes_read"),
        "shuffle_local_bytes_read_median": metric_median("shuffle_local_bytes_read"),
        "shuffle_write_bytes_median": metric_median("shuffle_write_bytes"),
        "memory_bytes_spilled_median": metric_median("memory_bytes_spilled"),
        "disk_bytes_spilled_median": metric_median("disk_bytes_spilled"),
        "jvm_gc_time_ms_median": metric_median("jvm_gc_time_ms"),
        "gc_time_ratio_pct_median": metric_median("gc_time_ratio_pct"),
        "task_duration_p50_ms_median": metric_median("task_duration_p50_ms"),
        "task_duration_p95_ms_median": metric_median("task_duration_p95_ms"),
        "task_duration_max_ms_median": metric_median("task_duration_max_ms"),
        "task_max_to_median_ratio_median": metric_median("task_max_to_median_ratio"),
        "result_row_count": int(result_list[0]["result_row_count"]),
        "total_revenue_checksum_sha256": str(result_list[0]["total_revenue_checksum_sha256"]),
        "row_checksum_sha256": str(result_list[0]["row_checksum_sha256"]),
    }


def build_parity_protocol(
    *,
    strategies: Sequence[str],
    iterations: int,
    warmups: int,
    shuffle_partitions: int,
    strategy_receipts: Mapping[str, Mapping[str, Any]],
) -> dict[str, Any]:
    observed: list[Mapping[str, Any]] = []
    for strategy in strategies:
        for run in strategy_receipts[strategy]["iterations"]:
            observed.append(run["result"])
    row_counts = sorted({int(item["result_row_count"]) for item in observed})
    revenue_checksums = sorted(
        {str(item["total_revenue_checksum_sha256"]) for item in observed}
    )
    row_checksums = sorted({str(item["row_checksum_sha256"]) for item in observed})
    parity_pass = (
        bool(observed)
        and len(row_counts) == 1
        and len(revenue_checksums) == 1
        and len(row_checksums) == 1
    )
    return {
        "iterations": iterations,
        "warmups": warmups,
        "strategies": list(strategies),
        "shuffle_partitions": shuffle_partitions,
        "cache_cleared_between_runs": True,
        "parity": "PASS" if parity_pass else "FAIL",
        "parity_checks": {
            "result_row_count": row_counts[0] if row_counts else None,
            "total_revenue_checksum_sha256": revenue_checksums[0] if revenue_checksums else None,
            "row_checksum_sha256": row_checksums[0] if row_checksums else None,
            "observed_row_count_values": row_counts,
            "observed_revenue_checksum_count": len(revenue_checksums),
        },
    }


def write_text_uri(spark: Any, uri: str, content: str) -> None:
    """Write UTF-8 text to a GCS/HDFS URI via Hadoop FS or local filesystem."""
    if "://" in uri and not uri.startswith("file://"):
        jvm = spark.sparkContext._jvm
        hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()
        path = jvm.org.apache.hadoop.fs.Path(uri)
        fs = path.getFileSystem(hadoop_conf)
        output_stream = fs.create(path, True)
        try:
            # py4j maps Python bytes to a Java byte[] overload of write().
            output_stream.write(content.encode("utf-8"))
            output_stream.flush()
        finally:
            output_stream.close()
        return
    local_path = uri.removeprefix("file://") if uri.startswith("file:///") else uri
    target = Path(local_path)
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(content, encoding="utf-8")


def build_receipt(
    *,
    dataset: Mapping[str, Any],
    protocol: Mapping[str, Any],
    strategy_receipts: Mapping[str, Mapping[str, Any]],
    finops: Mapping[str, Any],
    environment: Mapping[str, Any],
    generated_at_utc: str,
    status: str = "COMPLETE",
) -> dict[str, Any]:
    return {
        "schema_version": SCHEMA_VERSION,
        "status": status,
        "generated_at_utc": generated_at_utc,
        "environment": dict(environment),
        "dataset": {
            key: dataset.get(key)
            for key in (
                "staging_uri",
                "order_items_uri",
                "dim_products_uri",
                "rows",
                "products",
                "seed",
                "partitions",
                "top1_product_id",
                "expected_top1_share",
                "expected_top10_share",
                "distribution",
            )
        },
        "protocol": dict(protocol),
        "strategies": {name: dict(value) for name, value in strategy_receipts.items()},
        "finops": dict(finops),
    }


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="DataForge v1.1 distributed Dataproc PySpark skew benchmark"
    )
    parser.add_argument("--staging-root", required=True, help="gs://bucket isolated root")
    parser.add_argument("--receipts-uri", default=None, help="Output JSON receipt URI/path")
    parser.add_argument("--rows", type=int, default=DEFAULT_ROWS)
    parser.add_argument("--iterations", type=int, default=DEFAULT_ITERATIONS)
    parser.add_argument("--warmups", type=int, default=DEFAULT_WARMUPS)
    parser.add_argument("--shuffle-partitions", type=int, default=DEFAULT_SHUFFLE_PARTITIONS)
    parser.add_argument("--strategies", default=None)
    parser.add_argument("--salt-factor", type=int, default=DEFAULT_SALT_FACTOR)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--partitions", type=int, default=64)
    parser.add_argument("--skip-generate", action="store_true")
    parser.add_argument("--project-id", default=os.environ.get("GOOGLE_CLOUD_PROJECT", ""))
    parser.add_argument("--cluster-name", default=DEFAULT_CLUSTER_NAME)
    parser.add_argument("--region", default=DEFAULT_REGION)
    parser.add_argument("--image-version", default=DEFAULT_IMAGE_VERSION)
    parser.add_argument("--rest-base-url", default=None)
    parser.add_argument("--rest-timeout", type=float, default=30.0)
    parser.add_argument("--worker-count", type=int, default=DEFAULT_WORKER_COUNT)
    parser.add_argument("--spot-worker-count", type=int, default=DEFAULT_SPOT_WORKER_COUNT)
    parser.add_argument("--worker-machine-type", default=DEFAULT_MACHINE_TYPE)
    parser.add_argument("--staging-gb", type=float, default=0.0)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    rows = validate_dataset_rows(args.rows)
    iterations = validate_iterations(args.iterations)
    strategies = resolve_strategies(args.strategies)
    if args.warmups < 0 or args.warmups > 3:
        raise ValueError("warmups must be between 0 and 3")
    if args.shuffle_partitions < 1 or args.shuffle_partitions > 400:
        raise ValueError("shuffle_partitions must be between 1 and 400")
    project_id = args.project_id.strip() or derive_project_id(args.staging_root)
    receipts_uri = args.receipts_uri or (
        args.staging_root.rstrip("/") + "/receipts/v11_dataproc_skew_receipt.json"
    )

    from pyspark.sql import SparkSession

    spark = (
        SparkSession.builder.appName("dataforge-v11-dataproc-skew-bench")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    started_monotonic = time.monotonic()
    try:
        if args.skip_generate:
            root = args.staging_root.rstrip("/")
            dataset = {
                "staging_uri": root,
                "order_items_uri": f"{root}/input/order_items",
                "dim_products_uri": f"{root}/input/dim_products",
                "rows": rows,
                "products": PRODUCT_COUNT,
                "seed": int(args.seed),
                "partitions": int(args.partitions),
                "top1_product_id": TOP1_PRODUCT_ID,
                "expected_top1_share": TOP1_SHARE,
                "expected_top10_share": TOP10_SHARE,
                "distribution": "deterministic_m6_skew_profile_5k_products",
            }
        else:
            dataset = generate_synthetic_dataset(
                spark,
                args.staging_root,
                rows,
                seed=args.seed,
                partitions=args.partitions,
            )
        strategy_receipts: dict[str, dict[str, Any]] = {}
        for strategy in strategies:
            for warmup_index in range(args.warmups):
                apply_strategy_spark_config(spark, strategy, args.shuffle_partitions)
                spark.catalog.clearCache()
                warm_items = spark.read.parquet(str(dataset["order_items_uri"]))
                warm_products = spark.read.parquet(str(dataset["dim_products_uri"]))
                build_join_aggregate(
                    warm_items, warm_products, strategy, salt_factor=args.salt_factor
                ).collect()
                spark.catalog.clearCache()
                print(
                    f"warmup complete strategy={strategy} warmup={warmup_index + 1}/{args.warmups}",
                    flush=True,
                )
            runs: list[dict[str, Any]] = []
            for iteration in range(iterations):
                run = run_timed_iteration(
                    spark,
                    dataset,
                    strategy,
                    iteration,
                    shuffle_partitions=args.shuffle_partitions,
                    salt_factor=args.salt_factor,
                    rest_base_url=args.rest_base_url,
                    rest_timeout=args.rest_timeout,
                )
                runs.append(run)
                print(
                    f"timed iteration complete strategy={strategy} "
                    f"iteration={iteration + 1}/{iterations} "
                    f"wall_seconds={run['wall_clock_seconds']:.3f}",
                    flush=True,
                )
            strategy_receipts[strategy] = {
                "config": {
                    **STRATEGY_DESCRIPTIONS[strategy],
                    "spark_conf": strategy_spark_config(strategy, args.shuffle_partitions),
                    "salt_factor": args.salt_factor if strategy == "salted_join" else None,
                },
                "iterations": runs,
                "summary": summarize_strategy_runs(runs),
            }
        protocol = build_parity_protocol(
            strategies=strategies,
            iterations=iterations,
            warmups=args.warmups,
            shuffle_partitions=args.shuffle_partitions,
            strategy_receipts=strategy_receipts,
        )
        runtime_minutes = max((time.monotonic() - started_monotonic) / 60.0, 0.01)
        finops = calculate_run_cost(
            runtime_minutes=runtime_minutes,
            rows=rows,
            worker_machine_type=args.worker_machine_type,
            worker_count=args.worker_count,
            spot_worker_count=args.spot_worker_count,
            staging_gb=args.staging_gb,
        )
        environment = {
            "cluster_name": args.cluster_name,
            "project_id": project_id,
            "region": args.region,
            "image_version": args.image_version,
            "spark_version": str(spark.version),
            "application_id": str(spark.sparkContext.applicationId),
            "master": str(spark.sparkContext.master),
            "driver_ui_url": str(spark.sparkContext.uiWebUrl or ""),
        }
        status = "COMPLETE" if protocol["parity"] == "PASS" else "PARITY_FAIL"
        receipt = build_receipt(
            dataset=dataset,
            protocol=protocol,
            strategy_receipts=strategy_receipts,
            finops=finops,
            environment=environment,
            generated_at_utc=datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            status=status,
        )
        validation_errors = validate_receipt(receipt)
        if validation_errors:
            receipt["status"] = "INCOMPLETE"
            receipt["validation_errors"] = validation_errors
        receipt_json = json.dumps(receipt, indent=2, sort_keys=True)
        write_text_uri(spark, receipts_uri, receipt_json + "\n")
        print("V11_RECEIPT_JSON=" + json.dumps(receipt, sort_keys=True), flush=True)
        if validation_errors:
            raise RuntimeError(
                "generated receipt is incomplete and was not finalized: "
                + "; ".join(validation_errors)
            )
        if protocol["parity"] != "PASS":
            raise RuntimeError("semantic parity FAILED across strategies; refusing success")
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
