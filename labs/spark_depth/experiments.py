"""M6.1 Spark depth benchmark experiments (skew, broadcast puzzle, and tuning)."""

from __future__ import annotations

import hashlib
import json
import os
import statistics
import subprocess
import sys
import time
import uuid
from contextlib import contextmanager
from pathlib import Path
from typing import TYPE_CHECKING, Any, Iterator

try:
    from py4j.protocol import Py4JJavaError
except ModuleNotFoundError as exc:  # Spark is optional for offline fixture tests.
    if exc.name != "py4j":
        raise

    class Py4JJavaError(Exception):  # type: ignore[no-redef]
        """Offline stand-in with the Java-exception attribute used by the drain guard."""

        def __init__(self, message: str, java_exception: Any) -> None:
            super().__init__(message)
            self.java_exception = java_exception

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

from .eventlog_metrics import (
    capture_formatted_plan,
    event_log_dir_from_spark,
    executed_plan_text,
    extract_group_metrics,
    read_event_log_files,
    summarize_timings,
)
from .receipt import canonical_manifest_sha256
from .skew import (
    SKEW_STRATEGIES,
    configure_strategy_session,
    ensure_skewed_order_items,
    join_and_aggregate,
    order_items_schema,
    products_schema,
)

SPARK_LISTENER_DRAIN_TIMEOUT_MS = 180_000


def create_depth_spark(
    *,
    app_name: str = "dataforge-m6-spark-depth",
    master: str = "local[4]",
    driver_memory: str = "4g",
    shuffle_partitions: int = 96,
    event_log_dir: str | Path | None = None,
    ui_port: int = 4040,
    enable_delta: bool = False,
) -> SparkSession:
    """Build a SparkSession with durable uncompressed event logging and optional Delta."""
    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder.appName(app_name)
        .master(master)
        .config("spark.driver.memory", driver_memory)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.sql.execution.arrow.pyspark.enabled", "false")
        .config("spark.ui.enabled", "true")
        .config("spark.ui.port", str(ui_port))
        .config("spark.ui.bindAddress", "0.0.0.0")
        .config("spark.driver.bindAddress", "0.0.0.0")
        .config("spark.driver.host", "127.0.0.1")
    )
    if event_log_dir is not None:
        log_path = Path(event_log_dir).resolve()
        log_path.mkdir(parents=True, exist_ok=True)
        builder = (
            builder.config("spark.eventLog.enabled", "true")
            .config("spark.eventLog.dir", log_path.as_uri())
            .config("spark.eventLog.compress", "false")
        )
    if enable_delta:
        from delta import configure_spark_with_delta_pip

        builder = builder.config(
            "spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension"
        ).config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        builder = configure_spark_with_delta_pip(builder, extra_packages=[])

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel(os.environ.get("DATAFORGE_SPARK_LOG_LEVEL", "WARN"))
    return spark


@contextmanager
def _job_group(spark: SparkSession, group_id: str, description: str) -> Iterator[None]:
    sc = spark.sparkContext
    sc.setJobGroup(group_id, description, interruptOnCancel=True)
    try:
        yield
    finally:
        sc.setLocalProperty("spark.jobGroup.id", None)
        sc.setLocalProperty("spark.job.description", None)
        sc.setLocalProperty("spark.job.interruptOnCancel", None)


def _flush_listener_bus(spark: SparkSession) -> None:
    try:
        spark.sparkContext._jsc.sc().listenerBus().waitUntilEmpty(
            SPARK_LISTENER_DRAIN_TIMEOUT_MS
        )
    except Py4JJavaError as exc:
        try:
            java_exception_name = exc.java_exception.getClass().getName()
        except Exception:
            java_exception_name = None
        if java_exception_name == "java.util.concurrent.TimeoutException":
            raise TimeoutError("Spark listener bus did not drain within 180 seconds") from exc
        raise


def _collect_agg_parity_key(frame: DataFrame) -> list[dict[str, Any]]:
    rows = frame.orderBy("category", "subcategory").collect()
    return [
        {
            "category": str(r["category"]),
            "subcategory": str(r["subcategory"]),
            "line_count": int(r["line_count"]),
            "total_quantity": int(r["total_quantity"]),
            "gross_revenue": str(r["gross_revenue"]),
            "net_revenue": str(r["net_revenue"]),
            "total_margin": str(r["total_margin"]),
        }
        for r in rows
    ]


def _aggregate_event_metrics(
    run_records: list[dict[str, Any]],
    group_metrics: dict[str, dict[str, Any]],
) -> dict[str, Any]:
    timed = [r for r in run_records if r["kind"] == "timed"]
    durations = [r["elapsed_seconds"] for r in timed]
    timing = summarize_timings(durations)

    incomplete = [
        r["group_id"]
        for r in timed
        if group_metrics.get(r["group_id"], {}).get("status") != "CAPTURED"
    ]
    if incomplete:
        details = {gid: group_metrics.get(gid, {}).get("validation_errors", []) for gid in incomplete}
        raise RuntimeError(f"event-log metrics incomplete for timed runs: {details}")
    contaminated = {
        r["group_id"]: group_metrics[r["group_id"]].get("task_attempts", {
            "non_exempt_failed_count": group_metrics[r["group_id"]].get("failed_tasks", 0)
        })
        for r in timed
        if group_metrics[r["group_id"]].get("task_attempts", {}).get(
            "non_exempt_failed_count", group_metrics[r["group_id"]].get("failed_tasks", 0)
        ) > 0
    }
    if contaminated:
        raise RuntimeError(f"failed task attempts contaminate timed runs: {contaminated}")
    captured = [
        group_metrics.get(r["group_id"], {})
        for r in timed
        if group_metrics.get(r["group_id"], {}).get("status") == "CAPTURED"
    ]
    if not captured:
        return {**timing, "event_metrics_status": "NOT_AVAILABLE", "runs": run_records}

    def med_metric(key: str) -> float:
        return float(statistics.median(m["sum_task_metrics"][key] for m in captured))

    task_counts = [int(m["successful_tasks"]) for m in captured]
    task_meds = [
        float(m["task_duration_ms"]["median"])
        for m in captured
        if m["task_duration_ms"]["median"] is not None
    ]
    task_maxs = [
        float(m["task_duration_ms"]["max"])
        for m in captured
        if m["task_duration_ms"]["max"] is not None
    ]
    task_ratios = [
        float(m["task_duration_ms"]["max_to_median_ratio"])
        for m in captured
        if m["task_duration_ms"]["max_to_median_ratio"] is not None
    ]
    for r in run_records:
        r["event_metrics"] = group_metrics.get(r["group_id"], {"status": "NOT_AVAILABLE"})

    return {
        **timing,
        "event_metrics_status": "CAPTURED",
        "task_attempt_policy": "reject timed non-exempt failures; only proven cancelled-stage/speculative TaskKilled ends are exempt",
        "failed_task_attempts": sum(int(m.get("failed_tasks", 0)) for m in captured),
        "exempt_task_kills": sum(int(m.get("task_attempts", {}).get("exempt_killed_count", 0)) for m in captured),
        "retried_task_attempts": sum(int(m.get("task_attempts", {}).get("retried_task_attempt_count", 0)) for m in captured),
        "retried_stage_attempts": sum(int(m.get("task_attempts", {}).get("retried_stage_attempt_count", 0)) for m in captured),
        "speculative_task_attempts": sum(int(m.get("task_attempts", {}).get("speculative_task_attempt_count", 0)) for m in captured),
        "median_successful_tasks": int(statistics.median(task_counts)),
        "median_shuffle_read_bytes": int(med_metric("shuffle_read_bytes")),
        "median_shuffle_write_bytes": int(med_metric("shuffle_write_bytes")),
        "median_memory_bytes_spilled": int(med_metric("memory_bytes_spilled")),
        "median_disk_bytes_spilled": int(med_metric("disk_bytes_spilled")),
        "median_executor_run_time_ms": int(med_metric("executor_run_time_ms")),
        "median_jvm_gc_time_ms": int(med_metric("jvm_gc_time_ms")),
        "median_input_bytes": int(med_metric("input_bytes")),
        "median_input_records": int(med_metric("input_records")),
        "median_task_duration_ms": round(statistics.median(task_meds), 2) if task_meds else None,
        "median_task_max_ms": round(statistics.median(task_maxs), 2) if task_maxs else None,
        "median_whole_job_max_to_median_task_ratio": (
            round(statistics.median(task_ratios), 2) if task_ratios else None
        ),
        "runs": run_records,
    }


def _collect_metrics_map(
    spark: SparkSession,
    group_ids: list[str],
    event_log_dir: Path | None,
) -> dict[str, dict[str, Any]]:
    _flush_listener_bus(spark)
    resolved_dir = event_log_dir_from_spark(spark, event_log_dir)
    events, opened, error = read_event_log_files(
        resolved_dir, app_id=spark.sparkContext.applicationId
    )
    if error:
        raise RuntimeError(f"could not parse Spark event logs: {error}")
    metrics = extract_group_metrics(events, group_ids)
    incomplete = {
        group_id: metrics.get(group_id, {}).get("validation_errors", [])
        for group_id in group_ids
        if metrics.get(group_id, {}).get("status") != "CAPTURED"
    }
    if incomplete:
        raise RuntimeError(
            f"event-log group/task counts did not reconcile for {len(incomplete)} groups "
            f"in {len(opened)} event log file(s): {incomplete}"
        )
    return metrics


def _select_join_stage_metrics(
    strategy: str,
    group_metrics: dict[str, Any],
) -> dict[str, Any]:
    """Select and summarize the stage that executes the join for this strategy."""
    plan = str(group_metrics.get("event_log_final_plan") or "").lower()
    if "broadcasthashjoin" in plan:
        selection_metric = "input_records"
        selection_method = "heuristic: largest input-record completed stage for broadcast join"
    elif "sortmergejoin" in plan:
        selection_metric = "shuffle_read_bytes"
        selection_method = "heuristic: largest shuffle-read completed stage for sort-merge join"
    else:
        raise RuntimeError(f"cannot identify join operator in executed plan for {strategy}")

    candidates = [
        stage
        for stage in group_metrics.get("stage_metrics", {}).values()
        if stage.get("stage_completed")
        and not stage.get("stage_failed")
        and not stage.get("superseded_attempt")
        and stage.get("task_duration_ms", {}).get("median") is not None
    ]
    if not candidates:
        raise RuntimeError(f"no completed join-stage task metrics captured for {strategy}")
    join_stage = max(
        candidates,
        key=lambda stage: (
            int(stage.get(selection_metric, 0)),
            int(stage.get("successful_task_count", 0)),
        ),
    )
    duration = join_stage["task_duration_ms"]
    return {
        "stage_id": join_stage["stage_id"],
        "stage_attempt_id": join_stage["stage_attempt_id"],
        "stage_name": join_stage.get("stage_name"),
        "selection_metric": selection_metric,
        "selection_metric_value": int(join_stage.get(selection_metric, 0)),
        "selection_method": selection_method,
        "task_count": int(join_stage["successful_task_count"]),
        "task_duration_median_ms": duration["median"],
        "task_duration_max_ms": duration["max"],
        "max_to_median_ratio": duration["max_to_median_ratio"],
    }


def run_skew_study(
    spark: SparkSession,
    order_items: DataFrame,
    products: DataFrame,
    output_dir: Path,
    *,
    warmups: int = 1,
    repetitions: int = 5,
    shuffle_partitions: int = 96,
    salt_factor: int = 16,
    include_percentile_metric: bool = False,
    strategies: tuple[str, ...] = SKEW_STRATEGIES,
    event_log_dir: Path | None = None,
) -> dict[str, Any]:
    """Compare join strategies on the same skewed ``order_items x products`` workload."""
    output_dir.mkdir(parents=True, exist_ok=True)
    skewed_items, skew_info = ensure_skewed_order_items(spark, order_items, products)

    records: dict[str, list[dict[str, Any]]] = {s: [] for s in strategies}
    plans: dict[str, str] = {}
    parity_ref: list[dict[str, Any]] | None = None
    parity_status = "PASS"
    group_ids: list[str] = []

    def exec_once(strategy: str, *, kind: str, index: int) -> None:
        nonlocal parity_ref, parity_status
        configure_strategy_session(spark, strategy, shuffle_partitions=shuffle_partitions)
        frame = join_and_aggregate(
            skewed_items,
            products,
            strategy=strategy,
            salt_factor=salt_factor,
            include_percentile_metric=include_percentile_metric,
        )
        if strategy not in plans:
            plans[strategy] = capture_formatted_plan(frame)
        gid = f"m6-skew-{strategy}-{kind}-{index}-{uuid.uuid4().hex[:8]}"
        group_ids.append(gid)
        t0 = time.perf_counter()
        with _job_group(spark, gid, f"M6 skew {strategy} {kind}-{index}"):
            rows = _collect_agg_parity_key(frame)
        elapsed = time.perf_counter() - t0
        if parity_ref is None:
            parity_ref = rows
        elif rows != parity_ref:
            parity_status = "FAIL"
        executed = executed_plan_text(frame)
        records[strategy].append(
            {
                "group_id": gid,
                "kind": kind,
                "index": index,
                "elapsed_seconds": round(elapsed, 6),
                "group_rows": len(rows),
                "unexecuted_plan_excerpt": executed[:4000],
            }
        )

    for w in range(warmups):
        for strategy in strategies:
            exec_once(strategy, kind="warmup", index=w)

    for rep in range(repetitions):
        shift = rep % len(strategies)
        rotated = strategies[shift:] + strategies[:shift]
        for strategy in rotated:
            exec_once(strategy, kind="timed", index=rep)

    if parity_status != "PASS":
        raise AssertionError("Skew study strategies produced mismatched aggregate results")

    metrics = _collect_metrics_map(spark, group_ids, event_log_dir)
    plan_dir = output_dir / "plans"
    plan_dir.mkdir(parents=True, exist_ok=True)
    results = {}
    for strategy in strategies:
        for run in records[strategy]:
            if run["kind"] == "timed":
                metrics[run["group_id"]]["join_stage"] = _select_join_stage_metrics(
                    strategy, metrics[run["group_id"]]
                )
        summary = _aggregate_event_metrics(records[strategy], metrics)
        join_stage_runs = [
            metrics[run["group_id"]]["join_stage"]
            for run in records[strategy]
            if run["kind"] == "timed"
        ]
        summary["aqe_settings"] = {
            "enabled": strategy in {"aqe_skew", "broadcast"},
            "skew_join_enabled": strategy in {"aqe_skew", "broadcast"},
            "coalesce_partitions_enabled": strategy in {"aqe_skew", "broadcast"},
        }
        summary["join_method"] = (
            "broadcast_hash_join"
            if strategy in {"broadcast", "broadcast_no_aqe"}
            else "sort_merge_join"
        )
        summary["median_join_stage_task_count"] = int(
            statistics.median(int(run["task_count"]) for run in join_stage_runs)
        )
        summary["median_join_stage_task_median_ms"] = round(
            statistics.median(float(run["task_duration_median_ms"]) for run in join_stage_runs), 2
        )
        summary["median_join_stage_task_max_ms"] = round(
            statistics.median(float(run["task_duration_max_ms"]) for run in join_stage_runs), 2
        )
        summary["median_join_stage_max_to_median_ratio"] = round(
            statistics.median(float(run["max_to_median_ratio"]) for run in join_stage_runs), 2
        )
        results[strategy] = summary
        timed_gids = [r["group_id"] for r in records[strategy] if r["kind"] == "timed"]
        final_plan = (
            metrics.get(timed_gids[-1], {}).get("event_log_final_plan")
            if timed_gids
            else None
        )
        (plan_dir / f"skew_{strategy}.txt").write_text(
            "--- Unexecuted frame explain plan (collection uses an ordered derived frame) ---\n"
            + plans[strategy]
            + "\n\n--- Executed/Adaptive Plan (from event log) ---\n"
            + (final_plan or "NOT_AVAILABLE"),
            encoding="utf-8",
        )

    return {
        "experiment": "skew_study",
        "skew_distribution": skew_info,
        "protocol": {
            "warmups": warmups,
            "repetitions": repetitions,
            "shuffle_partitions": shuffle_partitions,
            "salt_factor": salt_factor,
            "include_percentile_metric": include_percentile_metric,
            "order": "rotating",
            "parity": parity_status,
        },
        "strategies": results,
    }


W6_PUZZLE_STRATEGIES: tuple[str, ...] = ("shuffle_aqe", "broadcast")
W6_AQE_SETTINGS: dict[str, Any] = {
    "enabled": True,
    "coalesce_partitions_enabled": True,
    "skew_join_enabled": True,
    "auto_broadcast_join_threshold_bytes": -1,
    "adaptive_auto_broadcast_join_threshold_bytes": -1,
    "local_shuffle_reader_enabled": True,
}


def _configure_w6_puzzle_session(spark: SparkSession, shuffle_partitions: int) -> None:
    """Apply identical AQE settings to the W6 shuffle and broadcast cells."""
    spark.conf.set("spark.sql.shuffle.partitions", str(shuffle_partitions))
    spark.conf.set("spark.sql.adaptive.enabled", "true")
    spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
    spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
    spark.conf.set("spark.sql.adaptive.localShuffleReader.enabled", "true")
    # The merge hint selects the shuffle cell; the broadcast hint selects its
    # counterpart. Keep both automatic thresholds identical and disabled.
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
    spark.conf.set("spark.sql.adaptive.autoBroadcastJoinThreshold", "-1")


def _build_w6_like_frame(items: DataFrame, products: DataFrame, strategy: str) -> DataFrame:
    """Build the high-cardinality aggregate exercised by the W6 hypothesis test."""
    from pyspark.sql import functions as F

    prod = products.select("product_id", "category", "subcategory", "unit_cogs")
    if strategy == "broadcast":
        joined = items.alias("li").join(F.broadcast(prod.alias("p")), "product_id", "inner")
    elif strategy == "shuffle_aqe":
        joined = items.alias("li").join(prod.hint("MERGE").alias("p"), "product_id", "inner")
    else:
        raise ValueError(f"unsupported W6 puzzle strategy {strategy!r}")

    line_val = (F.col("li.quantity") * F.col("li.unit_price")).cast("double")
    percentiles = F.percentile_approx(line_val, [0.50, 0.95], 10_000)
    return joined.groupBy(
        F.substring(F.col("li.order_id"), 1, 7).alias("order_bucket"),
        F.col("li.product_id"),
        F.col("p.category"),
    ).agg(
        F.count(F.lit(1)).cast("long").alias("line_count"),
        F.sum("li.quantity").cast("long").alias("total_qty"),
        F.sum(F.col("li.quantity") * F.col("p.unit_cogs")).alias("cogs_sum"),
        percentiles.getItem(0).alias("p50_val"),
        percentiles.getItem(1).alias("p95_val"),
    )


def _verify_w6_executed_plan(strategy: str, plan: str) -> dict[str, Any]:
    """Require the post-action physical plan to prove the percentile aggregate executed."""
    lowered = plan.lower()
    has_object_hash_aggregate = "objecthashaggregate" in lowered
    has_percentile_approx = "percentile_approx" in lowered
    join_operator = "broadcasthashjoin" if strategy == "broadcast" else "sortmergejoin"
    has_join_operator = join_operator in lowered
    is_final_adaptive_plan = "adaptivesparkplan" in lowered and "isfinalplan=true" in lowered
    if not has_object_hash_aggregate or not has_percentile_approx or not has_join_operator or not is_final_adaptive_plan:
        raise AssertionError(
            f"W6 executed plan did not prove {strategy}: "
            f"ObjectHashAggregate={has_object_hash_aggregate}, "
            f"percentile_approx={has_percentile_approx}, {join_operator}={has_join_operator}, "
            f"final_adaptive_plan={is_final_adaptive_plan}"
        )
    return {
        "source": "queryExecution.executedPlan after timed action",
        "contains_object_hash_aggregate": has_object_hash_aggregate,
        "contains_percentile_approx": has_percentile_approx,
        "is_final_adaptive_plan": is_final_adaptive_plan,
        "join_operator": "BroadcastHashJoin" if strategy == "broadcast" else "SortMergeJoin",
    }


def _w6_timed_summary(frame: DataFrame) -> DataFrame:
    """Consume every W6 aggregate, including both percentile values, in the timed action."""
    from pyspark.sql import functions as F

    return frame.agg(
        F.count(F.lit(1)).alias("groups"),
        F.sum("line_count").alias("lines"),
        F.sum("total_qty").alias("qty"),
        F.sum("cogs_sum").alias("cogs_checksum"),
        F.sum("p50_val").alias("p50_checksum"),
        F.sum("p95_val").alias("p95_checksum"),
    )


def run_w6_puzzle_heap_probe(
    *,
    items_parquet: Path,
    products_parquet: Path,
    output_dir: Path,
    driver_memory: str,
    master: str = "local[4]",
    warmups: int = 1,
    repetitions: int = 5,
    shuffle_partitions: int = 96,
    strategies: tuple[str, ...] = W6_PUZZLE_STRATEGIES,
) -> dict[str, Any]:
    """Run the W6 join cells in one fresh JVM for a fixed driver heap."""
    if not strategies or any(strategy not in W6_PUZZLE_STRATEGIES for strategy in strategies):
        raise ValueError(f"unsupported W6 puzzle strategies: {strategies!r}")
    output_dir.mkdir(parents=True, exist_ok=True)
    event_dir = output_dir / f"eventlogs_w6_{driver_memory}_matrix"
    plan_dir = output_dir / "plans"
    plan_dir.mkdir(parents=True, exist_ok=True)
    spark = create_depth_spark(
        app_name=f"m6-w6-puzzle-{driver_memory}-aqe-on-matrix",
        master=master,
        driver_memory=driver_memory,
        shuffle_partitions=shuffle_partitions,
        event_log_dir=event_dir,
        ui_port=0,
    )
    try:
        items = spark.read.parquet(str(items_parquet))
        products = spark.read.parquet(str(products_parquet))
        records: dict[str, list[dict[str, Any]]] = {strategy: [] for strategy in strategies}
        plans: dict[str, str] = {}
        group_ids: list[str] = []
        cell_order: list[dict[str, Any]] = []

        def exec_once(strategy: str, *, kind: str, index: int) -> None:
            _configure_w6_puzzle_session(spark, shuffle_partitions)
            frame = _build_w6_like_frame(items, products, strategy)
            if strategy not in plans:
                plans[strategy] = capture_formatted_plan(frame)
            group_id = f"m6-w6-{driver_memory}-{strategy}-{kind}-{index}-{uuid.uuid4().hex[:8]}"
            group_ids.append(group_id)
            summary_frame = _w6_timed_summary(frame)
            start = time.perf_counter()
            with _job_group(
                spark,
                group_id,
                f"W6 puzzle {driver_memory} {strategy} {kind}-{index}",
            ):
                # first()/head() executes a derived limit DataFrame. Collect
                # this one-row aggregate itself so its AQE plan is the one run.
                summary_row = summary_frame.collect()[0]
            elapsed = time.perf_counter() - start
            executed_plan = executed_plan_text(summary_frame)
            records[strategy].append(
                {
                    "group_id": group_id,
                    "kind": kind,
                    "index": index,
                    "elapsed_seconds": round(elapsed, 6),
                    "group_rows": int(summary_row["groups"]),
                    "line_rows": int(summary_row["lines"]),
                    "quantity_sum": int(summary_row["qty"]),
                    "cogs_checksum": str(summary_row["cogs_checksum"]),
                    "p50_checksum": float(summary_row["p50_checksum"]),
                    "p95_checksum": float(summary_row["p95_checksum"]),
                    "executed_plan": executed_plan,
                }
            )
            cell_order.append({"kind": kind, "index": index, "strategy": strategy})

        for warmup_index in range(warmups):
            for strategy in strategies:
                exec_once(strategy, kind="warmup", index=warmup_index)
        rotation_offset = 1 if driver_memory == "4g" else 0
        for repetition in range(repetitions):
            shift = (repetition + rotation_offset) % len(strategies)
            rotated = strategies[shift:] + strategies[:shift]
            for strategy in rotated:
                exec_once(strategy, kind="timed", index=repetition)

        metrics = _collect_metrics_map(spark, group_ids, event_dir)
        cells: dict[str, dict[str, Any]] = {}
        for strategy in strategies:
            timed_runs = [run for run in records[strategy] if run["kind"] == "timed"]
            for run in timed_runs:
                event_metrics = metrics[run["group_id"]]
                direct_plan = str(run["executed_plan"])
                run["executed_plan_verification"] = _verify_w6_executed_plan(
                    strategy, direct_plan
                )
                run["executed_plan_excerpt"] = direct_plan[:4000]
                run["event_log_plan_excerpt"] = str(
                    event_metrics.get("event_log_final_plan") or ""
                )[:4000]
            summary = _aggregate_event_metrics(records[strategy], metrics)
            final_plan = str(metrics[timed_runs[-1]["group_id"]].get("event_log_final_plan") or "")
            plan_path = plan_dir / f"w6_puzzle_{driver_memory}_{strategy}.txt"
            plan_path.write_text(
                plans[strategy]
                + "\n\n--- queryExecution.executedPlan after timed action ---\n"
                + str(timed_runs[-1]["executed_plan"])
                + "\n\n--- SQL plan from Spark event log ---\n"
                + final_plan,
                encoding="utf-8",
            )
            payload = {
                "driver_memory": driver_memory,
                "strategy": strategy,
                "master": master,
                "shuffle_partitions": shuffle_partitions,
                "aqe_settings": W6_AQE_SETTINGS,
                **summary,
            }
            (output_dir / f"w6_puzzle_{driver_memory}_{strategy}.json").write_text(
                json.dumps(payload, indent=2) + "\n", encoding="utf-8"
            )
            cells[strategy] = payload
        matrix = {
            "driver_memory": driver_memory,
            "master": master,
            "shuffle_partitions": shuffle_partitions,
            "aqe_settings": W6_AQE_SETTINGS,
            "warmups": warmups,
            "repetitions": repetitions,
            "rotation_offset": rotation_offset,
            "cell_order": cell_order,
            "cells": cells,
        }
        (output_dir / f"w6_puzzle_{driver_memory}_matrix.json").write_text(
            json.dumps(matrix, indent=2) + "\n", encoding="utf-8"
        )
        return matrix
    finally:
        spark.stop()


def run_w6_puzzle_probe(
    *,
    items_parquet: Path,
    products_parquet: Path,
    output_dir: Path,
    driver_memory: str,
    strategy: str,
    master: str = "local[4]",
    warmups: int = 1,
    repetitions: int = 5,
    shuffle_partitions: int = 96,
) -> dict[str, Any]:
    """Run one AQE-on W6 cell and verify its post-action physical plan."""
    matrix = run_w6_puzzle_heap_probe(
        items_parquet=items_parquet,
        products_parquet=products_parquet,
        output_dir=output_dir,
        driver_memory=driver_memory,
        master=master,
        warmups=warmups,
        repetitions=repetitions,
        shuffle_partitions=shuffle_partitions,
        strategies=(strategy,),
    )
    return matrix["cells"][strategy]


def run_w6_broadcast_puzzle(
    *,
    items_parquet: Path,
    products_parquet: Path,
    output_dir: Path,
    master: str = "local[4]",
    warmups: int = 1,
    repetitions: int = 5,
    shuffle_partitions: int = 96,
) -> dict[str, Any]:
    """Compare shuffle and broadcast under AQE at both driver heap sizes."""
    output_dir.mkdir(parents=True, exist_ok=True)
    heap_order = ("1g", "4g")
    cells: dict[str, dict[str, Any]] = {}
    cell_order_by_heap: dict[str, list[dict[str, Any]]] = {}
    rotation_offset_by_heap: dict[str, int] = {}
    for memory in heap_order:
        command = [
            sys.executable,
            "-m",
            "labs.spark_depth.run_all",
            "--w6-heap-matrix",
            "--items-parquet",
            str(items_parquet),
            "--products-parquet",
            str(products_parquet),
            "--output-dir",
            str(output_dir),
            "--driver-memory",
            memory,
            "--master",
            master,
            "--warmups",
            str(warmups),
            "--repetitions",
            str(repetitions),
            "--shuffle-partitions",
            str(shuffle_partitions),
        ]
        subprocess.run(command, check=True, timeout=2 * 60 * 60)
        matrix = json.loads(
            (output_dir / f"w6_puzzle_{memory}_matrix.json").read_text(encoding="utf-8")
        )
        cell_order_by_heap[memory] = matrix["cell_order"]
        rotation_offset_by_heap[memory] = matrix["rotation_offset"]
        for strategy, cell in matrix["cells"].items():
            cells[f"{memory}_{strategy}"] = cell

    return {
        "experiment": "w6_broadcast_puzzle",
        "hypothesis": (
            "Test whether the default 1 GiB driver heap contributed to the earlier Week 6 "
            "broadcast slowdown during a high-cardinality percentile_approx aggregate. "
            "Shuffle and broadcast use the same AQE-on configuration; the explicit join "
            "strategy is the only per-cell change."
        ),
        "protocol": {
            "warmups": warmups,
            "repetitions": repetitions,
            "shuffle_partitions": shuffle_partitions,
            "aqe_settings": W6_AQE_SETTINGS,
            "heap_order": list(heap_order),
            "rotation_offset_by_heap": rotation_offset_by_heap,
            "cell_order_by_heap": cell_order_by_heap,
            "join_cell_order": (
                "rotates per timed repetition within each heap; the 4 GiB heap starts with "
                "broadcast to counterbalance the 1 GiB heap"
            ),
        },
        "cells": cells,
    }


def run_cache_experiment(
    spark: SparkSession,
    order_items: DataFrame,
    products: DataFrame,
    *,
    warmups: int = 1,
    repetitions: int = 5,
    event_log_dir: Path | None = None,
) -> dict[str, Any]:
    """Compare no-cache vs MEMORY_AND_DISK cache on three iterative downstream aggregations."""
    from pyspark.sql import functions as F

    spark.conf.set("spark.sql.adaptive.enabled", "true")
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", str(64 * 1024 * 1024))

    def build_base() -> DataFrame:
        return order_items.join(F.broadcast(products), "product_id", "inner").select(
            "order_item_id",
            "category",
            "subcategory",
            "quantity",
            "unit_price",
            "discount_pct",
            "unit_cogs",
        )

    def three_queries(df: DataFrame) -> dict[str, int]:
        c1 = df.groupBy("category").agg(F.sum("quantity").alias("q")).count()
        c2 = df.groupBy("discount_pct").agg(F.count(F.lit(1)).alias("n")).count()
        c3 = df.groupBy("quantity").agg(F.sum("unit_price").alias("u")).count()
        return {"categories": int(c1), "discounts": int(c2), "quantities": int(c3)}

    records: dict[str, list[dict[str, Any]]] = {"no_cache": [], "cached": []}
    storage_samples: list[dict[str, Any]] = []
    group_ids: list[str] = []

    def exec_mode(mode: str, kind: str, idx: int) -> None:
        gid = f"m6-cache-{mode}-{kind}-{idx}-{uuid.uuid4().hex[:8]}"
        group_ids.append(gid)
        base = build_base()
        if mode == "cached":
            base = base.cache()
        t0 = time.perf_counter()
        try:
            with _job_group(spark, gid, f"M6 cache {mode} {kind}-{idx}"):
                counts = three_queries(base)
            elapsed = time.perf_counter() - t0
            if mode == "cached":
                rdds = spark.sparkContext._jsc.sc().getRDDStorageInfo()
                mem_used = sum(int(r.memSize()) for r in rdds)
                disk_used = sum(int(r.diskSize()) for r in rdds)
                cached_parts = sum(int(r.numCachedPartitions()) for r in rdds)
                storage_samples.append(
                    {
                        "kind": kind,
                        "index": idx,
                        "memory_bytes": mem_used,
                        "disk_bytes": disk_used,
                        "cached_partitions": cached_parts,
                    }
                )
        finally:
            if mode == "cached":
                base.unpersist(blocking=True)
        records[mode].append(
            {
                "group_id": gid,
                "kind": kind,
                "index": idx,
                "elapsed_seconds": round(elapsed, 6),
                "counts": counts,
            }
        )

    for w in range(warmups):
        exec_mode("no_cache", "warmup", w)
        exec_mode("cached", "warmup", w)
    for rep in range(repetitions):
        order = ("no_cache", "cached") if rep % 2 == 0 else ("cached", "no_cache")
        for mode in order:
            exec_mode(mode, "timed", rep)

    metrics = _collect_metrics_map(spark, group_ids, event_log_dir)
    timed_storage = [s for s in storage_samples if s["kind"] == "timed"]

    narrow_records: dict[str, list[dict[str, Any]]] = {"no_cache": [], "cached": []}
    narrow_storage_samples: list[dict[str, Any]] = []
    narrow_group_ids: list[str] = []

    def build_narrow_base() -> DataFrame:
        return (
            order_items.join(
                F.broadcast(products.select("product_id", "category")),
                "product_id",
                "inner",
            )
            .select("category", "quantity")
        )

    def exec_narrow(mode: str, kind: str, idx: int) -> None:
        gid = f"m6-cache-narrow-{mode}-{kind}-{idx}-{uuid.uuid4().hex[:8]}"
        narrow_group_ids.append(gid)
        base = build_narrow_base()
        if mode == "cached":
            base = base.cache()
        t0 = time.perf_counter()
        results: list[list[tuple[str, int]]] = []
        try:
            with _job_group(spark, gid, f"M6 narrow cache {mode} {kind}-{idx}"):
                for _ in range(10):
                    rows = (
                        base.groupBy("category")
                        .agg(F.sum("quantity").alias("total_quantity"))
                        .orderBy("category")
                        .collect()
                    )
                    results.append(
                        [(str(row["category"]), int(row["total_quantity"])) for row in rows]
                    )
            elapsed = time.perf_counter() - t0
            if not results or any(result != results[0] for result in results[1:]):
                raise AssertionError("narrow-cache repeated queries returned inconsistent results")
            if mode == "cached":
                rdds = spark.sparkContext._jsc.sc().getRDDStorageInfo()
                narrow_storage_samples.append(
                    {
                        "kind": kind,
                        "index": idx,
                        "memory_bytes": sum(int(r.memSize()) for r in rdds),
                        "disk_bytes": sum(int(r.diskSize()) for r in rdds),
                        "cached_partitions": sum(int(r.numCachedPartitions()) for r in rdds),
                    }
                )
        finally:
            if mode == "cached":
                base.unpersist(blocking=True)
        narrow_records[mode].append(
            {
                "group_id": gid,
                "kind": kind,
                "index": idx,
                "elapsed_seconds": round(elapsed, 6),
                "reuses": 10,
                "result_checksum": hashlib.sha256(
                    json.dumps(results[0], separators=(",", ":")).encode("utf-8")
                ).hexdigest(),
            }
        )

    for w in range(warmups):
        exec_narrow("no_cache", "warmup", w)
        exec_narrow("cached", "warmup", w)
    for rep in range(repetitions):
        order = ("no_cache", "cached") if rep % 2 == 0 else ("cached", "no_cache")
        for mode in order:
            exec_narrow(mode, "timed", rep)

    narrow_metrics = _collect_metrics_map(spark, narrow_group_ids, event_log_dir)
    timed_narrow_storage = [s for s in narrow_storage_samples if s["kind"] == "timed"]
    narrow_checksums = {
        mode: [r["result_checksum"] for r in narrow_records[mode] if r["kind"] == "timed"]
        for mode in ("no_cache", "cached")
    }
    if narrow_checksums["no_cache"] != narrow_checksums["cached"]:
        raise AssertionError("narrow-cache and no-cache repeated query results do not match")
    return {
        "experiment": "cache_vs_no_cache",
        "no_cache": _aggregate_event_metrics(records["no_cache"], metrics),
        "cached": _aggregate_event_metrics(records["cached"], metrics),
        "cache_storage_cost": {
            "median_memory_bytes": (
                int(statistics.median(s["memory_bytes"] for s in timed_storage))
                if timed_storage
                else 0
            ),
            "median_disk_bytes": (
                int(statistics.median(s["disk_bytes"] for s in timed_storage))
                if timed_storage
                else 0
            ),
            "samples": storage_samples,
        },
        "narrow_column_reuse_10": {
            "protocol": {
                "cache_columns": ["category", "quantity"],
                "downstream_query": "groupBy(category).sum(quantity)",
                "reuses_per_run": 10,
                "warmups": warmups,
                "repetitions": repetitions,
                "order": "rotating",
            },
            "no_cache": _aggregate_event_metrics(narrow_records["no_cache"], narrow_metrics),
            "cached": _aggregate_event_metrics(narrow_records["cached"], narrow_metrics),
            "cache_storage_cost": {
                "median_memory_bytes": (
                    int(statistics.median(s["memory_bytes"] for s in timed_narrow_storage))
                    if timed_narrow_storage
                    else 0
                ),
                "median_disk_bytes": (
                    int(statistics.median(s["disk_bytes"] for s in timed_narrow_storage))
                    if timed_narrow_storage
                    else 0
                ),
                "samples": narrow_storage_samples,
            },
        },
    }


def run_shuffle_partition_sweep(
    spark: SparkSession,
    order_items: DataFrame,
    products: DataFrame,
    *,
    partition_counts: tuple[int, ...] = (8, 32, 96, 200, 400),
    warmups: int = 1,
    repetitions: int = 5,
    event_log_dir: Path | None = None,
) -> dict[str, Any]:
    """Sweep ``spark.sql.shuffle.partitions`` with AQE disabled to isolate partition sizing."""
    records: dict[int, list[dict[str, Any]]] = {p: [] for p in partition_counts}
    group_ids: list[str] = []

    def exec_part(parts: int, kind: str, idx: int) -> None:
        configure_strategy_session(spark, "default_no_aqe", shuffle_partitions=parts)
        frame = join_and_aggregate(order_items, products, strategy="default_no_aqe")
        gid = f"m6-shuf-{parts}-{kind}-{idx}-{uuid.uuid4().hex[:8]}"
        group_ids.append(gid)
        t0 = time.perf_counter()
        with _job_group(spark, gid, f"M6 shuffle {parts} {kind}-{idx}"):
            rows = _collect_agg_parity_key(frame)
        elapsed = time.perf_counter() - t0
        records[parts].append(
            {
                "group_id": gid,
                "kind": kind,
                "index": idx,
                "elapsed_seconds": round(elapsed, 6),
                "group_rows": len(rows),
            }
        )

    cell_order: list[dict[str, Any]] = []
    for w in range(warmups):
        shift = w % len(partition_counts)
        for parts in partition_counts[shift:] + partition_counts[:shift]:
            exec_part(parts, "warmup", w)
            cell_order.append({"kind": "warmup", "index": w, "partitions": parts})
    for rep in range(repetitions):
        shift = rep % len(partition_counts)
        for parts in partition_counts[shift:] + partition_counts[:shift]:
            exec_part(parts, "timed", rep)
            cell_order.append({"kind": "timed", "index": rep, "partitions": parts})

    metrics = _collect_metrics_map(spark, group_ids, event_log_dir)
    return {
        "experiment": "shuffle_partition_sweep",
        "aqe_enabled": False,
        "order": "rotating across warm-up and timed repetitions",
        "cell_order": cell_order,
        "partitions": {
            str(parts): _aggregate_event_metrics(records[parts], metrics)
            for parts in partition_counts
        },
    }


def _parquet_file_stats(root: Path) -> dict[str, Any]:
    files = sorted(p for p in root.rglob("*.parquet") if p.is_file())
    sizes = [p.stat().st_size for p in files]
    return {
        "file_count": len(files),
        "total_bytes": sum(sizes),
        "min_file_bytes": min(sizes) if sizes else 0,
        "median_file_bytes": int(statistics.median(sizes)) if sizes else 0,
        "max_file_bytes": max(sizes) if sizes else 0,
    }


def run_file_sizing_experiment(
    spark: SparkSession,
    order_items: DataFrame,
    work_dir: Path,
    *,
    small_partitions: int = 400,
    target_file_mb: int = 128,
    warmups: int = 1,
    repetitions: int = 5,
    event_log_dir: Path | None = None,
) -> dict[str, Any]:
    """Compare many small Parquet files vs ~128 MB target file sizing on write + scan."""
    from pyspark.sql import functions as F

    small_dir = work_dir / "parquet_small"
    sized_dir = work_dir / "parquet_128mb"

    t0 = time.perf_counter()
    order_items.repartition(small_partitions).write.mode("overwrite").parquet(str(small_dir))
    small_write_s = round(time.perf_counter() - t0, 6)
    small_stats = _parquet_file_stats(small_dir)

    target_bytes = target_file_mb * 1024 * 1024
    sized_partitions = max(1, round(small_stats["total_bytes"] / target_bytes))
    t0 = time.perf_counter()
    order_items.coalesce(sized_partitions).write.mode("overwrite").parquet(str(sized_dir))
    sized_write_s = round(time.perf_counter() - t0, 6)
    sized_stats = _parquet_file_stats(sized_dir)

    records: dict[str, list[dict[str, Any]]] = {"small_files": [], "target_128mb": []}
    group_ids: list[str] = []

    def read_once(layout: str, path: Path, kind: str, idx: int) -> None:
        gid = f"m6-files-{layout}-{kind}-{idx}-{uuid.uuid4().hex[:8]}"
        group_ids.append(gid)
        t_start = time.perf_counter()
        with _job_group(spark, gid, f"M6 files {layout} {kind}-{idx}"):
            row = (
                spark.read.parquet(str(path))
                .agg(
                    F.count(F.lit(1)).alias("n"),
                    F.sum("quantity").alias("q"),
                )
                .first()
            )
        elapsed = time.perf_counter() - t_start
        records[layout].append(
            {
                "group_id": gid,
                "kind": kind,
                "index": idx,
                "elapsed_seconds": round(elapsed, 6),
                "row_count": int(row["n"]),
                "quantity_sum": int(row["q"]),
            }
        )

    for w in range(warmups):
        read_once("small_files", small_dir, "warmup", w)
        read_once("target_128mb", sized_dir, "warmup", w)
    for rep in range(repetitions):
        order = (
            ("small_files", small_dir, "target_128mb", sized_dir)
            if rep % 2 == 0
            else ("target_128mb", sized_dir, "small_files", small_dir)
        )
        read_once(order[0], order[1], "timed", rep)
        read_once(order[2], order[3], "timed", rep)

    metrics = _collect_metrics_map(spark, group_ids, event_log_dir)
    return {
        "experiment": "file_sizing_128mb",
        "target_file_mb": target_file_mb,
        "small_files": {
            "write_seconds": small_write_s,
            "layout": small_stats,
            "read": _aggregate_event_metrics(records["small_files"], metrics),
        },
        "target_128mb": {
            "target_partitions": sized_partitions,
            "write_seconds": sized_write_s,
            "layout": sized_stats,
            "read": _aggregate_event_metrics(records["target_128mb"], metrics),
        },
    }


def run_delta_zorder_experiment(
    spark: SparkSession,
    order_items: DataFrame,
    work_dir: Path,
    *,
    initial_partitions: int = 200,
    max_file_size_bytes: int = 32 * 1024 * 1024,
    filter_product_id: str = "P002500",
    warmups: int = 1,
    repetitions: int = 5,
    event_log_dir: Path | None = None,
) -> dict[str, Any]:
    """Measure Delta file counts, ZORDER compaction, and data skipping before/after OPTIMIZE."""
    from delta.tables import DeltaTable
    from pyspark.sql import functions as F

    spark.conf.set("spark.databricks.delta.optimize.maxFileSize", str(max_file_size_bytes))
    delta_dir = work_dir / "delta_order_items"
    t0 = time.perf_counter()
    (
        order_items.repartition(initial_partitions, F.crc32(F.col("order_item_id")))
        .write.format("delta")
        .mode("overwrite")
        .save(str(delta_dir))
    )
    write_s = round(time.perf_counter() - t0, 6)

    def detail_snapshot() -> dict[str, Any]:
        row = (
            DeltaTable.forPath(spark, str(delta_dir))
            .detail()
            .select("numFiles", "sizeInBytes")
            .first()
        )
        num_files = int(row["numFiles"])
        size_bytes = int(row["sizeInBytes"])
        return {
            "num_files": num_files,
            "size_bytes": size_bytes,
            "avg_file_bytes": round(size_bytes / num_files, 1) if num_files else 0,
        }

    records: dict[str, list[dict[str, Any]]] = {"before_optimize": [], "after_optimize": []}
    group_ids: list[str] = []

    def probe_query(phase: str, kind: str, idx: int) -> None:
        gid = f"m6-zorder-{phase}-{kind}-{idx}-{uuid.uuid4().hex[:8]}"
        group_ids.append(gid)
        t_start = time.perf_counter()
        with _job_group(spark, gid, f"M6 zorder {phase} {kind}-{idx}"):
            row = (
                spark.read.format("delta")
                .load(str(delta_dir))
                .where(F.col("product_id") == F.lit(filter_product_id))
                .agg(
                    F.count(F.lit(1)).alias("n"),
                    F.sum("quantity").alias("q"),
                )
                .first()
            )
        elapsed = time.perf_counter() - t_start
        records[phase].append(
            {
                "group_id": gid,
                "kind": kind,
                "index": idx,
                "elapsed_seconds": round(elapsed, 6),
                "matched_rows": int(row["n"]),
                "matched_quantity": int(row["q"] or 0),
            }
        )

    before_detail = detail_snapshot()
    for w in range(warmups):
        probe_query("before_optimize", "warmup", w)
    for rep in range(repetitions):
        probe_query("before_optimize", "timed", rep)

    t_opt = time.perf_counter()
    opt_rows = (
        DeltaTable.forPath(spark, str(delta_dir))
        .optimize()
        .executeZOrderBy("product_id")
        .collect()
    )
    optimize_s = round(time.perf_counter() - t_opt, 6)
    opt_metrics = opt_rows[0]["metrics"].asDict() if opt_rows and opt_rows[0]["metrics"] else {}
    after_detail = detail_snapshot()

    for w in range(warmups):
        probe_query("after_optimize", "warmup", w)
    for rep in range(repetitions):
        probe_query("after_optimize", "timed", rep)

    if (
        records["before_optimize"][-1]["matched_rows"]
        != records["after_optimize"][-1]["matched_rows"]
    ):
        raise AssertionError("Delta OPTIMIZE + ZORDER changed selective query row count")

    metrics = _collect_metrics_map(spark, group_ids, event_log_dir)
    return {
        "experiment": "delta_optimize_zorder",
        "filter_product_id": filter_product_id,
        "initial_write_seconds": write_s,
        "optimize_seconds": optimize_s,
        "optimize_delta_metrics": {k: str(v) for k, v in opt_metrics.items()},
        "before_detail": before_detail,
        "after_detail": after_detail,
        "before_query": _aggregate_event_metrics(records["before_optimize"], metrics),
        "after_query": _aggregate_event_metrics(records["after_optimize"], metrics),
    }


def verify_m2_manifest(data_dir: Path) -> dict[str, Any]:
    """Verify ``order_items`` and ``products`` files against ``_MANIFEST.json`` hashes."""
    manifest_path = data_dir / "_MANIFEST.json"
    manifest_bytes = manifest_path.read_bytes()
    manifest_file_sha256 = hashlib.sha256(manifest_bytes).hexdigest()
    manifest = json.loads(manifest_bytes.decode("utf-8"))
    recomputed = canonical_manifest_sha256(manifest)
    if manifest.get("manifest_sha256") != recomputed:
        raise ValueError("canonical manifest hash mismatch: stored identity is stale or edited")
    checked: dict[str, int] = {}
    for entry in manifest["files"]:
        rel = str(entry["path"])
        if rel.startswith("order_items/") or rel.startswith("products/"):
            target = data_dir / rel
            file_bytes = target.read_bytes()
            actual = hashlib.sha256(file_bytes).hexdigest()
            if actual != entry["sha256"]:
                raise ValueError(f"hash mismatch for {rel}: {actual} != {entry['sha256']}")
            actual_size = len(file_bytes)
            if actual_size != int(entry["bytes"]):
                raise ValueError(
                    f"size mismatch for {rel}: {actual_size} != {entry['bytes']}"
                )
            checked[rel] = actual_size
    return {
        "dataset_id": data_dir.name,
        "manifest_sha256": manifest["manifest_sha256"],
        "manifest_file_sha256": manifest_file_sha256,
        "verified_files_count": len(checked),
        "verified_bytes": sum(checked.values()),
        "canonical_manifest_hash_recomputed": True,
    }


def stage_parquet_inputs(
    spark: SparkSession,
    data_dir: Path,
    stage_dir: Path,
) -> tuple[Path, Path]:
    """Verify source files against the manifest, then always rebuild typed Parquet."""
    verify_m2_manifest(data_dir)
    manifest = json.loads((data_dir / "_MANIFEST.json").read_text(encoding="utf-8"))
    manifest_items = sorted(
        data_dir / str(entry["path"])
        for entry in manifest["files"]
        if str(entry["path"]).startswith("order_items/")
        and Path(str(entry["path"])).suffix.lower() == ".csv"
    )
    manifest_products = sorted(
        data_dir / str(entry["path"])
        for entry in manifest["files"]
        if str(entry["path"]).startswith("products/")
        and Path(str(entry["path"])).suffix.lower() == ".csv"
    )
    if not manifest_items or not manifest_products:
        raise ValueError("manifest must list CSV files for order_items and products")
    items_out = stage_dir / "order_items.parquet"
    products_out = stage_dir / "products.parquet"
    stage_dir.mkdir(parents=True, exist_ok=True)
    items_df = (
        spark.read.schema(order_items_schema())
        .option("header", True)
        .option("mode", "FAILFAST")
        .csv([str(path) for path in manifest_items])
    )
    items_df.repartition(24).write.mode("overwrite").parquet(str(items_out))
    prod_df = (
        spark.read.schema(products_schema())
        .option("header", True)
        .option("mode", "FAILFAST")
        .csv([str(path) for path in manifest_products])
    )
    prod_df.coalesce(1).write.mode("overwrite").parquet(str(products_out))
    return items_out, products_out
