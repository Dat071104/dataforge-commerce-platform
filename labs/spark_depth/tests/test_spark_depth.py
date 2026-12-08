"""Network-free deterministic Spark fixture tests for M6.1 spark_depth."""

from __future__ import annotations

from decimal import Decimal
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from labs.spark_depth.experiments import (
    run_cache_experiment,
    run_file_sizing_experiment,
    run_shuffle_partition_sweep,
    run_skew_study,
)
from labs.spark_depth.skew import (
    ensure_skewed_order_items,
    join_and_aggregate,
    order_items_schema,
    products_schema,
)


@pytest.fixture(scope="session")
def spark(tmp_path_factory: pytest.TempPathFactory) -> SparkSession:
    event_dir = tmp_path_factory.mktemp("eventlogs")
    session = (
        SparkSession.builder.master("local[2]")
        .appName("dataforge-m6-spark-depth-tests")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.eventLog.enabled", "true")
        .config("spark.eventLog.compress", "false")
        .config("spark.eventLog.dir", event_dir.as_uri())
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


def _fixture_frames(spark: SparkSession, *, skewed: bool = True):
    products = spark.createDataFrame(
        [
            ("P000001", "Fashion", "Fashion / Line 1", Decimal("100000.00"), Decimal("50000.00")),
            ("P000002", "Footwear", "Footwear / Line 2", Decimal("200000.00"), Decimal("90000.00")),
            ("P000003", "Beauty", "Beauty / Line 3", Decimal("150000.00"), Decimal("70000.00")),
            ("P000004", "Accessories", "Accessories / Line 4", Decimal("80000.00"), Decimal("40000.00")),
        ],
        schema=products_schema(),
    )
    rows = []
    for idx in range(1, 61):
        if skewed:
            pid = "P000001" if idx <= 45 else f"P00000{(idx % 3) + 2}"
        else:
            pid = f"P00000{((idx - 1) % 4) + 1}"
        rows.append(
            (
                f"I{idx:06d}-1",
                f"O{idx:06d}",
                pid,
                (idx % 3) + 1,
                Decimal("100000.00"),
                Decimal("0.1000"),
            )
        )
    items = spark.createDataFrame(rows, schema=order_items_schema())
    return items, products


def test_skew_study_all_four_strategies_match_and_produce_plans(
    spark: SparkSession, tmp_path: Path
):
    items, products = _fixture_frames(spark, skewed=True)
    report = run_skew_study(
        spark,
        items,
        products,
        tmp_path / "skew_out",
        warmups=1,
        repetitions=1,
        shuffle_partitions=4,
        salt_factor=4,
    )
    assert report["protocol"]["parity"] == "PASS"
    assert report["skew_distribution"]["transform_applied"] is False
    assert set(report["strategies"]) == {
        "default_no_aqe",
        "aqe_skew",
        "manual_salting",
        "broadcast",
    }
    for strat in report["strategies"]:
        assert report["strategies"][strat]["n"] == 1
        assert (tmp_path / "skew_out" / "plans" / f"skew_{strat}.txt").is_file()
    broadcast_plan = (tmp_path / "skew_out" / "plans" / "skew_broadcast.txt").read_text(
        encoding="utf-8"
    )
    assert "BroadcastHashJoin" in broadcast_plan


def test_ensure_skewed_order_items_applies_deterministic_zipf_when_uniform(
    spark: SparkSession,
):
    items, products = _fixture_frames(spark, skewed=False)
    remapped_a, info_a = ensure_skewed_order_items(
        spark, items, products, min_top1_share=0.40, zipf_s=1.1, seed=42
    )
    remapped_b, info_b = ensure_skewed_order_items(
        spark, items, products, min_top1_share=0.40, zipf_s=1.1, seed=42
    )
    assert info_a["transform_applied"] is True
    assert info_a["natural_distribution"]["top1_share"] == pytest.approx(0.25)
    assert info_a["effective_distribution"]["total_rows"] == 60
    assert info_a["transform_sha256"] == info_b["transform_sha256"]
    assert remapped_a.orderBy("order_item_id").collect() == remapped_b.orderBy("order_item_id").collect()


def test_tuning_cache_sweep_and_file_sizing_smoke(spark: SparkSession, tmp_path: Path):
    items, products = _fixture_frames(spark, skewed=True)
    cache_res = run_cache_experiment(spark, items, products, warmups=1, repetitions=1)
    assert cache_res["no_cache"]["n"] == 1
    assert cache_res["cached"]["n"] == 1

    sweep_res = run_shuffle_partition_sweep(
        spark, items, products, partition_counts=(2, 4), warmups=1, repetitions=1
    )
    assert set(sweep_res["partitions"]) == {"2", "4"}

    files_res = run_file_sizing_experiment(
        spark,
        items,
        tmp_path / "files",
        small_partitions=6,
        target_file_mb=1,
        warmups=1,
        repetitions=1,
    )
    assert files_res["small_files"]["layout"]["file_count"] >= 1
    assert files_res["target_128mb"]["layout"]["file_count"] == 1
    # Verify join_and_aggregate percentile mode works cleanly as well
    pct_rows = join_and_aggregate(
        items, products, strategy="broadcast", include_percentile_metric=True
    ).collect()
    assert len(pct_rows) == 4
