"""Network-free deterministic Spark fixture tests for M6.1 spark_depth."""

from __future__ import annotations

import hashlib
import json
from decimal import Decimal
from pathlib import Path

import pytest
from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

from labs.spark_depth.experiments import (
    run_cache_experiment,
    run_delta_zorder_experiment,
    run_file_sizing_experiment,
    run_shuffle_partition_sweep,
    run_skew_study,
    run_w6_puzzle_heap_probe,
    stage_parquet_inputs,
)
from labs.spark_depth.receipt import canonical_manifest_sha256
from labs.spark_depth.skew import (
    ensure_skewed_order_items,
    join_and_aggregate,
    order_items_schema,
    products_schema,
)


@pytest.fixture(scope="session")
def spark(tmp_path_factory: pytest.TempPathFactory) -> SparkSession:
    event_dir = tmp_path_factory.mktemp("eventlogs")
    builder = (
        SparkSession.builder.master("local[2]")
        .appName("dataforge-m6-spark-depth-tests")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.eventLog.enabled", "true")
        .config("spark.eventLog.compress", "false")
        .config("spark.eventLog.dir", event_dir.as_uri())
        .config("spark.ui.enabled", "false")
    )
    builder = builder.config(
        "spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension"
    ).config(
        "spark.sql.catalog.spark_catalog",
        "org.apache.spark.sql.delta.catalog.DeltaCatalog",
    )
    session = configure_spark_with_delta_pip(builder, extra_packages=[]).getOrCreate()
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
        "broadcast_no_aqe",
    }
    for strat in report["strategies"]:
        assert report["strategies"][strat]["n"] == 1
        assert (tmp_path / "skew_out" / "plans" / f"skew_{strat}.txt").is_file()
        timed_run = next(
            run for run in report["strategies"][strat]["runs"] if run["kind"] == "timed"
        )
        join_stage = timed_run["event_metrics"]["join_stage"]
        assert join_stage["task_count"] > 0
        assert join_stage["max_to_median_ratio"] >= 1.0
        assert report["strategies"][strat]["median_join_stage_max_to_median_ratio"] >= 1.0
    assert report["strategies"]["broadcast"]["aqe_settings"]["enabled"] is True
    assert report["strategies"]["broadcast_no_aqe"]["aqe_settings"]["enabled"] is False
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
    narrow_cache = cache_res["narrow_column_reuse_10"]
    assert narrow_cache["protocol"]["cache_columns"] == ["category", "quantity"]
    assert narrow_cache["protocol"]["reuses_per_run"] == 10
    assert narrow_cache["no_cache"]["n"] == narrow_cache["cached"]["n"] == 1
    assert narrow_cache["no_cache"]["runs"][0]["reuses"] == 10
    assert (
        narrow_cache["no_cache"]["runs"][0]["result_checksum"]
        == narrow_cache["cached"]["runs"][0]["result_checksum"]
    )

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


def test_stage_parquet_inputs_verifies_and_rebuilds_from_source(
    spark: SparkSession, tmp_path: Path
):
    data_dir = tmp_path / "large-seed42-fixture"
    (data_dir / "order_items").mkdir(parents=True)
    (data_dir / "products").mkdir(parents=True)
    items_csv = data_dir / "order_items" / "part-0.csv"
    unlisted_items_csv = data_dir / "order_items" / "unlisted.csv"
    products_csv = data_dir / "products" / "products.csv"
    items_csv.write_text(
        "order_item_id,order_id,product_id,quantity,unit_price,discount_pct\n"
        "I000001-1,O000001,P000001,3,100000.00,0.1000\n",
        encoding="utf-8",
    )
    unlisted_items_csv.write_text(
        "order_item_id,order_id,product_id,quantity,unit_price,discount_pct\n"
        "I999999-1,O999999,P000001,99,100000.00,0.1000\n",
        encoding="utf-8",
    )
    products_csv.write_text(
        "product_id,category,subcategory,base_price,unit_cogs\n"
        "P000001,Fashion,Fashion / Line 1,100000.00,50000.00\n",
        encoding="utf-8",
    )

    def write_manifest() -> None:
        manifest = {
            "manifest_sha256": "fixture-manifest",
            "files": [
                {
                    "path": path.relative_to(data_dir).as_posix(),
                    "bytes": path.stat().st_size,
                    "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
                }
                for path in (items_csv, products_csv)
            ],
        }
        manifest["manifest_sha256"] = canonical_manifest_sha256(manifest)
        (data_dir / "_MANIFEST.json").write_text(json.dumps(manifest), encoding="utf-8")

    write_manifest()
    stage_dir = tmp_path / "staged"
    items_path, _ = stage_parquet_inputs(spark, data_dir, stage_dir)
    # Unmanifested CSVs in the input directory are excluded from the staged data.
    assert spark.read.parquet(str(items_path)).agg({"quantity": "sum"}).first()[0] == 3

    items_csv.write_text(
        "order_item_id,order_id,product_id,quantity,unit_price,discount_pct\n"
        "I000001-1,O000001,P000001,9,100000.00,0.1000\n",
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="hash mismatch"):
        stage_parquet_inputs(spark, data_dir, stage_dir)

    write_manifest()
    items_path, _ = stage_parquet_inputs(spark, data_dir, stage_dir)
    assert spark.read.parquet(str(items_path)).agg({"quantity": "sum"}).first()[0] == 9


def test_delta_and_w6_probe_fixture_paths(spark: SparkSession, tmp_path: Path):
    items, products = _fixture_frames(spark, skewed=True)

    delta_report = run_delta_zorder_experiment(
        spark,
        items,
        tmp_path / "delta",
        initial_partitions=4,
        max_file_size_bytes=1_048_576,
        filter_product_id="P000001",
        warmups=1,
        repetitions=1,
    )
    assert delta_report["before_query"]["n"] == 1
    assert delta_report["after_query"]["n"] == 1
    assert delta_report["before_query"]["runs"][0]["matched_rows"] == 45
    assert delta_report["after_query"]["runs"][0]["matched_rows"] == 45

    parquet_dir = tmp_path / "w6_parquet"
    items_path = parquet_dir / "order_items"
    products_path = parquet_dir / "products"
    items.write.mode("overwrite").parquet(str(items_path))
    products.write.mode("overwrite").parquet(str(products_path))
    spark.stop()
    w6_report = run_w6_puzzle_heap_probe(
        items_parquet=items_path,
        products_parquet=products_path,
        output_dir=tmp_path / "w6_probe",
        driver_memory="1g",
        warmups=1,
        repetitions=1,
        shuffle_partitions=4,
        strategies=("shuffle_aqe", "broadcast"),
    )
    assert w6_report["repetitions"] == 1
    assert [cell["strategy"] for cell in w6_report["cell_order"] if cell["kind"] == "timed"] == [
        "shuffle_aqe",
        "broadcast",
    ]
    for strategy, join_operator in (
        ("shuffle_aqe", "SortMergeJoin"),
        ("broadcast", "BroadcastHashJoin"),
    ):
        cell = w6_report["cells"][strategy]
        assert cell["n"] == 1
        assert cell["aqe_settings"]["enabled"] is True
        timed_run = next(run for run in cell["runs"] if run["kind"] == "timed")
        assert timed_run["event_metrics"]["status"] == "CAPTURED"
        assert timed_run["executed_plan_verification"]["contains_object_hash_aggregate"] is True
        assert timed_run["executed_plan_verification"]["contains_percentile_approx"] is True
        assert timed_run["executed_plan_verification"]["source"] == (
            "queryExecution.executedPlan after timed action"
        )
        assert "percentile_approx" in timed_run["executed_plan_excerpt"].lower()
        assert timed_run["executed_plan_verification"]["join_operator"] == join_operator
