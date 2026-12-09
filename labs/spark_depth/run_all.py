"""CLI runner for M6.1 Spark depth experiments."""

from __future__ import annotations

import argparse
import importlib.metadata
import json
import os
import subprocess
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .experiments import (
    create_depth_spark,
    run_cache_experiment,
    run_delta_zorder_experiment,
    run_file_sizing_experiment,
    run_shuffle_partition_sweep,
    run_skew_study,
    run_w6_broadcast_puzzle,
    run_w6_puzzle_heap_probe,
    run_w6_puzzle_probe,
    stage_parquet_inputs,
    verify_m2_manifest,
)


def _java_runtime_version() -> str:
    result = subprocess.run(
        ["java", "-version"],
        capture_output=True,
        text=True,
        check=False,
        timeout=10,
    )
    output = (result.stderr or result.stdout).strip().splitlines()
    if result.returncode != 0 or not output:
        raise RuntimeError(f"could not capture Java version (exit={result.returncode})")
    return output[0]


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, help="Path to large-seed42 dataset")
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--master", default="local[4]")
    parser.add_argument("--driver-memory", default="4g")
    parser.add_argument("--warmups", type=int, default=1)
    parser.add_argument("--repetitions", type=int, default=5)
    parser.add_argument("--shuffle-partitions", type=int, default=96)
    parser.add_argument("--salt-factor", type=int, default=16)
    parser.add_argument(
        "--experiments",
        nargs="+",
        default=["skew", "w6_puzzle", "cache", "shuffle_sweep", "file_sizing", "delta_zorder"],
        choices=["skew", "w6_puzzle", "cache", "shuffle_sweep", "file_sizing", "delta_zorder"],
    )
    parser.add_argument("--w6-cell", action="store_true", help="Run one AQE-on W6 puzzle cell")
    parser.add_argument(
        "--w6-heap-matrix",
        action="store_true",
        help="Run shuffle and broadcast cells with the same AQE settings for one driver heap",
    )
    parser.add_argument("--items-parquet", type=Path)
    parser.add_argument("--products-parquet", type=Path)
    parser.add_argument("--strategy", default="shuffle_aqe")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.w6_heap_matrix:
        if not args.items_parquet or not args.products_parquet:
            raise SystemExit("--items-parquet and --products-parquet are required with --w6-heap-matrix")
        run_w6_puzzle_heap_probe(
            items_parquet=args.items_parquet,
            products_parquet=args.products_parquet,
            output_dir=args.output_dir,
            driver_memory=args.driver_memory,
            master=args.master,
            warmups=args.warmups,
            repetitions=args.repetitions,
            shuffle_partitions=args.shuffle_partitions,
        )
        return 0
    if args.w6_cell:
        if not args.items_parquet or not args.products_parquet:
            raise SystemExit("--items-parquet and --products-parquet are required with --w6-cell")
        run_w6_puzzle_probe(
            items_parquet=args.items_parquet,
            products_parquet=args.products_parquet,
            output_dir=args.output_dir,
            driver_memory=args.driver_memory,
            strategy=args.strategy,
            master=args.master,
            warmups=args.warmups,
            repetitions=args.repetitions,
            shuffle_partitions=args.shuffle_partitions,
        )
        return 0

    if not args.data_dir:
        raise SystemExit("--data-dir is required")

    args.output_dir.mkdir(parents=True, exist_ok=True)
    receipt: dict[str, Any] = {
        "created_at_utc": datetime.now(timezone.utc).isoformat(),
        "dataset": verify_m2_manifest(args.data_dir),
        "runtime": {
            "master": args.master,
            "driver_memory": args.driver_memory,
            "java_version": _java_runtime_version(),
            "warmups": args.warmups,
            "repetitions": args.repetitions,
            "shuffle_partitions": args.shuffle_partitions,
            "docker_cpu_limit": os.environ.get("DATAFORGE_DOCKER_CPU_LIMIT"),
            "docker_memory_limit": os.environ.get("DATAFORGE_DOCKER_MEMORY_LIMIT"),
            "machine_type": os.environ.get("DATAFORGE_MACHINE_TYPE"),
            "delta_spark_version": importlib.metadata.version("delta-spark"),
        },
        "experiments": {},
    }

    stage_dir = args.output_dir / "staged_inputs"
    main_ev_dir = args.output_dir / "eventlogs"
    need_delta = "delta_zorder" in args.experiments

    spark = create_depth_spark(
        app_name="dataforge-m6-spark-depth",
        master=args.master,
        driver_memory=args.driver_memory,
        shuffle_partitions=args.shuffle_partitions,
        event_log_dir=main_ev_dir,
        enable_delta=need_delta,
    )
    try:
        receipt["runtime"]["spark_version"] = spark.version
        receipt["runtime"]["java_version"] = spark._jvm.java.lang.System.getProperty(
            "java.version"
        )
        receipt["runtime"]["application_id"] = spark.sparkContext.applicationId
        items_pq, prods_pq = stage_parquet_inputs(spark, args.data_dir, stage_dir)
        order_items = spark.read.parquet(str(items_pq))
        products = spark.read.parquet(str(prods_pq))

        if "skew" in args.experiments:
            receipt["experiments"]["skew_study"] = run_skew_study(
                spark,
                order_items,
                products,
                args.output_dir,
                warmups=args.warmups,
                repetitions=args.repetitions,
                shuffle_partitions=args.shuffle_partitions,
                salt_factor=args.salt_factor,
                event_log_dir=main_ev_dir,
            )
        if "cache" in args.experiments:
            receipt["experiments"]["cache_vs_no_cache"] = run_cache_experiment(
                spark,
                order_items,
                products,
                warmups=args.warmups,
                repetitions=args.repetitions,
                event_log_dir=main_ev_dir,
            )
        if "shuffle_sweep" in args.experiments:
            receipt["experiments"]["shuffle_partition_sweep"] = run_shuffle_partition_sweep(
                spark,
                order_items,
                products,
                warmups=args.warmups,
                repetitions=args.repetitions,
                event_log_dir=main_ev_dir,
            )
        if "file_sizing" in args.experiments:
            receipt["experiments"]["file_sizing_128mb"] = run_file_sizing_experiment(
                spark,
                order_items,
                args.output_dir / "scratch_files",
                warmups=args.warmups,
                repetitions=args.repetitions,
                event_log_dir=main_ev_dir,
            )
        if "delta_zorder" in args.experiments:
            receipt["experiments"]["delta_optimize_zorder"] = run_delta_zorder_experiment(
                spark,
                order_items,
                args.output_dir / "scratch_delta",
                warmups=args.warmups,
                repetitions=args.repetitions,
                event_log_dir=main_ev_dir,
            )
    finally:
        spark.stop()

    if "w6_puzzle" in args.experiments:
        receipt["experiments"]["w6_broadcast_puzzle"] = run_w6_broadcast_puzzle(
            items_parquet=items_pq,
            products_parquet=prods_pq,
            output_dir=args.output_dir / "w6_puzzle",
            master=args.master,
            warmups=args.warmups,
            repetitions=args.repetitions,
            shuffle_partitions=args.shuffle_partitions,
        )

    out_path = args.output_dir / "m6_spark_depth_receipt.json"
    out_path.write_text(json.dumps(receipt, indent=2, default=str) + "\n", encoding="utf-8")
    print(f"Wrote {out_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
