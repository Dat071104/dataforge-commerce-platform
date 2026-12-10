"""Run only the additional M6.1 fix1 cells after the VM fixture gate passes."""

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
    run_skew_study,
    run_w6_broadcast_puzzle,
    stage_parquet_inputs,
    verify_m2_manifest,
)
from .skew import SKEW_STRATEGIES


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


def _runtime(*, master: str, driver_memory: str, warmups: int, repetitions: int, partitions: int) -> dict[str, Any]:
    return {
        "master": master,
        "driver_memory": driver_memory,
        "warmups": warmups,
        "repetitions": repetitions,
        "shuffle_partitions": partitions,
        "java_version": _java_runtime_version(),
        "delta_spark_version": importlib.metadata.version("delta-spark"),
        "docker_cpu_limit": os.environ.get("DATAFORGE_DOCKER_CPU_LIMIT"),
        "docker_memory_limit": os.environ.get("DATAFORGE_DOCKER_MEMORY_LIMIT"),
        "machine_type": os.environ.get("DATAFORGE_MACHINE_TYPE"),
    }


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--master", default="local[4]")
    parser.add_argument("--driver-memory", default="4g")
    parser.add_argument("--warmups", type=int, default=1)
    parser.add_argument("--repetitions", type=int, default=5)
    parser.add_argument("--shuffle-partitions", type=int, default=96)
    parser.add_argument("--salt-factor", type=int, default=16)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.warmups != 1 or args.repetitions != 5:
        raise SystemExit("M6.1 fix1 protocol requires one warm-up and five timed repetitions")
    args.output_dir.mkdir(parents=True, exist_ok=True)
    dataset = verify_m2_manifest(args.data_dir)
    event_dir = args.output_dir / "eventlogs"
    staging_spark = create_depth_spark(
        app_name="dataforge-m6-fix1-input-staging",
        master=args.master,
        driver_memory=args.driver_memory,
        shuffle_partitions=args.shuffle_partitions,
        event_log_dir=event_dir,
        ui_port=0,
    )
    try:
        staged_items, staged_products = stage_parquet_inputs(
            staging_spark,
            args.data_dir,
            args.output_dir / "fix1_staged_inputs",
        )
    finally:
        staging_spark.stop()

    spark = None
    try:
        # The staging context is closed before the measured study session so
        # the History Server can select the benchmark application by name.
        spark = create_depth_spark(
            app_name="dataforge-m6-spark-depth",
            master=args.master,
            driver_memory=args.driver_memory,
            shuffle_partitions=args.shuffle_partitions,
            event_log_dir=event_dir,
            ui_port=0,
        )
        application_id = spark.sparkContext.applicationId
        order_items = spark.read.parquet(str(staged_items))
        products = spark.read.parquet(str(staged_products))
        skew = run_skew_study(
            spark,
            order_items,
            products,
            args.output_dir / "fix1_skew_study",
            warmups=args.warmups,
            repetitions=args.repetitions,
            shuffle_partitions=args.shuffle_partitions,
            salt_factor=args.salt_factor,
            event_log_dir=event_dir,
        )
        cache = run_cache_experiment(
            spark,
            order_items,
            products,
            warmups=args.warmups,
            repetitions=args.repetitions,
            event_log_dir=event_dir,
        )
    finally:
        if spark is not None:
            spark.stop()

    w6 = run_w6_broadcast_puzzle(
        items_parquet=staged_items,
        products_parquet=staged_products,
        output_dir=args.output_dir / "w6_puzzle",
        master=args.master,
        warmups=args.warmups,
        repetitions=args.repetitions,
        shuffle_partitions=args.shuffle_partitions,
    )
    receipt = {
        "created_at_utc": datetime.now(timezone.utc).isoformat(),
        "dataset": dataset,
        "runtime": _runtime(
            master=args.master,
            driver_memory=args.driver_memory,
            warmups=args.warmups,
            repetitions=args.repetitions,
            partitions=args.shuffle_partitions,
        ),
        "protocol": {
            "fixture_gate_passed_before_generation": True,
            "manifest_verified_before_staging": True,
            "staged_inputs_rebuilt": True,
            "skew_strategies": list(SKEW_STRATEGIES),
            "skew_warmups": args.warmups,
            "skew_repetitions": args.repetitions,
            "w6_aqe_settings_same_for_both_joins": True,
            "w6_warmups": args.warmups,
            "w6_repetitions": args.repetitions,
        },
        "skew_study": skew,
        "cache_comparison": cache,
        "w6_broadcast_puzzle": w6,
    }
    receipt["runtime"]["application_id"] = application_id
    output = args.output_dir / "fix1_cells.json"
    output.write_text(json.dumps(receipt, indent=2, default=str) + "\n", encoding="utf-8")
    print(json.dumps({"output": str(output), "dataset": dataset, "runtime": receipt["runtime"]}, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
