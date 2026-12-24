#!/usr/bin/env python3
"""CLI entry point for writing the synthetic Delta-on-GCS spike tables from the VM."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--step", choices=("initial", "evolve"), required=True)
    parser.add_argument("--row-count", type=int, default=120_000)
    parser.add_argument("--new-rows", type=int, default=1_000)
    parser.add_argument("--type-probe-customers", type=int, default=50)
    parser.add_argument("--output", type=Path, default=None)
    return parser.parse_args()


def main() -> int:
    args = _parse_args()
    src = Path(__file__).resolve().parents[1] / "src"
    if str(src) not in sys.path:
        sys.path.insert(0, str(src))

    from dataforge.lakehouse.config import LakehouseConfig, LakehouseConfigError
    from dataforge.lakehouse.gcs_writer import (
        create_spark_session,
        evolve_add_loyalty_tier,
        write_orders_delta,
        write_type_probe_delta,
    )

    try:
        config = LakehouseConfig.from_env()
    except LakehouseConfigError as exc:
        print(f"configuration error: {exc}", file=sys.stderr)
        return 2

    spark = create_spark_session(config)
    try:
        receipt: dict[str, Any] = {"step": args.step, "spark_version": str(spark.version)}
        if args.step == "initial":
            receipt["orders"] = write_orders_delta(spark, config, row_count=args.row_count)
            receipt["type_probe"] = write_type_probe_delta(
                spark, config, customer_count=args.type_probe_customers
            )
        else:
            receipt["orders"] = evolve_add_loyalty_tier(
                spark,
                config,
                existing_rows=args.row_count,
                new_rows=args.new_rows,
            )
    finally:
        spark.stop()

    payload = json.dumps(receipt, sort_keys=True, separators=(",", ":"))
    if args.output is not None:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(payload + "\n", encoding="utf-8")
    print(payload)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
