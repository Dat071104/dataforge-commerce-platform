#!/usr/bin/env python3
"""Single-shot availableNow Spark Structured Streaming runner for the cloud lakehouse."""

from __future__ import annotations

import argparse
import dataclasses
import json
import sys
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT / "src") not in sys.path:
    sys.path.insert(0, str(REPO_ROOT / "src"))

from dataforge.lakehouse.config import LakehouseConfig, LakehouseConfigError  # noqa: E402
from dataforge.lakehouse.stream import build_spark, run_once  # noqa: E402


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--bucket",
        default=None,
        help="Optional GCS bucket name override (defaults to DATAFORGE_LAKEHOUSE_BUCKET).",
    )
    parser.add_argument(
        "--max-offsets-per-trigger",
        type=int,
        default=None,
        help="Optional Kafka maxOffsetsPerTrigger override (positive integer).",
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="Run all streaming queries with availableNow=True and exit (default behavior).",
    )
    parser.add_argument(
        "--receipt",
        type=Path,
        default=None,
        help="Optional path to write the sorted JSON run receipt.",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    if args.max_offsets_per_trigger is not None and args.max_offsets_per_trigger <= 0:
        print("--max-offsets-per-trigger must be a positive integer", file=sys.stderr)
        return 2

    try:
        config = LakehouseConfig.from_env()
        overrides: dict[str, Any] = {}
        if args.bucket is not None:
            overrides["bucket"] = args.bucket.strip()
        if args.max_offsets_per_trigger is not None:
            overrides["max_offsets_per_trigger"] = args.max_offsets_per_trigger
        if overrides:
            config = dataclasses.replace(config, **overrides)
    except (LakehouseConfigError, ValueError) as exc:
        print(f"configuration error: {exc}", file=sys.stderr)
        return 2

    spark = build_spark(config)
    try:
        receipt = run_once(spark, config)
    finally:
        spark.stop()

    rendered = json.dumps(receipt, sort_keys=True)
    if args.receipt is not None:
        args.receipt.parent.mkdir(parents=True, exist_ok=True)
        args.receipt.write_text(json.dumps(receipt, sort_keys=True, indent=2) + "\n", encoding="utf-8")
    print(rendered)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
