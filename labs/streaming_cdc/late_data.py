"""Deterministic event-time watermark sweep for the Week 8 CDC lab."""

from __future__ import annotations

import argparse
import json
import re
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

DEFAULT_WATERMARKS = ("0 minutes", "2 minutes", "10 minutes", "30 minutes")
LATE_AGES_MINUTES = (1, 5, 20)
_DURATION = re.compile(r"^\s*(\d+)\s+minutes?\s*$", re.IGNORECASE)


def deterministic_late_fixture() -> list[dict[str, Any]]:
    """Return one event-time anchor followed by unique events aged 1, 5 and 20 min."""
    anchor = datetime(2026, 12, 1, 12, 0, tzinfo=UTC)
    events = [
        {
            "order_id": "watermark-anchor",
            "source_lsn": 1,
            "transaction_order": 1,
            "event_time": anchor.isoformat(),
        }
    ]
    for index, age in enumerate(LATE_AGES_MINUTES, start=1):
        events.append(
            {
                "order_id": f"watermark-late-{age}m",
                "source_lsn": index + 1,
                "transaction_order": 1,
                "event_time": (anchor - timedelta(minutes=age)).isoformat(),
            }
        )
    return events


def expected_fixture_counts(watermark: str) -> dict[str, int]:
    """Calculate fixture expectations for comparison with Spark's measured output."""
    match = _DURATION.fullmatch(watermark)
    if not match:
        raise ValueError("watermark fixture expectation requires an integer-minute duration")
    minutes = int(match.group(1))
    kept_late = sum(age <= minutes for age in LATE_AGES_MINUTES)
    return {"input_rows": 1 + len(LATE_AGES_MINUTES), "expected_rows_kept": 1 + kept_late}


def _run_watermark_case(spark: Any, work_dir: Path, watermark: str) -> dict[str, Any]:
    from pyspark.sql.types import LongType, StringType, StructField, StructType, TimestampType

    from labs.streaming_cdc.windows import deduplicate_cdc_events

    schema = StructType(
        [
            StructField("order_id", StringType(), False),
            StructField("source_lsn", LongType(), False),
            StructField("transaction_order", LongType(), False),
            StructField("event_time", TimestampType(), False),
        ]
    )
    case_id = watermark.replace(" ", "_")
    case_dir = work_dir / case_id
    if case_dir.exists():
        raise FileExistsError(f"refusing to reuse watermark-sweep state: {case_dir}")
    input_dir = case_dir / "input"
    checkpoint = case_dir / "checkpoint"
    input_dir.mkdir(parents=True, exist_ok=True)
    accepted: list[dict[str, Any]] = []
    progress: list[dict[str, Any]] = []

    source = spark.readStream.schema(schema).option("maxFilesPerTrigger", 1).json(str(input_dir))
    watermarked = deduplicate_cdc_events(source, watermark_duration=watermark)
    query = (
        watermarked.writeStream.queryName(f"watermark_sweep_{case_id}")
        .outputMode("append")
        .option("checkpointLocation", str(checkpoint))
        .foreachBatch(
            lambda batch, _batch_id: accepted.extend(
                row.asDict(recursive=True) for row in batch.collect()
            )
        )
        .trigger(processingTime="100 milliseconds")
        .start()
    )
    try:
        for index, event in enumerate(deterministic_late_fixture()):
            event_path = input_dir / f"event_{index:02d}.json"
            event_path.write_text(json.dumps(event, sort_keys=True) + "\n", encoding="utf-8")
            query.processAllAvailable()
            latest = query.lastProgress
            if latest:
                progress.append(latest)
    finally:
        query.stop()

    dropped_by_watermark = sum(
        int(operator.get("numRowsDroppedByWatermark", 0))
        for item in progress
        for operator in item.get("stateOperators", [])
    )
    input_rows = len(deterministic_late_fixture())
    rows_kept = len(accepted)
    return {
        "watermark": watermark,
        "input_rows": input_rows,
        "rows_kept": rows_kept,
        "rows_dropped": input_rows - rows_kept,
        "expected_rows_kept": expected_fixture_counts(watermark)["expected_rows_kept"],
        "state_operator_rows_dropped_by_watermark": dropped_by_watermark,
        "accepted_order_ids": sorted(row["order_id"] for row in accepted),
        "progress": progress,
    }


def run_watermark_sweep(
    *,
    work_dir: Path,
    output_path: Path,
    watermarks: tuple[str, ...] = DEFAULT_WATERMARKS,
    spark: Any | None = None,
) -> dict[str, Any]:
    """Run each watermark in a fresh checkpoint against the same deterministic fixture."""
    owns_spark = spark is None
    if spark is None:
        from pyspark.sql import SparkSession

        spark = (
            SparkSession.builder.appName("dataforge-m72-watermark-sweep")
            .master("local[2]")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.ui.enabled", "false")
            .getOrCreate()
        )
    results = []
    try:
        for watermark in watermarks:
            results.append(_run_watermark_case(spark, work_dir, watermark))
    finally:
        if owns_spark:
            spark.stop()
    receipt = {
        "schema_version": 1,
        "fixture": deterministic_late_fixture(),
        "fixture_description": "one event-time anchor followed by unique events aged 1, 5, and 20 minutes",
        "results": results,
        "historical_note": "Week 8 T5's two dropped rows are specific to its own fixture.",
    }
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(json.dumps(receipt, sort_keys=True, indent=2) + "\n", encoding="utf-8")
    return receipt


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--work-dir", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--watermarks", nargs="+", default=list(DEFAULT_WATERMARKS))
    args = parser.parse_args(argv)
    receipt = run_watermark_sweep(
        work_dir=args.work_dir,
        output_path=args.output,
        watermarks=tuple(args.watermarks),
    )
    print(json.dumps(receipt, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
