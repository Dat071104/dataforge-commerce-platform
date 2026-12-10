from __future__ import annotations

import pytest

from labs.streaming_cdc.late_data import (
    DEFAULT_WATERMARKS,
    deterministic_late_fixture,
    expected_fixture_counts,
)
from labs.streaming_cdc.latency import (
    calculate_consumer_lag,
    normalize_trigger_interval,
    parse_spark_end_offsets,
    percentile_nearest_rank,
    summarize_lag_samples,
    summarize_latency_samples,
)


def test_nearest_rank_percentiles_and_latency_window_are_deterministic():
    samples = [
        {"source_commit_ts_ms": 1_000, "visible_at_ms": 1_010},
        {"source_commit_ts_ms": 2_000, "visible_at_ms": 2_020},
        {"source_commit_ts_ms": 3_000, "visible_at_ms": 3_030},
        {"source_commit_ts_ms": 4_000, "visible_at_ms": 4_040},
        {"source_commit_ts_ms": 5_000, "visible_at_ms": 5_050},
    ]
    result = summarize_latency_samples(samples, start_ms=2_000, end_ms=5_000)

    assert result == {
        "sample_count": 3,
        "source_events_per_second": 1.0,
        "latency_ms": {
            "p50": 30.0,
            "p95": 40.0,
            "p99": 40.0,
            "max": 40.0,
            "method": "nearest-rank",
        },
    }
    assert percentile_nearest_rank([5, 1, 3], 0.5) == 3.0


def test_compact_trigger_tokens_expand_to_spark_intervals():
    assert normalize_trigger_interval("1s") == "1 second"
    assert normalize_trigger_interval("3s") == "3 seconds"
    with pytest.raises(ValueError, match="trigger interval"):
        normalize_trigger_interval("garbage")


def test_latency_summary_rejects_empty_or_negative_samples():
    with pytest.raises(ValueError, match="no latency samples"):
        summarize_latency_samples([], start_ms=1, end_ms=2)
    with pytest.raises(ValueError, match="precedes"):
        summarize_latency_samples(
            [{"source_commit_ts_ms": 1, "visible_at_ms": 0}], start_ms=0, end_ms=2
        )


def test_consumer_lag_compares_each_partition_to_spark_end_offsets():
    progress = {
        "sources": [
            {"endOffset": {"dataforge.dataforge_operational.orders": {"0": 99, "1": 40, "2": 12}}}
        ]
    }

    assert parse_spark_end_offsets(progress, "dataforge.dataforge_operational.orders") == {
        0: 99,
        1: 40,
        2: 12,
    }
    assert calculate_consumer_lag(
        progress,
        topic="dataforge.dataforge_operational.orders",
        broker_end_offsets={0: 105, 1: 40, 2: 15},
    ) == {0: 6, 1: 0, 2: 3}
    assert summarize_lag_samples(
        [
            {"partition_lag": {0: 6, 1: 0, 2: 3}},
            {"partition_lag": {0: 1, 1: 0, 2: 0}},
        ]
    ) == {
        "sample_count": 2,
        "total_offset_lag": {"p50": 1.0, "p95": 9.0, "max": 9},
    }


def test_consumer_lag_parses_json_encoded_spark_offsets():
    progress = {
        "sources": [
            {
                "endOffset": '{"dataforge.dataforge_operational.orders":{"0":23}}',
            }
        ]
    }
    assert parse_spark_end_offsets(progress, "dataforge.dataforge_operational.orders") == {0: 23}


def test_late_fixture_is_deterministic_and_distinguishes_watermarks():
    assert DEFAULT_WATERMARKS == ("0 minutes", "2 minutes", "10 minutes", "30 minutes")
    assert [event["order_id"] for event in deterministic_late_fixture()] == [
        "watermark-anchor",
        "watermark-late-1m",
        "watermark-late-5m",
        "watermark-late-20m",
    ]
    assert [
        expected_fixture_counts(value)["expected_rows_kept"] for value in DEFAULT_WATERMARKS
    ] == [
        1,
        2,
        3,
        4,
    ]
