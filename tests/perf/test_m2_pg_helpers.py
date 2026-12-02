from __future__ import annotations

import hashlib

import pytest

from scripts.m2_pg_scale import (
    median_min_max,
    parse_explain_json,
    result_sha256,
    timeout_record,
)


def test_median_and_min_max_include_spread() -> None:
    assert median_min_max([9, 1, 5, 3]) == {"median": 4.0, "min": 1.0, "max": 9.0}
    assert median_min_max([4]) == {"median": 4.0, "min": 4.0, "max": 4.0}
    with pytest.raises(ValueError, match="at least one"):
        median_min_max([])


def test_explain_json_parser_extracts_timing_buffers_and_partitions() -> None:
    raw = [{
        "Planning Time": 1.25,
        "Execution Time": 9.5,
        "Plan": {
            "Node Type": "Append",
            "Shared Hit Blocks": 40,
            "Shared Read Blocks": 3,
            "Subplans Removed": 20,
            "Plans": [
                {"Node Type": "Seq Scan", "Relation Name": "fct_order_item_2024_01"},
                {"Node Type": "Index Scan", "Relation Name": "fct_order_item_2024_02"},
            ],
        },
    }]
    parsed = parse_explain_json(raw)
    assert parsed == {
        "execution_time_ms": 9.5,
        "planning_time_ms": 1.25,
        "top_plan_node_types": ["Append", "Seq Scan", "Index Scan"],
        "shared_hit_blocks": 40,
        "shared_read_blocks": 3,
        "partitions_scanned": ["fct_order_item_2024_01", "fct_order_item_2024_02"],
        "subplans_removed": 20,
    }
    with pytest.raises(ValueError, match="missing its Plan"):
        parse_explain_json([{"Execution Time": 2.0}])


def test_result_hash_is_order_independent_and_duplicate_sensitive() -> None:
    rows = [(1, "a"), (2, "b"), (2, "b")]
    assert result_sha256(rows) == result_sha256(list(reversed(rows)))
    assert result_sha256(rows) != result_sha256(rows[:-1])
    assert result_sha256([]) == hashlib.sha256(b"").hexdigest()


def test_timeout_is_recorded_above_nine_hundred_seconds() -> None:
    assert timeout_record("q01", "V0") == {
        "query": "q01",
        "state": "V0",
        "timed_out": True,
        "execution_time_seconds": ">900 s",
        "timeout_seconds": 900,
    }
    with pytest.raises(ValueError, match="positive"):
        timeout_record("q01", "V0", timeout_seconds=0)
