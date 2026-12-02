from __future__ import annotations

import hashlib
from pathlib import Path
from unittest.mock import Mock, patch

import pytest

from scripts.m2_pg_scale import (
    _measure_state,
    _query_result_hash,
    median_min_max,
    parse_explain_json,
    result_sha256,
    timeout_record,
)


def test_result_timeout_never_satisfies_correctness_guard(tmp_path: Path) -> None:
    import psycopg

    connection = Mock()
    connection.cursor.return_value.__enter__ = Mock(side_effect=psycopg.errors.QueryCanceled)
    connection.cursor.return_value.__exit__ = Mock(return_value=False)
    assert _query_result_hash(connection, "q01", "SELECT 1") == (None, 0, True)
    with patch("scripts.m2_pg_scale._query_result_hash", return_value=(None, 0, True)):
        with pytest.raises(ValueError, match="correctness UNVERIFIED"):
            _measure_state(connection, "V1", {"q01": "SELECT 1"}, 0, 5, tmp_path, {"q01": None})
    import json

    receipt = json.loads((tmp_path / "V1/q01_result_timeout.json").read_text())
    assert receipt["result_sha256"] is None
    assert receipt["result_timeout"] is True


def test_censored_sample_has_no_exact_median(tmp_path: Path) -> None:
    from scripts.m2_pg_scale import exact_speedup

    timeout = {"timed_out": True, "execution_time_ms": None,
               "planning_time_ms": None, "shared_hit_blocks": None, "shared_read_blocks": None}
    with patch("scripts.m2_pg_scale._query_result_hash", return_value=("a" * 64, 1, False)), \
         patch("scripts.m2_pg_scale._explain_once", return_value=timeout):
        result = _measure_state(Mock(), "V0", {"q01": "SELECT 1"}, 0, 5, tmp_path, None)
    query = result["queries"]["q01"]
    assert query["execution_time_ms"] is None
    assert query["timeout_count"] == 5
    assert ">900 s" in query["execution_time_display"]
    assert exact_speedup(None, 12.0) is None
    assert exact_speedup(12.0, None) is None
    assert exact_speedup(12.0, 3.0) == 4.0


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
        "partitions_planned": ["fct_order_item_2024_01", "fct_order_item_2024_02"],
        "partitions_executed": [],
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


def test_interruption_preserves_only_completed_query_checkpoint(tmp_path: Path) -> None:
    import json

    record = {
        "timed_out": False, "execution_time_ms": 10.0, "planning_time_ms": 1.0,
        "shared_hit_blocks": 2, "shared_read_blocks": 0,
        "top_plan_node_types": ["Result"], "partitions_scanned": [],
    }
    with patch("scripts.m2_pg_scale._query_result_hash", side_effect=[("abc", 1, False), KeyboardInterrupt]), patch(
        "scripts.m2_pg_scale._explain_once", return_value=record
    ):
        with pytest.raises(KeyboardInterrupt):
            _measure_state(Mock(), "V0", {"q01": "SELECT 1", "q02": "SELECT 2"}, 2, 5, tmp_path, None)
    saved = json.loads((tmp_path / "V0/state_checkpoint.json").read_text())
    assert saved["status"] == "INCOMPLETE"
    assert set(saved["queries"]) == {"q01"}
    assert saved["queries"]["q01"]["result_sha256"] == "abc"
    assert len(saved["queries"]["q01"]["runs"]) == 5
    assert not (tmp_path / "V0/state_final.json").exists()


def test_subset_matrix_requires_baseline_and_skips_unrequested_variants(tmp_path: Path) -> None:
    import json

    from scripts.m2_pg_scale import ANALYSIS_DIR, run_matrix, validate_states

    for invalid in [("V4",), ("V0", "V0"), ("V0", "V5"), ()]:
        with pytest.raises(ValueError, match="include V0"):
            validate_states(invalid)
    manifest = tmp_path / "source"
    manifest.mkdir()
    (manifest / "_MANIFEST.json").write_text(json.dumps({"manifest_sha256": "fixed", "total_lines": 20_000_000}))
    names = [p.stem for p in sorted(ANALYSIS_DIR.glob("q*.sql"))]
    state_result = {"queries": {q: {"execution_time_ms": {"median": 1.0}} for q in names},
                    "result_hashes": {q: "same" for q in names}}
    connection = Mock()
    connection.__enter__ = Mock(return_value=connection)
    connection.__exit__ = Mock(return_value=False)
    connection.cursor.return_value.__enter__ = Mock(return_value=Mock())
    connection.cursor.return_value.__exit__ = Mock(return_value=False)
    with patch("psycopg.connect", return_value=connection), patch(
        "scripts.m2_pg_scale._explain_once", return_value={"execution_time_ms": 1.0}
    ), patch("scripts.m2_pg_scale._measure_state", return_value=state_result), patch(
        "scripts.m2_pg_scale._relation_sizes", return_value={}
    ), patch("scripts.m2_pg_scale._run_variant_index", return_value=state_result) as variant, patch(
        "scripts.m2_pg_scale._setup_partitioned_copy", side_effect=AssertionError("V4 must not execute")
    ), patch("scripts.m2_pg_scale._index_constraint_inventory", return_value={}), patch("scripts.m2_pg_scale.inspect_server", return_value={}):
        result = run_matrix("m2_scale", manifest, tmp_path / "plans", ("V2", "V0"))
    assert result["method"]["projected_matrix_seconds"] == 0.1
    assert result["selected_states"] == ["V0", "V2"]
    assert set(result["states"]) == {"V0", "V2"}
    assert variant.call_count == 1
    assert variant.call_args.args[1] == "V2"


def test_q10b_empty_result_fails_closed(tmp_path: Path) -> None:
    with patch("scripts.m2_pg_scale._query_result_hash", return_value=("empty", 0, False)):
        with pytest.raises(ValueError, match="q10b must return nonempty"):
            _measure_state(Mock(), "V0", {"q10b_v2_window": "SELECT 1 WHERE false"}, 2, 5, tmp_path, None)
    assert not (tmp_path / "V0/state_checkpoint.json").exists()


def test_q10b_uses_v2_window_without_modifying_legacy_sql() -> None:
    from scripts.m2_pg_scale import ANALYSIS_DIR, PERFORMANCE_DIR, _query_sql

    legacy = _query_sql(ANALYSIS_DIR / "q10_explain_performance.sql")
    supplement = _query_sql(PERFORMANCE_DIR / "q10b_v2_window.sql")
    assert "20220101 AND 20220131" in legacy
    assert "20241101 AND 20241130" in supplement
    assert supplement[supplement.index("SELECT "):].replace("20241101 AND 20241130", "20220101 AND 20220131") == legacy[legacy.index("SELECT "): ]


def test_runtime_pruning_excludes_never_executed_and_sums_nested_append() -> None:
    parsed = parse_explain_json({"Execution Time": 1, "Planning Time": 0.1, "Plan": {
        "Node Type": "Gather", "Plans": [{"Node Type": "Append", "Subplans Removed": 23,
        "Plans": [{"Node Type": "Seq Scan", "Relation Name": "fct_order_item_2024_11", "Actual Loops": 3},
                  {"Node Type": "Seq Scan", "Relation Name": "fct_order_item_2024_12", "Actual Loops": 0},
                  {"Node Type": "Append", "Subplans Removed": 2}]}]}})
    assert parsed["partitions_planned"] == ["fct_order_item_2024_11", "fct_order_item_2024_12"]
    assert parsed["partitions_executed"] == ["fct_order_item_2024_11"]
    assert parsed["subplans_removed"] == 25
