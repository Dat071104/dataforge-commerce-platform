from __future__ import annotations

import json
from pathlib import Path

import pytest

from labs.streaming_cdc.latency_cadence import (
    DEFAULT_EVIDENCE_DIR,
    commit_cadence,
    summarize_evidence,
)


def _sample(source_ms: int, visible_ms: int) -> dict:
    return {"source_commit_ts_ms": source_ms, "visible_at_ms": visible_ms}


def test_commit_cadence_uses_distinct_commit_times_inside_the_window():
    samples = [
        _sample(0, 1_000),  # before the window: excluded
        _sample(10_000, 31_000),
        _sample(11_000, 31_000),  # same micro-batch: one commit
        _sample(20_000, 53_500),
        _sample(30_000, 82_000),
        _sample(100_000, 200_000),  # after the window: excluded
    ]

    result = commit_cadence(samples, start_ms=10_000, end_ms=100_000)

    assert result == {
        "distinct_commit_count": 3,
        "commit_gap_seconds": {"min": 22.5, "median": 25.5, "max": 28.5},
    }


def test_commit_cadence_needs_two_commits_and_a_valid_window():
    with pytest.raises(ValueError, match="at least two"):
        commit_cadence([_sample(10, 20), _sample(11, 20)], start_ms=0, end_ms=100)
    with pytest.raises(ValueError, match="after its start"):
        commit_cadence([], start_ms=5, end_ms=5)


def test_retained_cadence_receipt_reproduces_from_the_raw_samples():
    recomputed = summarize_evidence()
    stored = json.loads((DEFAULT_EVIDENCE_DIR / "m72_commit_cadence.json").read_text("utf-8"))

    assert recomputed == stored
    by_run = {run["run_id"]: run for run in recomputed["runs"]}
    selected = by_run["m72-selected-25-r1"]
    assert selected["configured_trigger"] == "1 second"
    assert selected["distinct_commit_count"] == 14
    assert selected["commit_gap_seconds"] == {"min": 20.698, "median": 22.422, "max": 28.458}
    assert selected["total_offset_lag"] == {"p50": 912.0, "p95": 1260.0, "max": 1752}
    # A configured 1-second trigger did not produce one commit per second in any run.
    assert all(run["commit_gap_seconds"]["min"] > 10 for run in recomputed["runs"])


def test_evidence_dir_without_receipts_is_rejected(tmp_path: Path):
    with pytest.raises(ValueError, match="no M7.2 run receipts"):
        summarize_evidence(tmp_path)
