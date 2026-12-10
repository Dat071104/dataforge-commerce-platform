"""Offline recomputation of Delta commit cadence from retained M7.2 latency samples.

Every row of a micro-batch shares one Delta commit timestamp (`visible_at_ms`), so the
distinct values among the measured rows are the observed commit times and their
adjacent gaps are the observed commit cadence. The helper reads only retained
receipts; it starts no stream and makes no new measurement.
"""

from __future__ import annotations

import argparse
import gzip
import json
import statistics
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_EVIDENCE_DIR = REPO_ROOT / "docs" / "evidence" / "m7"
RECEIPT_GLOB = "m72-*-r[0-9]*.json"


def commit_cadence(
    samples: Iterable[Mapping[str, Any]], *, start_ms: int, end_ms: int
) -> dict[str, Any]:
    """Return distinct commit count and adjacent commit gaps for samples in the window.

    The window is on `source_commit_ts_ms`, matching how the latency percentiles select
    their samples, so the cadence describes the same rows the percentiles describe.
    """
    if end_ms <= start_ms:
        raise ValueError("measurement end must be after its start")
    commits = sorted(
        {
            int(sample["visible_at_ms"])
            for sample in samples
            if start_ms <= int(sample["source_commit_ts_ms"]) < end_ms
        }
    )
    if len(commits) < 2:
        raise ValueError("at least two distinct Delta commit timestamps are required")
    gaps = [(later - earlier) / 1000 for earlier, later in zip(commits, commits[1:], strict=False)]
    return {
        "distinct_commit_count": len(commits),
        "commit_gap_seconds": {
            "min": round(min(gaps), 3),
            "median": round(statistics.median(gaps), 3),
            "max": round(max(gaps), 3),
        },
    }


def _read_samples(path: Path) -> list[dict[str, Any]]:
    with gzip.open(path, "rt", encoding="utf-8") as handle:
        return [json.loads(line) for line in handle if line.strip()]


def summarize_run(receipt_path: Path, *, repo_root: Path = REPO_ROOT) -> dict[str, Any]:
    receipt = json.loads(receipt_path.read_text(encoding="utf-8"))
    window = receipt["measurement_window_utc_ms"]
    samples = _read_samples(repo_root / receipt["raw_samples"])
    lag = receipt["consumer_lag"]["total_offset_lag"]
    settings = receipt["stream_settings"]
    cadence = commit_cadence(
        samples, start_ms=window["start_inclusive"], end_ms=window["end_exclusive"]
    )
    return {
        "run_id": receipt["run_id"],
        "configured_trigger": settings["trigger_interval"],
        "max_offsets_per_trigger": settings["max_offsets_per_trigger"],
        "topic_partition_count": receipt["topic_partition_count"],
        "observed_source_events_per_second": receipt["latency"]["source_events_per_second"],
        "measured_sample_count": receipt["latency"]["sample_count"],
        **cadence,
        "total_offset_lag": {
            "p50": lag["p50"],
            "p95": lag["p95"],
            "max": lag["max"],
        },
    }


def summarize_evidence(evidence_dir: Path = DEFAULT_EVIDENCE_DIR) -> dict[str, Any]:
    receipts = sorted(
        path
        for path in evidence_dir.glob(RECEIPT_GLOB)
        if "-lag" not in path.name and "incomplete" not in path.name
    )
    if not receipts:
        raise ValueError(f"no M7.2 run receipts found in {evidence_dir}")
    return {
        "schema_version": 1,
        "method": (
            "distinct Delta commit timestamps (visible_at_ms) among the measured samples "
            "and the gaps between adjacent commits; recomputed offline from retained raw samples"
        ),
        "runs": [summarize_run(path) for path in receipts],
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--evidence-dir", type=Path, default=DEFAULT_EVIDENCE_DIR)
    parser.add_argument("--out", type=Path)
    args = parser.parse_args(argv)
    summary = summarize_evidence(args.evidence_dir)
    text = json.dumps(summary, sort_keys=True, indent=2) + "\n"
    if args.out is not None:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(text, encoding="utf-8", newline="\n")
    else:
        print(text, end="")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
