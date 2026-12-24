"""Offline unit tests for the lakehouse scale benchmark harness."""

from __future__ import annotations

import importlib.util
import subprocess
import sys
from pathlib import Path
from types import ModuleType

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
SCRIPT_PATH = REPO_ROOT / "scripts" / "lakehouse_scale_benchmark.py"


def _load_benchmark_module() -> ModuleType:
    spec = importlib.util.spec_from_file_location("lakehouse_scale_benchmark", SCRIPT_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


BENCH = _load_benchmark_module()


def test_percentile_nearest_rank_known_distributions() -> None:
    sample_100 = [float(value) for value in range(1, 101)]
    assert BENCH.percentile_nearest_rank(sample_100, 0.50) == 50.0
    assert BENCH.percentile_nearest_rank(sample_100, 0.95) == 95.0
    assert BENCH.percentile_nearest_rank(sample_100, 0.99) == 99.0

    unsorted_five = [50.0, 10.0, 40.0, 20.0, 30.0]
    assert BENCH.percentile_nearest_rank(unsorted_five, 0.50) == 30.0
    assert BENCH.percentile_nearest_rank(unsorted_five, 0.95) == 50.0
    assert BENCH.percentile_nearest_rank(unsorted_five, 0.99) == 50.0
    assert BENCH.percentile_nearest_rank([42.5], 0.99) == 42.5


@pytest.mark.parametrize(
    ("values", "percentile"),
    [
        ([], 0.50),
        ([1.0, 2.0], 0.0),
        ([1.0, 2.0], -0.1),
        ([1.0, 2.0], 1.01),
    ],
)
def test_percentile_nearest_rank_rejects_invalid_inputs(
    values: list[float], percentile: float
) -> None:
    with pytest.raises(ValueError):
        BENCH.percentile_nearest_rank(values, percentile)


def test_summarize_commit_to_visible_ms_and_fallback_latency_computation() -> None:
    source_ts = {
        "ord-1": 1_000,
        "ord-2": 2_000,
        "ord-3": None,
        "ord-4": 4_000,
        "ord-5": 5_200,  # tiny clock skew ahead of visible_ts_ms -> clamped to 0
    }
    commit_fallback = {"ord-3": 3_000}
    latencies, skew_count = BENCH.compute_commit_to_visible_latencies(
        source_ts,
        visible_ts_ms=5_000,
        commit_ts_by_order=commit_fallback,
    )

    assert skew_count == 1
    assert sorted(latencies) == [0.0, 1_000.0, 2_000.0, 3_000.0, 4_000.0]

    summary = BENCH.summarize_commit_to_visible_ms(latencies)
    assert summary["sample_count"] == 5
    assert summary["min"] == 0.0
    assert summary["p50"] == 2_000.0
    assert summary["p95"] == 4_000.0
    assert summary["p99"] == 4_000.0
    assert summary["max"] == 4_000.0
    assert summary["mean"] == 2_000.0
    assert summary["method"] == "nearest-rank"


def test_summarize_commit_to_visible_ms_rejects_empty_and_negative() -> None:
    with pytest.raises(ValueError):
        BENCH.summarize_commit_to_visible_ms([])
    with pytest.raises(ValueError):
        BENCH.summarize_commit_to_visible_ms([10.0, -1.0])


def test_compute_file_compaction_delta() -> None:
    delta = BENCH.compute_file_compaction_delta(
        files_before=40,
        size_bytes_before=400_000,
        files_after=4,
        size_bytes_after=360_000,
    )
    assert delta["files_before"] == 40
    assert delta["files_after"] == 4
    assert delta["size_bytes_before"] == 400_000
    assert delta["size_bytes_after"] == 360_000
    assert delta["file_reduction_pct"] == 90.0
    assert delta["avg_file_size_bytes_before"] == 10_000.0
    assert delta["avg_file_size_bytes_after"] == 90_000.0

    empty_delta = BENCH.compute_file_compaction_delta(
        files_before=0,
        size_bytes_before=0,
        files_after=0,
        size_bytes_after=0,
    )
    assert empty_delta["file_reduction_pct"] == 0.0


def test_select_batch_size_auto_batches_high_throughput() -> None:
    assert BENCH.select_batch_size(10.0) == 1
    assert BENCH.select_batch_size(49.9) == 1
    assert BENCH.select_batch_size(50.0) == 5
    assert BENCH.select_batch_size(100.0) == 10
    assert BENCH.select_batch_size(1000.0) == 50
    assert BENCH.select_batch_size(10.0, explicit_batch_size=8) == 8

    with pytest.raises(ValueError):
        BENCH.select_batch_size(0.0)
    with pytest.raises(ValueError):
        BENCH.select_batch_size(10.0, explicit_batch_size=0)


def test_estimate_unit_economics_continuous_vs_available_now() -> None:
    continuous = BENCH.estimate_unit_economics(
        vm_hourly_usd=0.134,
        achieved_eps=100.0,
        drain_duty_cycle_fraction=1.0,
        gcs_gb_per_day=30.0,
        bq_scan_tb_per_day=0.01,
    )
    # 24 * 0.134 = 3.216; GCS: (30 * 0.020) / 30 = 0.02; BQ: 0.01 * 6.25 = 0.0625
    # Total = 3.2985/day; events/day = 8,640,000 -> 3.2985 / 8.64 = 0.381771 $/1M
    assert continuous["vm_hours_per_day"] == pytest.approx(24.0)
    assert continuous["events_per_day"] == pytest.approx(8_640_000.0)
    assert continuous["compute_cost_per_day_usd"] == pytest.approx(3.216, abs=1e-6)
    assert continuous["gcs_cost_per_day_usd"] == pytest.approx(0.02, abs=1e-6)
    assert continuous["bq_cost_per_day_usd"] == pytest.approx(0.0625, abs=1e-6)
    assert continuous["cost_per_day_usd"] == pytest.approx(3.2985, abs=1e-6)
    assert continuous["cost_per_million_events_usd"] == pytest.approx(3.2985 / 8.64, abs=1e-6)

    available_now = BENCH.estimate_unit_economics(
        0.134,
        100.0,
        0.25,
        30.0,
        0.01,
    )
    # Compute drops 4x to 0.804; total = 0.8865/day; $/1M = 0.8865 / 8.64
    assert available_now["vm_hours_per_day"] == pytest.approx(6.0)
    assert available_now["compute_cost_per_day_usd"] == pytest.approx(0.804, abs=1e-6)
    assert available_now["cost_per_day_usd"] == pytest.approx(0.8865, abs=1e-6)
    assert available_now["cost_per_million_events_usd"] == pytest.approx(0.8865 / 8.64, abs=1e-6)
    assert available_now["cost_per_million_events_usd"] < continuous["cost_per_million_events_usd"]


@pytest.mark.parametrize(
    "kwargs",
    [
        {"vm_hourly_usd": -0.01, "achieved_eps": 10.0, "drain_duty_cycle_fraction": 1.0},
        {"vm_hourly_usd": 0.134, "achieved_eps": 0.0, "drain_duty_cycle_fraction": 1.0},
        {"vm_hourly_usd": 0.134, "achieved_eps": 10.0, "drain_duty_cycle_fraction": 0.0},
        {"vm_hourly_usd": 0.134, "achieved_eps": 10.0, "drain_duty_cycle_fraction": 1.5},
        {"vm_hourly_usd": 0.134, "achieved_eps": 10.0, "drain_duty_cycle_fraction": 1.0, "gcs_gb_per_day": -1.0},
        {"vm_hourly_usd": 0.134, "achieved_eps": 10.0, "drain_duty_cycle_fraction": 1.0, "bq_scan_tb_per_day": -0.1},
    ],
)
def test_estimate_unit_economics_rejects_invalid_inputs(kwargs: dict[str, float]) -> None:
    with pytest.raises(ValueError):
        BENCH.estimate_unit_economics(**kwargs)


@pytest.mark.parametrize(
    "cli_args",
    [
        ["--help"],
        ["run-load", "--help"],
        ["measure-spark", "--help"],
    ],
)
def test_cli_help_succeeds(cli_args: list[str]) -> None:
    result = subprocess.run(
        [sys.executable, str(SCRIPT_PATH), *cli_args],
        capture_output=True,
        text=True,
        check=False,
        timeout=30,
    )
    assert result.returncode == 0, result.stderr
    assert "usage:" in result.stdout.lower()


def test_cli_argument_validation_errors(tmp_path: Path) -> None:
    # Missing required --label fails argparse with exit code 2
    with pytest.raises(SystemExit) as missing_label:
        BENCH.main(["run-load", "--target-rate", "10"])
    assert missing_label.value.code == 2

    # Non-positive target rate returns exit code 2
    assert BENCH.main(["run-load", "--label", "1x", "--target-rate", "0"]) == 2
    assert BENCH.main(["run-load", "--label", "1x", "--target-rate", "10", "--duration-seconds", "0"]) == 2

    # Missing load receipt file returns exit code 2
    missing_receipt = tmp_path / "does_not_exist.json"
    assert BENCH.main(["measure-spark", "--load-receipt", str(missing_receipt)]) == 2

    # Non-positive --max-offsets-per-trigger returns exit code 2
    assert (
        BENCH.main(
            [
                "measure-spark",
                "--load-receipt",
                str(missing_receipt),
                "--max-offsets-per-trigger",
                "0",
            ]
        )
        == 2
    )


def test_script_avoids_python_311_only_datetime_utc_import() -> None:
    source = SCRIPT_PATH.read_text(encoding="utf-8")
    assert "from datetime import UTC" not in source
    assert "timezone.utc" in source
