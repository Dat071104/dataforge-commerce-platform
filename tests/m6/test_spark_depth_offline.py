"""Offline unit tests for M6.1 spark_depth pure-Python helpers and event-log parser."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

import pytest

from labs.spark_depth.eventlog_metrics import (
    extract_group_metrics,
    read_event_log_files,
    summarize_timings,
)
from labs.spark_depth.experiments import (
    Py4JJavaError,
    _flush_listener_bus,
    stage_parquet_inputs,
    verify_m2_manifest,
)
from labs.spark_depth.receipt import canonical_manifest_sha256
from labs.spark_depth.run_all import _java_runtime_version
from labs.spark_depth.skew import (
    build_zipf_cdf,
    map_unit_interval_to_key,
    summarize_key_counts,
)


def test_summarize_key_counts_computes_shares_and_skew_ratio() -> None:
    counts = [("P1", 500), ("P2", 200), ("P3", 100), ("P4", 100), ("P5", 100)]
    summary = summarize_key_counts(counts)
    assert summary["total_rows"] == 1000
    assert summary["distinct_products"] == 5
    assert summary["top1_product_id"] == "P1"
    assert summary["top1_share"] == pytest.approx(0.5)
    assert summary["top10_share"] == pytest.approx(1.0)
    assert summary["median_count"] == pytest.approx(100.0)
    assert summary["max_to_median_ratio"] == pytest.approx(5.0)


def test_zipf_cdf_and_mapping_are_monotonic_and_deterministic() -> None:
    cdf = build_zipf_cdf(5, s=1.1)
    assert len(cdf) == 5
    assert cdf == sorted(cdf)
    assert cdf[-1] == pytest.approx(1.0)
    keys = [f"P{i}" for i in range(5)]
    assert map_unit_interval_to_key(0.0, keys, cdf) == "P0"
    assert map_unit_interval_to_key(0.999999, keys, cdf) == "P4"


def test_summarize_timings_reports_median_p95_and_spread() -> None:
    stats = summarize_timings([12.0, 10.0, 11.0, 14.0, 20.0])
    assert stats["n"] == 5
    assert stats["median_seconds"] == pytest.approx(12.0)
    assert stats["p95_seconds"] == pytest.approx(20.0)
    assert stats["min_seconds"] == pytest.approx(10.0)
    assert stats["max_seconds"] == pytest.approx(20.0)
    assert stats["range_seconds"] == pytest.approx(10.0)


def test_java_runtime_version_records_jvm_output(monkeypatch) -> None:
    class _Completed:
        returncode = 0
        stdout = ""
        stderr = 'openjdk version "17.0.12" 2024-07-16\nOpenJDK Runtime Environment\n'

    def _run(command, **kwargs):
        assert command == ["java", "-version"]
        assert kwargs["timeout"] == 10
        return _Completed()

    monkeypatch.setattr("labs.spark_depth.run_all.subprocess.run", _run)
    assert _java_runtime_version() == 'openjdk version "17.0.12" 2024-07-16'


def test_extract_group_metrics_attributes_tasks_spill_gc_and_plan(tmp_path: Path) -> None:
    gid = "m6-skew-aqe_skew-timed-0-deadbeef"
    events = [
        {
            "Event": "SparkListenerJobStart",
            "Job ID": 7,
            "Stage Infos": [
                {"Stage ID": 10, "Stage Attempt ID": 0, "Stage Name": "join shuffle", "Number of Tasks": 1},
                {"Stage ID": 11, "Stage Attempt ID": 0, "Stage Name": "final aggregate", "Number of Tasks": 1},
            ],
            "Properties": {
                "spark.jobGroup.id": gid,
                "spark.sql.execution.id": "42",
            },
        },
        {
            "Event": "SparkListenerStageSubmitted",
            "Stage Info": {"Stage ID": 10, "Stage Attempt ID": 0, "Stage Name": "join shuffle", "Number of Tasks": 1},
        },
        {
            "Event": "SparkListenerStageSubmitted",
            "Stage Info": {"Stage ID": 11, "Stage Attempt ID": 0, "Stage Name": "final aggregate", "Number of Tasks": 1},
        },
        {
            "Event": "org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionStart",
            "executionId": 42,
            "physicalPlanDescription": "Initial SortMergeJoin",
        },
        {
            "Event": "org.apache.spark.sql.execution.ui.SparkListenerSQLAdaptiveExecutionUpdate",
            "executionId": 42,
            "physicalPlanDescription": "AQEShuffleRead skew=true SortMergeJoin",
        },
        {
            "Event": "SparkListenerTaskEnd",
            "Stage ID": 10,
            "Task End Reason": {"Reason": "Success"},
            "Stage Attempt ID": 0,
            "Task Info": {"Duration": 100, "Index": 0, "Task ID": 100},
            "Task Metrics": {
                "Executor Run Time": 90,
                "Executor CPU Time": 80_000,
                "JVM GC Time": 12,
                "Memory Bytes Spilled": 1024,
                "Disk Bytes Spilled": 256,
                "Input Metrics": {"Bytes Read": 500, "Records Read": 10},
                "Shuffle Read Metrics": {"Remote Bytes Read": 40, "Local Bytes Read": 60, "Total Records Read": 5},
                "Shuffle Write Metrics": {"Shuffle Bytes Written": 120, "Shuffle Records Written": 6},
                "Output Metrics": {"Bytes Written": 0, "Records Written": 0},
            },
        },
        {
            "Event": "SparkListenerTaskEnd",
            "Stage ID": 11,
            "Task End Reason": {"Reason": "Success"},
            "Stage Attempt ID": 0,
            "Task Info": {"Duration": 500, "Index": 0, "Task ID": 101},
            "Task Metrics": {
                "Executor Run Time": 480,
                "Executor CPU Time": 400_000,
                "JVM GC Time": 38,
                "Memory Bytes Spilled": 0,
                "Disk Bytes Spilled": 0,
                "Input Metrics": {"Bytes Read": 0, "Records Read": 0},
                "Shuffle Read Metrics": {"Remote Bytes Read": 100, "Local Bytes Read": 20, "Total Records Read": 6},
                "Shuffle Write Metrics": {"Shuffle Bytes Written": 0, "Shuffle Records Written": 0},
                "Output Metrics": {"Bytes Written": 64, "Records Written": 2},
            },
        },
        {
            "Event": "SparkListenerStageCompleted",
            "Stage Info": {"Stage ID": 10, "Stage Attempt ID": 0, "Stage Name": "join shuffle", "Number of Tasks": 1},
        },
        {
            "Event": "SparkListenerStageCompleted",
            "Stage Info": {"Stage ID": 11, "Stage Attempt ID": 0, "Stage Name": "final aggregate", "Number of Tasks": 1},
        },
        {
            "Event": "org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionEnd",
            "executionId": 42,
            "errorMessage": "",
        },
        {
            "Event": "SparkListenerJobEnd",
            "Job ID": 7,
            "Job Result": {"Result": "JobSucceeded"},
        },
    ]
    log_file = tmp_path / "local-app-1"
    log_file.write_text("\n".join(json.dumps(e) for e in events) + "\n", encoding="utf-8")

    loaded, opened, err = read_event_log_files(tmp_path)
    assert err is None
    assert len(opened) == 1
    metrics = extract_group_metrics(loaded, [gid])[gid]
    assert metrics["status"] == "CAPTURED"
    assert metrics["successful_tasks"] == 2
    assert metrics["sum_task_metrics"]["shuffle_read_bytes"] == 220
    assert metrics["sum_task_metrics"]["shuffle_write_bytes"] == 120
    assert metrics["sum_task_metrics"]["memory_bytes_spilled"] == 1024
    assert metrics["sum_task_metrics"]["disk_bytes_spilled"] == 256
    assert metrics["sum_task_metrics"]["jvm_gc_time_ms"] == 50
    assert metrics["task_duration_ms"]["max_to_median_ratio"] == pytest.approx(1.67)
    assert "skew=true" in metrics["event_log_final_plan"]
    assert metrics["jobs_started"] == metrics["jobs_ended"] == 1
    assert metrics["job_task_counts"]["7"]["parsed_successful_tasks"] == 2
    assert metrics["job_task_counts"]["7"]["expected_successful_tasks"] == 2
    assert metrics["job_task_counts"]["7"]["task_count_match"] is True
    assert metrics["validation_errors"] == []
    assert metrics["stage_metrics"]["10:0"]["task_duration_ms"]["max_to_median_ratio"] == 1.0

    missing_job_end = extract_group_metrics(loaded[:-1], [gid])[gid]
    assert missing_job_end["status"] == "INCOMPLETE"
    assert any("job-end mismatch" in error for error in missing_job_end["validation_errors"])

    mismatch_events = json.loads(json.dumps(events))
    for event in mismatch_events:
        if event.get("Event") == "SparkListenerStageCompleted" and event["Stage Info"]["Stage ID"] == 10:
            event["Stage Info"]["Number of Tasks"] = 2
    mismatch = extract_group_metrics(mismatch_events, [gid])[gid]
    assert mismatch["status"] == "INCOMPLETE"
    assert any("task count mismatch" in error for error in mismatch["validation_errors"])

    missing_stage_task = [
        event
        for event in events
        if not (
            event.get("Event") == "SparkListenerTaskEnd"
            and event.get("Stage ID") == 10
        )
    ]
    missing = extract_group_metrics(missing_stage_task, [gid])[gid]
    assert missing["status"] == "INCOMPLETE"
    assert missing["job_task_counts"]["7"]["task_count_match"] is False
    assert any("task count mismatch before JobEnd" in error for error in missing["validation_errors"])


def test_flush_listener_bus_accepts_unit_return_value() -> None:
    class _ListenerBus:
        timeout_ms: int | None = None

        def waitUntilEmpty(self, timeout_ms: int) -> None:
            self.timeout_ms = timeout_ms
            return None

    class _SparkContext:
        def __init__(self) -> None:
            self.bus = _ListenerBus()
            self._jsc = type(
                "Jsc",
                (),
                {"sc": lambda _self: type("Sc", (), {"listenerBus": lambda _self: self.bus})()},
            )()

    context = _SparkContext()
    spark = type("Spark", (), {"sparkContext": context})()
    _flush_listener_bus(spark)
    assert context.bus.timeout_ms == 180_000


def test_flush_listener_bus_maps_java_timeout_exception() -> None:
    class _JavaClass:
        def getName(self) -> str:
            return "java.util.concurrent.TimeoutException"

    class _JavaException:
        def getClass(self) -> _JavaClass:
            return _JavaClass()

    timeout_error = Py4JJavaError("listener bus timeout", _JavaException())

    class _ListenerBus:
        def waitUntilEmpty(self, _timeout_ms: int) -> None:
            raise timeout_error

    class _SparkContext:
        _jsc = type("Jsc", (), {"sc": lambda _self: type("Sc", (), {"listenerBus": lambda _self: _ListenerBus()})()})()

    spark = type("Spark", (), {"sparkContext": _SparkContext()})()
    with pytest.raises(TimeoutError, match="did not drain") as raised:
        _flush_listener_bus(spark)
    assert raised.value.__cause__ is timeout_error


def test_flush_listener_bus_propagates_non_timeout_py4j_error() -> None:
    class _JavaClass:
        def getName(self) -> str:
            return "java.lang.IllegalStateException"

    class _JavaException:
        def getClass(self) -> _JavaClass:
            return _JavaClass()

    java_error = Py4JJavaError("listener bus state error", _JavaException())

    class _ListenerBus:
        def waitUntilEmpty(self, _timeout_ms: int) -> None:
            raise java_error

    class _SparkContext:
        _jsc = type("Jsc", (), {"sc": lambda _self: type("Sc", (), {"listenerBus": lambda _self: _ListenerBus()})()})()

    spark = type("Spark", (), {"sparkContext": _SparkContext()})()
    with pytest.raises(Py4JJavaError) as raised:
        _flush_listener_bus(spark)
    assert raised.value is java_error


def test_stage_parquet_inputs_reverifies_manifest_before_using_stage_dir(tmp_path: Path) -> None:
    data_dir = tmp_path / "large-seed42"
    (data_dir / "order_items").mkdir(parents=True)
    (data_dir / "products").mkdir()
    order_file = data_dir / "order_items" / "part-0.csv"
    product_file = data_dir / "products" / "products.csv"
    order_file.write_text("order_id,quantity\nO1,1\n", encoding="utf-8")
    product_file.write_text("product_id,category,subcategory,unit_cogs\nP1,A,B,1.0\n", encoding="utf-8")
    manifest = {
        "manifest_sha256": "fixture-manifest",
        "files": [
            {
                "path": "order_items/part-0.csv",
                "bytes": order_file.stat().st_size,
                "sha256": hashlib.sha256(order_file.read_bytes()).hexdigest(),
            },
            {
                "path": "products/products.csv",
                "bytes": product_file.stat().st_size,
                "sha256": hashlib.sha256(product_file.read_bytes()).hexdigest(),
            },
        ],
    }
    manifest["manifest_sha256"] = canonical_manifest_sha256(manifest)
    (data_dir / "_MANIFEST.json").write_text(json.dumps(manifest), encoding="utf-8")
    stale_stage = tmp_path / "staged"
    stale_stage.mkdir()
    (stale_stage / "order_items.parquet").write_text("stale", encoding="utf-8")
    order_file.write_text("tampered\n", encoding="utf-8")

    with pytest.raises(ValueError, match="hash mismatch"):
        stage_parquet_inputs(object(), data_dir, stale_stage)
    assert (stale_stage / "order_items.parquet").read_text(encoding="utf-8") == "stale"


def test_verify_m2_manifest_validates_hashes_and_rejects_tamper(tmp_path: Path) -> None:
    (tmp_path / "order_items").mkdir()
    (tmp_path / "products").mkdir()
    oi = tmp_path / "order_items" / "part-0.csv"
    pr = tmp_path / "products" / "products.csv"
    oi.write_text("a,b\n1,2\n", encoding="utf-8")
    pr.write_text("p,c\nP1,F\n", encoding="utf-8")
    manifest = {
        "manifest_sha256": "abc123",
        "files": [
            {
                "path": "order_items/part-0.csv",
                "bytes": oi.stat().st_size,
                "sha256": hashlib.sha256(oi.read_bytes()).hexdigest(),
            },
            {
                "path": "products/products.csv",
                "bytes": pr.stat().st_size,
                "sha256": hashlib.sha256(pr.read_bytes()).hexdigest(),
            },
        ],
    }
    manifest["manifest_sha256"] = canonical_manifest_sha256(manifest)
    (tmp_path / "_MANIFEST.json").write_text(json.dumps(manifest), encoding="utf-8")
    res = verify_m2_manifest(tmp_path)
    assert res["verified_files_count"] == 2
    assert res["manifest_sha256"] == manifest["manifest_sha256"]
    assert res["canonical_manifest_hash_recomputed"] is True

    # Correct input hashes cannot rescue a stale/edited stored canonical hash.
    manifest["manifest_sha256"] = "abc123"
    (tmp_path / "_MANIFEST.json").write_text(json.dumps(manifest), encoding="utf-8")
    with pytest.raises(ValueError, match="canonical manifest hash mismatch"):
        verify_m2_manifest(tmp_path)
    manifest["manifest_sha256"] = canonical_manifest_sha256(manifest)
    (tmp_path / "_MANIFEST.json").write_text(json.dumps(manifest), encoding="utf-8")

    oi.write_text("tampered\n", encoding="utf-8")
    with pytest.raises(ValueError, match="hash mismatch"):
        verify_m2_manifest(tmp_path)
