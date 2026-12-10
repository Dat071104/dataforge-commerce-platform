"""Recompute stable identities and assemble batch provenance without Spark/cloud."""

import json
from copy import deepcopy

import pytest

from dataforge.generator_v2.manifest import manifest_sha256
from labs.spark_depth.receipt import canonical_manifest_sha256, main, merge_measurement_batches


def test_canonical_identity_matches_generator_and_ignores_only_volatile_metadata():
    manifest = {"seed": 42, "files": [{"path": "products/café.csv", "sha256": "fixture"}],
                "versions": {"python": "fixture"}, "timestamps": {"generated_at_utc": "first"}}
    expected = manifest_sha256(manifest)
    assert canonical_manifest_sha256(manifest) == expected
    manifest.update({"manifest_sha256": "stale", "versions": {}, "timestamps": {}})
    assert canonical_manifest_sha256(manifest) == expected
    manifest["seed"] = 43
    assert canonical_manifest_sha256(manifest) == manifest_sha256(manifest) != expected


def inputs():
    initial = {
        "created_at_utc": "initial-time", "runtime": {"application_id": "initial-app", "spark_version": "3.5.9"},
        "dataset": {"manifest_sha256": "canonical", "manifest_file_sha256": "initial-raw"},
        "experiments": {name: {"runs_seconds": [1.25, 2.5], "source": "initial"} for name in (
            "shuffle_partition_sweep", "file_sizing_128mb", "delta_optimize_zorder"
        )},
    }
    stage = {"task_duration_ms": {"median": 2.0, "max": 6}, "successful_task_count": 2}
    def run(group, sql):
        return {"kind": "timed", "index": 0, "group_id": group, "elapsed_seconds": 1.5,
                "executed_plan_excerpt": "AdaptiveSparkPlan isFinalPlan=false",
                "event_metrics": {"sql_execution_ids": [sql], "stage_metrics": {"7:0": stage},
                                  "job_task_counts": {"1": {}, "2": {}}}}
    fix = {
        "created_at_utc": "fix-time", "runtime": {"master": "local[4]"},
        "dataset": {"manifest_sha256": "canonical", "manifest_file_sha256": "fix-raw",
                    "verified_files_count": 2, "verified_bytes": 100},
        "protocol": {"warmups": 1},
        "skew_study": {"strategies": {
            "default_no_aqe": {"runs": [run("default-group", 8)]},
            "aqe_skew": {"runs": [run("aqe-group", 9)]},
        }},
        "cache_comparison": {"runs_seconds": [3.0]}, "w6_broadcast_puzzle": {"runs_seconds": [4.0]},
    }
    verification = {**fix["dataset"], "canonical_manifest_hash_recomputed": True}
    capture = {"app_id": "fix-app", "sql_id": 8, "aqe_sql_id": 9,
               "skew_stage": {"stage_id": 7, "attempt": 0, "task_count": 2,
                              "task_duration_median_ms": 2.0, "task_duration_max_ms": 6, "job_ids": [2, 1]}}
    return initial, fix, verification, capture


def test_batch_merge_retains_tuning_identity_and_links_captures_without_changing_measurements():
    args = inputs()
    before = deepcopy(args)
    merged, capture = merge_measurement_batches(*args, source_commit="source-sha")
    assert args == before
    initial, fix, _, _ = args
    assert merged["measurement_batches"]["initial"]["dataset"] == initial["dataset"]
    assert merged["measurement_batches"]["initial"]["runtime"]["application_id"] == "initial-app"
    assert merged["measurement_batches"]["fix1"]["runtime"]["application_id"] == "fix-app"
    assert merged["runtime"]["application_id"] == "fix-app"
    assert all(merged["experiments"][name] == value for name, value in initial["experiments"].items())
    assert merged["experiments"]["cache_vs_no_cache"] == fix["cache_comparison"]
    run = merged["experiments"]["skew_study"]["strategies"]["default_no_aqe"]["runs"][0]
    assert run["elapsed_seconds"] == 1.5
    assert run["unexecuted_plan_excerpt"] == "AdaptiveSparkPlan isFinalPlan=false"
    assert "executed_plan_excerpt" not in run
    assert capture["group_id"] == capture["skew_stage"]["group_id"] == "default-group"
    assert capture["aqe_group_id"] == "aqe-group"


@pytest.mark.parametrize("bad", ["canonical", "verification", "stage", "sql", "app"])
def test_merge_rejects_unverified_or_mismatched_provenance(bad):
    args = inputs()
    initial, fix, verification, capture = args
    if bad == "canonical":
        initial["dataset"]["manifest_sha256"] = "other"
    elif bad == "verification":
        verification["canonical_manifest_hash_recomputed"] = False
    elif bad == "stage":
        capture["skew_stage"]["task_duration_max_ms"] = 999
    elif bad == "sql":
        capture["sql_id"] = 999
    else:
        fix["runtime"]["application_id"] = "other"
    with pytest.raises(ValueError):
        merge_measurement_batches(*args, source_commit="source-sha")


def test_cli_reassembles_published_batches_without_spark_or_private_inputs(tmp_path):
    merged, capture = merge_measurement_batches(*inputs(), source_commit="source-sha")
    published = tmp_path / "published.json"
    metadata = tmp_path / "capture.json"
    output = tmp_path / "rebuilt.json"
    linked = tmp_path / "linked.json"
    published.write_text(json.dumps(merged), encoding="utf-8")
    metadata.write_text(json.dumps(capture), encoding="utf-8")
    assert main(["--published", str(published), "--capture", str(metadata),
                 "--output", str(output), "--capture-output", str(linked)]) == 0
    assert json.loads(output.read_text()) == merged
    assert json.loads(linked.read_text()) == capture
