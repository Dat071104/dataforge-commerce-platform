"""Offline manifest identity checks and reproducible measurement-batch assembly."""

from __future__ import annotations

import argparse
import hashlib
import json
from copy import deepcopy
from pathlib import Path
from typing import Any


def canonical_manifest_sha256(manifest: dict[str, Any]) -> str:
    """Match generator_v2.manifest.manifest_sha256 without importing NumPy/Spark.

    The generator package imports NumPy at initialization; the pinned Spark
    image does not need that dependency merely to verify an existing manifest.
    An offline test checks this stdlib implementation against the generator.
    """
    stable = {
        key: value for key, value in manifest.items()
        if key not in {"manifest_sha256", "versions", "timestamps"}
    }
    raw = json.dumps(
        stable, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False
    ).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def label_unexecuted_skew_plans(study: dict[str, Any]) -> dict[str, Any]:
    """Correct historical field names without changing plan bytes or measurements."""
    labelled = deepcopy(study)
    for cell in labelled["strategies"].values():
        for run in cell["runs"]:
            if "executed_plan_excerpt" in run:
                run["unexecuted_plan_excerpt"] = run.pop("executed_plan_excerpt")
    return labelled


def capture_group_provenance(
    study: dict[str, Any], capture: dict[str, Any]
) -> dict[str, Any]:
    """Link the exact captured stage/SQL IDs to measured groups, or fail closed."""
    result = deepcopy(capture)
    selected = {}
    for strategy, field in (("default_no_aqe", "sql_id"), ("aqe_skew", "aqe_sql_id")):
        runs = [
            run for run in study["strategies"][strategy]["runs"]
            if run["kind"] == "timed" and run["index"] == 0
        ]
        if len(runs) != 1 or capture[field] not in runs[0]["event_metrics"]["sql_execution_ids"]:
            raise ValueError(f"capture {field} does not match the measured {strategy} timed-0 group")
        selected[strategy] = runs[0]
    default = selected["default_no_aqe"]
    stage = capture["skew_stage"]
    key = f"{stage['stage_id']}:{stage['attempt']}"
    metrics = default["event_metrics"]
    observed = metrics["stage_metrics"].get(key)
    if observed is None or (
        observed["task_duration_ms"]["median"] != stage["task_duration_median_ms"]
        or observed["task_duration_ms"]["max"] != stage["task_duration_max_ms"]
        or observed["successful_task_count"] != stage["task_count"]
        or set(map(str, stage["job_ids"])) != set(metrics["job_task_counts"])
    ):
        raise ValueError("capture stage/task/job provenance does not match the measured group")
    result["group_id"] = default["group_id"]
    result["aqe_group_id"] = selected["aqe_skew"]["group_id"]
    result["skew_stage"]["group_id"] = default["group_id"]
    return result


def merge_measurement_batches(
    initial: dict[str, Any], fix: dict[str, Any], verification: dict[str, Any],
    capture: dict[str, Any], *, source_commit: str,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Preserve initial tuning verbatim and replace only skew/cache/W6 measurements.

    Verification is the saved output of verify_m2_manifest before VM staging.
    Assembly does not pretend to re-read deleted VM input files. Use that helper
    on regenerated data to produce a new verification before a future run.
    """
    if "measurement_batches" in initial:
        raise ValueError("initial receipt is already merged")
    identity = fix["dataset"]["manifest_sha256"]
    if (
        initial["dataset"]["manifest_sha256"] != identity
        or verification["manifest_sha256"] != identity
        or verification.get("canonical_manifest_hash_recomputed") is not True
        or any(fix["dataset"][key] != verification[key] for key in (
            "manifest_file_sha256", "verified_files_count", "verified_bytes"
        ))
    ):
        raise ValueError("batch identity or saved canonical verification mismatch")
    metadata = capture_group_provenance(fix["skew_study"], capture)
    runtime = {**fix["runtime"], "application_id": metadata["app_id"]}
    if fix["runtime"].get("application_id", metadata["app_id"]) != metadata["app_id"]:
        raise ValueError("capture application ID differs from measured runtime")
    receipt = deepcopy(initial)
    receipt["measurement_batches"] = {
        "initial": {
            "created_at_utc": initial["created_at_utc"],
            "runtime": deepcopy(initial["runtime"]),
            "dataset": deepcopy(initial["dataset"]),
            "retained_experiments": ["shuffle_partition_sweep", "file_sizing_128mb", "delta_optimize_zorder"],
        },
        "fix1": {
            "created_at_utc": fix["created_at_utc"], "runtime": runtime,
            "source_commit": source_commit,
            "experiments": ["skew_study", "cache_vs_no_cache", "w6_broadcast_puzzle"],
            "generator_manifest_verification": deepcopy(verification),
            "protocol": deepcopy(fix["protocol"]),
            "application_id_provenance": "recovered History Server capture metadata; SQL/job/stage IDs checked against measured receipt",
        },
    }
    receipt["created_at_utc"] = fix["created_at_utc"]
    receipt["runtime"] = {**runtime, "spark_version": initial["runtime"]["spark_version"]}
    receipt["dataset"] = {**initial["dataset"], **fix["dataset"]}
    receipt["experiments"].update({
        "skew_study": label_unexecuted_skew_plans(fix["skew_study"]),
        "cache_vs_no_cache": deepcopy(fix["cache_comparison"]),
        "w6_broadcast_puzzle": deepcopy(fix["w6_broadcast_puzzle"]),
    })
    return receipt, metadata


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--published", type=Path, help="reassemble a published receipt from its preserved batches")
    for argument in ("initial", "fix1", "verification"):
        parser.add_argument(f"--{argument}", type=Path)
    for argument in ("capture", "output", "capture-output"):
        parser.add_argument(f"--{argument}", type=Path, required=True)
    parser.add_argument("--source-commit")
    args = parser.parse_args(argv)
    if args.published:
        published = json.loads(args.published.read_text(encoding="utf-8"))
        original = published["measurement_batches"]["initial"]
        batch = published["measurement_batches"]["fix1"]
        initial = {
            **deepcopy(published), "created_at_utc": original["created_at_utc"],
            "runtime": original["runtime"], "dataset": original["dataset"],
            "experiments": {name: published["experiments"][name] for name in original["retained_experiments"]},
        }
        initial.pop("measurement_batches")
        fix = {
            "created_at_utc": batch["created_at_utc"], "runtime": batch["runtime"],
            "dataset": published["dataset"], "protocol": batch["protocol"],
            "skew_study": published["experiments"]["skew_study"],
            "cache_comparison": published["experiments"]["cache_vs_no_cache"],
            "w6_broadcast_puzzle": published["experiments"]["w6_broadcast_puzzle"],
        }
        verification = batch["generator_manifest_verification"]
        source = batch["source_commit"]
    else:
        if not all((args.initial, args.fix1, args.verification, args.source_commit)):
            parser.error("provide --published or all of --initial/--fix1/--verification/--source-commit")
        initial, fix, verification = [json.loads(path.read_text(encoding="utf-8")) for path in (
            args.initial, args.fix1, args.verification
        )]
        source = args.source_commit
    receipt, metadata = merge_measurement_batches(
        initial, fix, verification, json.loads(args.capture.read_text(encoding="utf-8")),
        source_commit=source,
    )
    for path, value in ((args.output, receipt), (args.capture_output, metadata)):
        path.write_text(json.dumps(value, indent=2) + "\n", encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
