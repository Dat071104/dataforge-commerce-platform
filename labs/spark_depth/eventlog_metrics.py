"""Spark event-log parsing, task-skew attribution, and timing statistics."""

from __future__ import annotations

import json
import math
import statistics
from collections import defaultdict
from contextlib import redirect_stdout
from io import StringIO
from pathlib import Path
from typing import Any, Iterable
from urllib.parse import unquote, urlparse


def summarize_timings(durations: list[float]) -> dict[str, Any]:
    """Compute median, p95, spread, and min/max from timed seconds."""
    if not durations:
        raise ValueError("durations must be non-empty")
    ordered = sorted(float(value) for value in durations)
    p95_index = max(0, math.ceil(len(ordered) * 0.95) - 1)
    median_val = statistics.median(ordered)
    return {
        "runs_seconds": [round(value, 6) for value in durations],
        "n": len(ordered),
        "median_seconds": round(median_val, 6),
        "p95_seconds": round(ordered[p95_index], 6),
        "min_seconds": round(ordered[0], 6),
        "max_seconds": round(ordered[-1], 6),
        "range_seconds": round(ordered[-1] - ordered[0], 6),
        "stdev_seconds": round(statistics.stdev(ordered), 6) if len(ordered) >= 2 else 0.0,
    }


def capture_formatted_plan(frame: Any) -> str:
    """Capture Spark's formatted physical plan text."""
    buf = StringIO()
    with redirect_stdout(buf):
        frame.explain(mode="formatted")
    return buf.getvalue()


def executed_plan_text(frame: Any) -> str:
    """Capture the post-execution physical plan string if available."""
    try:
        return str(frame._jdf.queryExecution().executedPlan().toString())
    except Exception as exc:  # pragma: no cover
        return f"UNAVAILABLE: {type(exc).__name__}: {exc}"


def event_log_dir_from_spark(spark: Any, override: str | Path | None = None) -> Path | None:
    """Resolve the configured Spark event-log directory."""
    if override is not None:
        return Path(override)
    try:
        uri = spark.sparkContext.getConf().get("spark.eventLog.dir")
    except Exception:
        return None
    if not uri:
        return None
    parsed = urlparse(uri)
    if parsed.scheme == "file":
        return Path(unquote(parsed.path))
    if not parsed.scheme:
        return Path(uri)
    return None


def _pick(mapping: Any, *names: str, default: Any = 0) -> Any:
    if not isinstance(mapping, dict):
        return default
    for name in names:
        if name in mapping and mapping[name] is not None:
            return mapping[name]
    return default


def _property_map(properties: Any) -> dict[str, Any]:
    if isinstance(properties, dict):
        return properties
    if isinstance(properties, list):
        return {
            str(pair[0]): pair[1]
            for pair in properties
            if isinstance(pair, (list, tuple)) and len(pair) == 2
        }
    return {}


def read_event_log_files(
    event_dir: Path | None,
    *,
    app_id: str | None = None,
) -> tuple[list[dict[str, Any]], list[str], str | None]:
    """Read uncompressed Spark event-log JSON lines from ``event_dir``."""
    if event_dir is None:
        return [], [], "Spark event-log directory is not configured"
    if not event_dir.exists():
        return [], [], f"Spark event-log directory does not exist: {event_dir}"

    candidates = sorted(
        p
        for p in event_dir.iterdir()
        if p.is_file()
        and not p.name.endswith(".lz4")
        and (app_id is None or app_id in p.name)
    )
    events: list[dict[str, Any]] = []
    opened: list[str] = []
    for path in candidates:
        try:
            with path.open("r", encoding="utf-8") as handle:
                for line_no, line in enumerate(handle, start=1):
                    if not line.strip():
                        continue
                    try:
                        event = json.loads(line)
                    except json.JSONDecodeError as exc:
                        return events, opened, f"invalid JSON in {path.name}:{line_no}: {exc}"
                    if isinstance(event, dict):
                        events.append(event)
            opened.append(str(path))
        except OSError as exc:
            return events, opened, f"failed reading {path}: {exc}"
    if not opened:
        return events, [], "no matching uncompressed Spark event-log files found"
    return events, opened, None


def extract_group_metrics(
    events: Iterable[dict[str, Any]],
    group_ids: Iterable[str],
) -> dict[str, dict[str, Any]]:
    """Aggregate and validate task, stage, job-end, shuffle, spill, and plan metrics."""
    requested = {str(gid) for gid in group_ids}
    stage_to_groups: dict[int, set[str]] = defaultdict(set)
    tasks_by_group: dict[str, list[dict[str, int]]] = defaultdict(list)
    task_ends_by_stage: dict[str, dict[tuple[int, int], list[dict[str, Any]]]] = defaultdict(
        lambda: defaultdict(list)
    )
    failed_by_group: dict[str, int] = defaultdict(int)
    jobs_started_by_group: dict[str, set[int]] = defaultdict(set)
    job_ends_by_group: dict[str, dict[int, str]] = defaultdict(dict)
    job_to_group: dict[int, str] = {}
    job_stage_ids_by_group: dict[str, dict[int, set[int]]] = defaultdict(
        lambda: defaultdict(set)
    )
    stage_expected_tasks: dict[str, dict[tuple[int, int], int]] = defaultdict(dict)
    stage_names: dict[str, dict[tuple[int, int], str]] = defaultdict(dict)
    completed_stages: dict[str, set[tuple[int, int]]] = defaultdict(set)
    failed_stages: dict[str, set[tuple[int, int]]] = defaultdict(set)
    sql_exec_by_group: dict[str, list[int]] = defaultdict(list)
    adaptive_plans: dict[int, str] = {}
    initial_plans: dict[int, str] = {}

    def record_stage_info(gid: str, stage: dict[str, Any]) -> tuple[int, int] | None:
        sid = _pick(stage, "Stage ID", "Stage Id", "stageId", default=None)
        if sid is None:
            return None
        attempt = int(
            _pick(stage, "Stage Attempt ID", "Stage Attempt Id", "stageAttemptId", default=0)
        )
        key = (int(sid), attempt)
        stage_to_groups[key[0]].add(gid)
        expected = _pick(stage, "Number of Tasks", "numberOfTasks", "numTasks", default=None)
        if expected is not None:
            stage_expected_tasks[gid][key] = int(expected)
        name = _pick(stage, "Stage Name", "Stage name", "name", default=None)
        if name:
            stage_names[gid][key] = str(name)
        return key

    for event in events:
        kind = str(event.get("Event", ""))
        if kind == "SparkListenerJobStart":
            props = _property_map(event.get("Properties"))
            gid = props.get("spark.jobGroup.id")
            if gid in requested:
                gid_str = str(gid)
                job_id = _pick(event, "Job ID", "jobId", default=None)
                if job_id is not None:
                    job_id = int(job_id)
                    jobs_started_by_group[gid_str].add(job_id)
                    job_to_group[job_id] = gid_str
                    job_stage_ids_by_group[gid_str][job_id]
                exec_id = props.get("spark.sql.execution.id")
                if exec_id is not None:
                    try:
                        sql_exec_by_group[gid_str].append(int(exec_id))
                    except ValueError:
                        pass
                for stage in event.get("Stage Infos", []):
                    key = record_stage_info(gid_str, stage)
                    if key is not None and job_id is not None:
                        job_stage_ids_by_group[gid_str][job_id].add(key[0])
        elif kind == "SparkListenerStageSubmitted":
            stage = event.get("Stage Info", {})
            sid = _pick(stage, "Stage ID", "Stage Id", "stageId", default=None)
            if sid is not None:
                for gid_str in stage_to_groups.get(int(sid), set()) & requested:
                    record_stage_info(gid_str, stage)
        elif kind == "SparkListenerStageCompleted":
            stage = event.get("Stage Info", {})
            sid = _pick(stage, "Stage ID", "Stage Id", "stageId", default=None)
            if sid is not None:
                key = (
                    int(sid),
                    int(_pick(stage, "Stage Attempt ID", "Stage Attempt Id", "stageAttemptId", default=0)),
                )
                for gid_str in stage_to_groups.get(key[0], set()) & requested:
                    completed_stages[gid_str].add(key)
                    record_stage_info(gid_str, stage)
                    failure = _pick(stage, "Failure Reason", "failureReason", default=None)
                    if failure:
                        failed_stages[gid_str].add(key)
        elif kind == "SparkListenerJobEnd":
            job_id = _pick(event, "Job ID", "jobId", default=None)
            if job_id is not None:
                job_id = int(job_id)
                gid_str = job_to_group.get(job_id)
                if gid_str in requested:
                    result = event.get("Job Result", event.get("jobResult", {}))
                    if isinstance(result, dict):
                        result = _pick(result, "Result", "result", default="")
                    job_ends_by_group[gid_str][job_id] = str(result)
        elif kind.endswith("SparkListenerSQLExecutionStart"):
            eid = event.get("executionId")
            if eid is not None:
                initial_plans[int(eid)] = str(event.get("physicalPlanDescription", ""))
        elif kind.endswith("SparkListenerSQLAdaptiveExecutionUpdate"):
            eid = event.get("executionId")
            if eid is not None:
                adaptive_plans[int(eid)] = str(event.get("physicalPlanDescription", ""))
        elif kind == "SparkListenerTaskEnd":
            sid = _pick(event, "Stage ID", "Stage Id", default=None)
            if sid is None:
                continue
            groups = stage_to_groups.get(int(sid), set())
            if len(groups) != 1:
                continue
            gid_str = next(iter(groups))
            if gid_str not in requested:
                continue
            reason = event.get("Task End Reason")
            if isinstance(reason, dict):
                reason = reason.get("Reason")
            is_success = reason in (None, "Success")

            task_info = event.get("Task Info", {})
            metrics = event.get("Task Metrics", {})
            shuffle_read = metrics.get("Shuffle Read Metrics", {})
            shuffle_write = metrics.get("Shuffle Write Metrics", {})
            input_m = metrics.get("Input Metrics", {})
            output_m = metrics.get("Output Metrics", {})
            attempt = int(
                _pick(event, "Stage Attempt ID", "Stage Attempt Id", "stageAttemptId", default=0)
            )
            task_index = _pick(task_info, "Index", "index", default=None)
            task_id = _pick(task_info, "Task ID", "Task Id", "taskId", default=None)
            launch = int(_pick(task_info, "Launch Time", "launchTime", default=0))
            finish = int(_pick(task_info, "Finish Time", "finishTime", default=0))
            duration = int(_pick(task_info, "Duration", "duration", default=max(0, finish - launch)))

            task_metrics = {
                "stage_id": int(sid),
                "stage_attempt_id": attempt,
                "task_index": int(task_index) if task_index is not None else None,
                "task_id": int(task_id) if task_id is not None else None,
                "duration_ms": duration,
                "executor_run_time_ms": int(
                    _pick(metrics, "Executor Run Time", "executorRunTime", default=0)
                ),
                "executor_cpu_time_ns": int(
                    _pick(metrics, "Executor CPU Time", "executorCpuTime", default=0)
                ),
                "jvm_gc_time_ms": int(_pick(metrics, "JVM GC Time", "jvmGCTime", default=0)),
                "memory_bytes_spilled": int(
                    _pick(metrics, "Memory Bytes Spilled", "memoryBytesSpilled", default=0)
                ),
                "disk_bytes_spilled": int(
                    _pick(metrics, "Disk Bytes Spilled", "diskBytesSpilled", default=0)
                ),
                "shuffle_read_bytes": int(
                    _pick(shuffle_read, "Remote Bytes Read", "remoteBytesRead", default=0)
                )
                + int(_pick(shuffle_read, "Local Bytes Read", "localBytesRead", default=0)),
                "shuffle_read_records": int(
                    _pick(shuffle_read, "Total Records Read", "recordsRead", default=0)
                ),
                "shuffle_write_bytes": int(
                    _pick(
                        shuffle_write,
                        "Shuffle Bytes Written",
                        "shuffleBytesWritten",
                        default=0,
                    )
                ),
                "shuffle_write_records": int(
                    _pick(
                        shuffle_write,
                        "Shuffle Records Written",
                        "shuffleRecordsWritten",
                        default=0,
                    )
                ),
                "input_bytes": int(_pick(input_m, "Bytes Read", "bytesRead", default=0)),
                "input_records": int(_pick(input_m, "Records Read", "recordsRead", default=0)),
                "output_bytes": int(_pick(output_m, "Bytes Written", "bytesWritten", default=0)),
                "output_records": int(
                    _pick(output_m, "Records Written", "recordsWritten", default=0)
                ),
            }
            task_ends_by_stage[gid_str][(int(sid), attempt)].append(
                {**task_metrics, "success": is_success}
            )
            if is_success:
                tasks_by_group[gid_str].append(task_metrics)
            else:
                failed_by_group[gid_str] += 1

    sum_fields = (
        "executor_run_time_ms",
        "executor_cpu_time_ns",
        "jvm_gc_time_ms",
        "memory_bytes_spilled",
        "disk_bytes_spilled",
        "shuffle_read_bytes",
        "shuffle_read_records",
        "shuffle_write_bytes",
        "shuffle_write_records",
        "input_bytes",
        "input_records",
        "output_bytes",
        "output_records",
    )
    results: dict[str, dict[str, Any]] = {}
    for gid_str in requested:
        gtasks = tasks_by_group.get(gid_str, [])
        durations = sorted(t["duration_ms"] for t in gtasks)
        med = float(statistics.median(durations)) if durations else None
        p95 = (
            durations[max(0, math.ceil(len(durations) * 0.95) - 1)]
            if durations
            else None
        )
        exec_ids = sorted(set(sql_exec_by_group.get(gid_str, [])))
        final_sql_plan = None
        if exec_ids:
            last_eid = exec_ids[-1]
            final_sql_plan = adaptive_plans.get(last_eid) or initial_plans.get(last_eid)
        stage_metrics: dict[str, dict[str, Any]] = {}
        validation_errors: list[str] = []
        started_jobs = jobs_started_by_group.get(gid_str, set())
        ended_jobs = job_ends_by_group.get(gid_str, {})
        if not started_jobs:
            validation_errors.append("no job-start event for requested group")
        if started_jobs != set(ended_jobs):
            missing = sorted(started_jobs - set(ended_jobs))
            extra = sorted(set(ended_jobs) - started_jobs)
            validation_errors.append(f"job-end mismatch: missing={missing}, extra={extra}")
        failed_job_ends = {
            job_id: result
            for job_id, result in ended_jobs.items()
            if result not in {"JobSucceeded", "Success"}
        }
        if failed_job_ends:
            validation_errors.append(f"unsuccessful job-end results: {failed_job_ends}")

        group_stage_keys = (
            set(task_ends_by_stage.get(gid_str, {}))
            | set(stage_expected_tasks.get(gid_str, {}))
            | set(stage_names.get(gid_str, {}))
        )
        for stage_key in sorted(group_stage_keys):
            stage_events = task_ends_by_stage.get(gid_str, {}).get(stage_key, [])
            successful = [task for task in stage_events if task["success"]]
            indexes = {
                task["task_index"]
                if task["task_index"] is not None
                else task["task_id"]
                for task in successful
            }
            indexes.discard(None)
            stage_name = stage_names.get(gid_str, {}).get(stage_key)
            expected = stage_expected_tasks.get(gid_str, {}).get(stage_key)
            completed = stage_key in completed_stages.get(gid_str, set())
            failed_stage = stage_key in failed_stages.get(gid_str, set())
            superseded_attempt = any(
                later_key[0] == stage_key[0]
                and later_key[1] > stage_key[1]
                and later_key in completed_stages.get(gid_str, set())
                and later_key not in failed_stages.get(gid_str, set())
                for later_key in group_stage_keys
            )
            if not completed and not superseded_attempt:
                validation_errors.append(f"stage {stage_key} has no stage-completed event")
            if failed_stage and not superseded_attempt:
                validation_errors.append(f"stage {stage_key} completed with a failure reason")
            if expected is None:
                validation_errors.append(f"stage {stage_key} has no expected task count")
            elif completed and not failed_stage and not superseded_attempt and len(indexes) != expected:
                validation_errors.append(
                    f"stage {stage_key} task count mismatch: parsed={len(indexes)} expected={expected}"
                )
            durations_stage = sorted(int(task["duration_ms"]) for task in successful)
            median_stage = float(statistics.median(durations_stage)) if durations_stage else None
            stage_values = {
                key: value
                for key, value in (stage_events[0].items() if stage_events else [])
                if key not in {"success", "task_index", "task_id", "duration_ms"}
            }
            for field in sum_fields:
                stage_values[field] = sum(int(task[field]) for task in successful)
            stage_values.update(
                {
                    "stage_id": stage_key[0],
                    "stage_attempt_id": stage_key[1],
                    "stage_name": stage_name,
                    "expected_tasks": expected,
                    "successful_task_count": len(indexes),
                    "task_end_count": len(stage_events),
                    "stage_completed": completed,
                    "stage_failed": failed_stage,
                    "task_duration_ms": {
                        "min": durations_stage[0] if durations_stage else None,
                        "median": median_stage,
                        "max": durations_stage[-1] if durations_stage else None,
                        "max_to_median_ratio": (
                            round(durations_stage[-1] / median_stage, 2)
                            if durations_stage and median_stage
                            else None
                        ),
                    },
                }
            )
            stage_metrics[f"{stage_key[0]}:{stage_key[1]}"] = stage_values

        job_task_counts: dict[str, dict[str, Any]] = {}
        for job_id in sorted(started_jobs):
            stage_ids = job_stage_ids_by_group.get(gid_str, {}).get(job_id, set())
            job_stages: list[tuple[int, int]] = []
            for stage_id in sorted(stage_ids):
                attempts = sorted(
                    key
                    for key in group_stage_keys
                    if key[0] == stage_id
                    and key in completed_stages.get(gid_str, set())
                    and key not in failed_stages.get(gid_str, set())
                )
                if attempts:
                    job_stages.append(attempts[-1])
            expected_count = sum(
                int(stage_expected_tasks[gid_str][key])
                for key in job_stages
                if key in stage_expected_tasks.get(gid_str, {})
            )
            parsed_count = 0
            for key in job_stages:
                successful = [
                    task
                    for task in task_ends_by_stage.get(gid_str, {}).get(key, [])
                    if task["success"]
                ]
                parsed_count += len(
                    {
                        task["task_index"]
                        if task["task_index"] is not None
                        else task["task_id"]
                        for task in successful
                    }
                    - {None}
                )
            end_result = ended_jobs.get(job_id)
            successful_end = end_result in {"JobSucceeded", "Success"}
            task_count_match = bool(job_stages) and parsed_count == expected_count
            if successful_end and not task_count_match:
                validation_errors.append(
                    f"job {job_id} task count mismatch before JobEnd: "
                    f"parsed={parsed_count} expected={expected_count}"
                )
            job_task_counts[str(job_id)] = {
                "job_end_result": end_result,
                "completed_stage_attempts": [f"{sid}:{attempt}" for sid, attempt in job_stages],
                "parsed_successful_tasks": parsed_count,
                "expected_successful_tasks": expected_count,
                "task_count_match": task_count_match,
            }

        if not gtasks:
            validation_errors.append("no successful task-end events for requested group")
        results[gid_str] = {
            "status": "CAPTURED" if not validation_errors else "INCOMPLETE",
            "jobs_started": len(started_jobs),
            "jobs_ended": len(ended_jobs),
            "jobs": len(started_jobs),
            "job_task_counts": job_task_counts,
            "successful_tasks": len(gtasks),
            "failed_tasks": failed_by_group.get(gid_str, 0),
            "validation_errors": validation_errors,
            "stage_metrics": stage_metrics,
            "sum_task_metrics": {f: sum(t[f] for t in gtasks) for f in sum_fields},
            "task_duration_ms": {
                "min": durations[0] if durations else None,
                "median": med,
                "p95": p95,
                "max": durations[-1] if durations else None,
                "max_to_median_ratio": (
                    round(durations[-1] / med, 2) if durations and med else None
                ),
            },
            "sql_execution_ids": exec_ids,
            "event_log_final_plan": final_sql_plan,
        }
    return results
