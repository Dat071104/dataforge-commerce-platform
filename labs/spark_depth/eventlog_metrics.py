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
    tasks_by_group: dict[str, list[dict[str, Any]]] = defaultdict(list)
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
    submitted_stages: dict[str, set[tuple[int, int]]] = defaultdict(set)
    stage_owners: dict[tuple[int, int], str | None] = {}
    active_jobs: set[int] = set()
    submitted_by_job: dict[int, set[tuple[int, int]]] = defaultdict(set)
    job_execution_ids: dict[int, int] = {}
    job_failure_messages: dict[int, str] = {}
    stage_failure_messages: dict[tuple[int, int], str] = {}
    sql_exec_by_group: dict[str, list[int]] = defaultdict(list)
    adaptive_plans: dict[int, str] = {}
    initial_plans: dict[int, str] = {}
    sql_execution_errors: dict[int, str | None] = {}

    def record_stage_info(
        gid: str, stage: dict[str, Any], *, declared_only: bool = False
    ) -> tuple[int, int] | None:
        sid = _pick(stage, "Stage ID", "Stage Id", "stageId", default=None)
        if sid is None:
            return None
        attempt = int(
            _pick(stage, "Stage Attempt ID", "Stage Attempt Id", "stageAttemptId", default=0)
        )
        key = (int(sid), attempt)
        stage_to_groups[key[0]].add(gid)
        expected = _pick(stage, "Number of Tasks", "numberOfTasks", "numTasks", default=None)
        if expected is not None and (not declared_only or key not in submitted_stages[gid]):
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
                    active_jobs.add(job_id)
                    job_stage_ids_by_group[gid_str][job_id]
                exec_id = props.get("spark.sql.execution.id")
                if exec_id is not None:
                    try:
                        sql_exec_by_group[gid_str].append(int(exec_id))
                        if job_id is not None:
                            job_execution_ids[job_id] = int(exec_id)
                    except ValueError:
                        pass
                for stage in event.get("Stage Infos", []):
                    key = record_stage_info(gid_str, stage, declared_only=True)
                    if key is not None and job_id is not None:
                        job_stage_ids_by_group[gid_str][job_id].add(key[0])
        elif kind == "SparkListenerStageSubmitted":
            stage = event.get("Stage Info", {})
            sid = _pick(stage, "Stage ID", "Stage Id", "stageId", default=None)
            if sid is not None:
                key = (int(sid), int(_pick(stage, "Stage Attempt ID", default=0)))
                # A JobStart DAG includes reused/skipped parents. Ownership comes
                # from submission, never from later jobs referencing the same ID.
                props = _property_map(event.get("Properties"))
                owner = props.get("spark.jobGroup.id")
                if "Properties" not in event:  # Older/minimal JSON fixtures.
                    owners = {
                        job_to_group[job]
                        for job in active_jobs
                        if int(sid) in job_stage_ids_by_group[job_to_group[job]][job]
                    }
                    owner = next(iter(owners)) if len(owners) == 1 else None
                stage_owners[key] = str(owner) if owner in requested else None
                for gid_str in ({str(owner)} & requested):
                    record_stage_info(gid_str, stage)
                    submitted_stages[gid_str].add(key)
                    for job in active_jobs:
                        if job_to_group[job] == gid_str and int(sid) in job_stage_ids_by_group[gid_str][job]:
                            submitted_by_job[job].add(key)
        elif kind == "SparkListenerStageCompleted":
            stage = event.get("Stage Info", {})
            sid = _pick(stage, "Stage ID", "Stage Id", "stageId", default=None)
            if sid is not None:
                key = (
                    int(sid),
                    int(_pick(stage, "Stage Attempt ID", "Stage Attempt Id", "stageAttemptId", default=0)),
                )
                owner = stage_owners.get(key)
                # Preserve evidence of malformed logs with a missing submission.
                groups = {owner} if owner else stage_to_groups.get(key[0], set())
                if key in stage_owners and owner is None:
                    groups = set()
                for gid_str in groups & requested:
                    completed_stages[gid_str].add(key)
                    record_stage_info(gid_str, stage)
                    failure = _pick(stage, "Failure Reason", "failureReason", default=None)
                    if failure:
                        failed_stages[gid_str].add(key)
                        stage_failure_messages[key] = str(failure)
        elif kind == "SparkListenerJobEnd":
            job_id = _pick(event, "Job ID", "jobId", default=None)
            if job_id is not None:
                job_id = int(job_id)
                active_jobs.discard(job_id)
                gid_str = job_to_group.get(job_id)
                if gid_str in requested:
                    result = event.get("Job Result", event.get("jobResult", {}))
                    if isinstance(result, dict):
                        exception = result.get("Exception") or {}
                        job_failure_messages[job_id] = str(exception.get("Message", ""))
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
        elif kind.endswith("SparkListenerSQLExecutionEnd"):
            eid = event.get("executionId")
            if eid is not None:
                sql_execution_errors[int(eid)] = event.get("errorMessage")
        elif kind == "SparkListenerTaskEnd":
            sid = _pick(event, "Stage ID", "Stage Id", default=None)
            if sid is None:
                continue
            attempt = int(_pick(event, "Stage Attempt ID", "Stage Attempt Id", "stageAttemptId", default=0))
            key = (int(sid), attempt)
            groups = (
                {stage_owners[key]} - {None}
                if key in stage_owners
                else stage_to_groups.get(int(sid), set())
            )
            if len(groups) != 1:
                continue
            gid_str = next(iter(groups))
            if gid_str not in requested:
                continue
            reason = event.get("Task End Reason")
            if isinstance(reason, dict):
                reason = reason.get("Reason")
            is_success = reason == "Success"

            task_info = event.get("Task Info") or {}
            metrics = event.get("Task Metrics") or {}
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
                "task_attempt": int(_pick(task_info, "Attempt", "attempt", default=0)),
                "speculative": bool(task_info.get("Speculative", False)),
                "end_reason": str(reason),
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
        # AQE may cancel an obsolete query-stage job after replanning. Require
        # explicit cancellation, a successful sibling job AND a successful SQL
        # end. Broadcast query-stage cancellation uses a job tag in Spark 3.5.
        cancelled_jobs = {
            job for job, result in failed_job_ends.items()
            if result == "JobFailed"
            and job_failure_messages.get(job, "").startswith(f"Job {job} cancelled")
            and not any(
                reason in job_failure_messages.get(job, "").lower()
                for reason in ("shut down", "job group", "all jobs")
            )
            and job in job_execution_ids
            and sql_execution_errors.get(job_execution_ids[job]) == ""
            and any(
                other != job
                and end in {"JobSucceeded", "Success"}
                and job_execution_ids.get(other) == job_execution_ids[job]
                for other, end in ended_jobs.items()
            )
        }
        failed_job_ends = {job: end for job, end in failed_job_ends.items() if job not in cancelled_jobs}
        if failed_job_ends:
            validation_errors.append(f"unsuccessful job-end results: {failed_job_ends}")
        for eid in exec_ids:
            if eid not in sql_execution_errors:
                validation_errors.append(f"SQL execution {eid} has no SQLExecutionEnd event")
            elif sql_execution_errors.get(eid):
                validation_errors.append(f"SQL execution {eid} ended with an error")

        group_stage_keys = (
            set(task_ends_by_stage.get(gid_str, {}))
            | set(stage_expected_tasks.get(gid_str, {}))
            | set(stage_names.get(gid_str, {}))
            | submitted_stages.get(gid_str, set())
            | completed_stages.get(gid_str, set())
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
            submitted = stage_key in submitted_stages.get(gid_str, set())
            skipped = not submitted and not stage_events and not completed
            stage_jobs = {job for job in started_jobs if stage_key in submitted_by_job[job]}
            cancelled = (
                failed_stage
                and bool(stage_jobs)
                and stage_jobs <= cancelled_jobs
                and "cancel" in stage_failure_messages.get(stage_key, "").lower()
            )
            superseded_attempt = any(
                later_key[0] == stage_key[0]
                and later_key[1] > stage_key[1]
                and later_key in completed_stages.get(gid_str, set())
                and later_key not in failed_stages.get(gid_str, set())
                for later_key in group_stage_keys
            )
            if not skipped and not submitted:
                validation_errors.append(f"stage {stage_key} has no stage-submitted event")
            if not skipped and not completed:
                validation_errors.append(f"stage {stage_key} has no stage-completed event")
            if failed_stage and not superseded_attempt and not cancelled:
                validation_errors.append(f"stage {stage_key} completed with a failure reason")
            if not skipped and expected is None:
                validation_errors.append(f"stage {stage_key} has no expected task count")
            elif completed and not failed_stage and len(indexes) != expected:
                validation_errors.append(
                    f"stage {stage_key} task count mismatch: parsed={len(indexes)} expected={expected}"
                )
            durations_stage = sorted(int(task["duration_ms"]) for task in successful)
            median_stage = float(statistics.median(durations_stage)) if durations_stage else None
            stage_values = {
                key: value
                for key, value in (stage_events[0].items() if stage_events else [])
                if key not in {
                    "success", "task_index", "task_id", "duration_ms", "task_attempt",
                    "speculative", "end_reason",
                }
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
                    "stage_submitted": submitted,
                    "stage_skipped": skipped,
                    "stage_cancelled": cancelled,
                    "superseded_attempt": superseded_attempt,
                    "status": (
                        "SKIPPED" if skipped else "CANCELLED" if cancelled
                        else "SUPERSEDED" if superseded_attempt else "FAILED" if failed_stage
                        else "COMPLETED" if completed else "INCOMPLETE"
                    ),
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
                    for key in submitted_by_job[job_id]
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
            # Empty-stage jobs are real Spark jobs (e.g. empty RDD actions).
            # DAG-only parent stages contribute no new work to this job.
            task_count_match = parsed_count == expected_count and all(
                stage_metrics[f"{key[0]}:{key[1]}"]["status"]
                in {"COMPLETED", "SUPERSEDED"}
                for key in submitted_by_job[job_id]
            )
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
                "cancelled_with_successful_sql": job_id in cancelled_jobs,
                "skipped_stage_ids": sorted(
                    stage_ids - {key[0] for key in submitted_by_job[job_id]}
                ),
            }

        failed_attempts = []
        all_attempts = []
        for key, attempts in task_ends_by_stage.get(gid_str, {}).items():
            all_attempts.extend(attempts)
            successful_indexes = {
                task["task_index"] for task in attempts
                if task["success"] and task["task_index"] is not None
            }
            for task in attempts:
                if task["success"]:
                    continue
                exemption = None
                if task["end_reason"] == "TaskKilled":
                    if stage_metrics[f"{key[0]}:{key[1]}"]["stage_cancelled"]:
                        exemption = "accepted_cancelled_stage"
                    elif task["speculative"] and task["task_index"] in successful_indexes:
                        exemption = "successful_speculative_duplicate"
                failed_attempts.append({
                    field: task[field] for field in (
                        "stage_id", "stage_attempt_id", "task_index", "task_id",
                        "task_attempt", "speculative", "end_reason",
                    )
                } | {"timing_exemption": exemption})
        non_exempt_failures = sum(task["timing_exemption"] is None for task in failed_attempts)
        task_attempts = {
            "failed_count": len(failed_attempts),
            "non_exempt_failed_count": non_exempt_failures,
            "exempt_killed_count": len(failed_attempts) - non_exempt_failures,
            "retried_task_attempt_count": sum(
                task["task_attempt"] > 0 and not task["speculative"] for task in all_attempts
            ),
            "speculative_task_attempt_count": sum(task["speculative"] for task in all_attempts),
            "retried_stage_attempt_count": sum(
                key[1] > 0 for key in submitted_stages.get(gid_str, set())
            ),
            "failed_attempts": failed_attempts,
        }
        results[gid_str] = {
            "status": "CAPTURED" if not validation_errors else "INCOMPLETE",
            "jobs_started": len(started_jobs),
            "jobs_ended": len(ended_jobs),
            "jobs": len(started_jobs),
            "job_task_counts": job_task_counts,
            "successful_tasks": len(gtasks),
            "failed_tasks": failed_by_group.get(gid_str, 0),
            "task_attempts": task_attempts,
            "timing_status": (
                "EXCLUDED_INCOMPLETE" if validation_errors
                else "EXCLUDED_FAILED_TASK_ATTEMPTS" if non_exempt_failures
                else "ELIGIBLE_WITH_EXPECTED_TASK_KILLS" if failed_attempts
                else "ELIGIBLE_WITH_STAGE_RETRIES" if task_attempts["retried_stage_attempt_count"]
                else "ELIGIBLE_WITH_SPECULATIVE_ATTEMPTS" if task_attempts["speculative_task_attempt_count"]
                else "ELIGIBLE_CLEAN"
            ),
            "cancelled_jobs": sorted(cancelled_jobs),
            "skipped_stage_attempts": [key for key, stage in stage_metrics.items() if stage["stage_skipped"]],
            "task_metrics_scope": "successful task attempts owned at StageSubmitted, including retry/zombie work; failed tasks counted separately",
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
