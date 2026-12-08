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
    """Aggregate task, shuffle, spill, GC, and adaptive-plan metrics per job group."""
    requested = {str(gid) for gid in group_ids}
    stage_to_groups: dict[int, set[str]] = defaultdict(set)
    tasks_by_group: dict[str, list[dict[str, int]]] = defaultdict(list)
    failed_by_group: dict[str, int] = defaultdict(int)
    jobs_by_group: dict[str, int] = defaultdict(int)
    sql_exec_by_group: dict[str, list[int]] = defaultdict(list)
    adaptive_plans: dict[int, str] = {}
    initial_plans: dict[int, str] = {}

    for event in events:
        kind = str(event.get("Event", ""))
        if kind == "SparkListenerJobStart":
            props = _property_map(event.get("Properties"))
            gid = props.get("spark.jobGroup.id")
            if gid in requested:
                gid_str = str(gid)
                jobs_by_group[gid_str] += 1
                exec_id = props.get("spark.sql.execution.id")
                if exec_id is not None:
                    try:
                        sql_exec_by_group[gid_str].append(int(exec_id))
                    except ValueError:
                        pass
                for stage in event.get("Stage Infos", []):
                    sid = _pick(stage, "Stage ID", "stageId", default=None)
                    if sid is not None:
                        stage_to_groups[int(sid)].add(gid_str)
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
            if reason not in (None, "Success"):
                failed_by_group[gid_str] += 1
                continue

            task_info = event.get("Task Info", {})
            metrics = event.get("Task Metrics", {})
            shuffle_read = metrics.get("Shuffle Read Metrics", {})
            shuffle_write = metrics.get("Shuffle Write Metrics", {})
            input_m = metrics.get("Input Metrics", {})
            output_m = metrics.get("Output Metrics", {})
            launch = int(_pick(task_info, "Launch Time", "launchTime", default=0))
            finish = int(_pick(task_info, "Finish Time", "finishTime", default=0))
            duration = int(_pick(task_info, "Duration", "duration", default=max(0, finish - launch)))

            tasks_by_group[gid_str].append(
                {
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
            )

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
        results[gid_str] = {
            "status": "CAPTURED" if gtasks else "NOT_AVAILABLE",
            "jobs": jobs_by_group.get(gid_str, 0),
            "successful_tasks": len(gtasks),
            "failed_tasks": failed_by_group.get(gid_str, 0),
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
