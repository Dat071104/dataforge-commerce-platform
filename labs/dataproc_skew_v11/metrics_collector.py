"""Real Spark History/REST API JSON parser and distributed metrics collector.

The parser is pure Python and network-free for unit testing; only
``collect_live_job_metrics`` performs HTTP reads against the Spark driver UI or
History Server REST API (``/api/v1/applications/<app>/stages`` and
``/stages/<stageId>/<attemptId>/taskList``).
"""

from __future__ import annotations

import json
import math
import statistics
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Iterable, Mapping, Sequence
from typing import Any

_SUCCESS_TASK_STATUSES = frozenset(
    {"SUCCESS", "SUCCEEDED", "COMPLETE", "COMPLETED", "FINISHED"}
)


class MetricsCollectorError(RuntimeError):
    """Raised when Spark REST payloads are malformed or unavailable."""


def _decode_json(payload: Any) -> Any:
    if isinstance(payload, (bytes, bytearray)):
        try:
            payload = payload.decode("utf-8-sig")
        except UnicodeDecodeError as exc:
            raise MetricsCollectorError(f"invalid UTF-8 payload: {exc}") from exc
    if isinstance(payload, str):
        try:
            return json.loads(payload)
        except json.JSONDecodeError as exc:
            raise MetricsCollectorError(f"invalid JSON payload: {exc}") from exc
    return payload


def parse_stage_list(payload: Any) -> list[dict[str, Any]]:
    """Parse a Spark REST ``/stages`` JSON array (or ``{"stages": [...]}``)."""
    decoded = _decode_json(payload)
    if isinstance(decoded, Mapping):
        decoded = decoded.get("stages")
    if not isinstance(decoded, Sequence) or isinstance(decoded, (str, bytes, bytearray)):
        raise MetricsCollectorError("stage payload must be a JSON array")
    stages: list[dict[str, Any]] = []
    for index, entry in enumerate(decoded):
        if not isinstance(entry, Mapping):
            raise MetricsCollectorError(f"stage entry {index} must be a JSON object")
        stages.append(dict(entry))
    return stages


def parse_task_list(payload: Any) -> list[dict[str, Any]]:
    """Parse a Spark REST ``taskList`` JSON array (or wrapped task payload)."""
    decoded = _decode_json(payload)
    if isinstance(decoded, Mapping):
        for key in ("tasks", "taskList"):
            if key in decoded:
                decoded = decoded.get(key)
                break
    if not isinstance(decoded, Sequence) or isinstance(decoded, (str, bytes, bytearray)):
        raise MetricsCollectorError("task payload must be a JSON array")
    tasks: list[dict[str, Any]] = []
    for index, entry in enumerate(decoded):
        if not isinstance(entry, Mapping):
            raise MetricsCollectorError(f"task entry {index} must be a JSON object")
        tasks.append(dict(entry))
    return tasks


def _as_int(value: Any, *, field: str) -> int:
    if value is None or value == "":
        return 0
    if isinstance(value, bool):
        raise MetricsCollectorError(f"{field} must be numeric, got boolean")
    try:
        return int(value)
    except (TypeError, ValueError) as exc:
        raise MetricsCollectorError(f"{field} must be numeric, got {value!r}") from exc


def _optional_int(mapping: Mapping[str, Any], key: str) -> int | None:
    if key not in mapping or mapping.get(key) is None:
        return None
    return _as_int(mapping.get(key), field=key)


def _task_metrics(task: Mapping[str, Any]) -> Mapping[str, Any]:
    metrics = task.get("taskMetrics")
    return metrics if isinstance(metrics, Mapping) else {}


def _shuffle_read(task: Mapping[str, Any]) -> Mapping[str, Any]:
    metrics = _task_metrics(task).get("shuffleReadMetrics")
    return metrics if isinstance(metrics, Mapping) else {}


def _shuffle_write(task: Mapping[str, Any]) -> Mapping[str, Any]:
    metrics = _task_metrics(task).get("shuffleWriteMetrics")
    return metrics if isinstance(metrics, Mapping) else {}


def _task_duration_ms(task: Mapping[str, Any]) -> int | None:
    duration = task.get("duration")
    if duration is not None:
        return _as_int(duration, field="task.duration")
    executor_run_time = _task_metrics(task).get("executorRunTime")
    if executor_run_time is not None:
        return _as_int(executor_run_time, field="task.taskMetrics.executorRunTime")
    return None


def _is_successful_task(task: Mapping[str, Any]) -> bool:
    """Return True unless the task status explicitly marks failure/abort."""
    status_raw = task.get("status")
    if status_raw is None:
        return True
    status = str(status_raw).strip().upper()
    return not status or status in _SUCCESS_TASK_STATUSES


def _successful_task_durations(tasks: Sequence[Mapping[str, Any]]) -> list[float]:
    durations: list[float] = []
    for task in tasks:
        if not _is_successful_task(task):
            continue
        duration = _task_duration_ms(task)
        if duration is not None and duration >= 0:
            durations.append(float(duration))
    return durations


def compute_task_duration_summary(durations_ms: Iterable[float | int]) -> dict[str, Any]:
    """Return count, p50, p95, max and max/median task duration skew ratio."""
    values = sorted(float(value) for value in durations_ms if float(value) >= 0)
    if not values:
        return {
            "count": 0,
            "p50_ms": None,
            "p95_ms": None,
            "max_ms": None,
            "min_ms": None,
            "max_to_median_ratio": None,
        }
    median = float(statistics.median(values))
    p95_index = max(1, math.ceil(0.95 * len(values))) - 1
    maximum = values[-1]
    if median > 0:
        ratio = round(maximum / median, 2)
    elif maximum == 0.0:
        ratio = 1.0
    else:
        # Sub-millisecond stages report median 0 ms: use a 1 ms floor so the
        # ratio stays a finite positive number instead of None.
        ratio = round(maximum / 1.0, 2)
    return {
        "count": len(values),
        "p50_ms": round(median, 3),
        "p95_ms": round(values[p95_index], 3),
        "max_ms": round(maximum, 3),
        "min_ms": round(values[0], 3),
        "max_to_median_ratio": ratio,
    }


def compute_gc_ratio_pct(jvm_gc_time_ms: int, executor_run_time_ms: int) -> float:
    """Return executor JVM GC time as a percentage of executor run time."""
    if executor_run_time_ms <= 0:
        return 0.0
    return round((jvm_gc_time_ms / executor_run_time_ms) * 100.0, 3)


def _sum_task_field(
    tasks: Sequence[Mapping[str, Any]],
    getter: Any,
) -> int:
    total = 0
    for task in tasks:
        value = getter(task)
        if value is not None:
            total += _as_int(value, field="task metric")
    return total


def summarize_stage(
    stage: Mapping[str, Any], tasks: Sequence[Mapping[str, Any]] | None = None
) -> dict[str, Any]:
    """Summarize one Spark stage using stage metrics and task-level fallback."""
    task_rows = [dict(task) for task in (tasks or [])]
    # Task-level byte/spill/GC fallback sums exclude FAILED/KILLED attempts,
    # consistent with the duration summary below.
    successful_task_rows = [task for task in task_rows if _is_successful_task(task)]
    stage_id = _as_int(stage.get("stageId"), field="stageId")
    attempt_id = _as_int(stage.get("attemptId", 0), field="attemptId")
    name = str(stage.get("name", ""))
    status = str(stage.get("status", ""))

    task_remote = _sum_task_field(
        successful_task_rows,
        lambda task: _optional_int(_shuffle_read(task), "remoteBytesRead"),
    )
    task_local = _sum_task_field(
        successful_task_rows,
        lambda task: _optional_int(_shuffle_read(task), "localBytesRead"),
    )
    task_remote_to_disk = _sum_task_field(
        successful_task_rows,
        lambda task: _optional_int(_shuffle_read(task), "remoteBytesReadToDisk"),
    )
    task_write = _sum_task_field(
        successful_task_rows,
        lambda task: _optional_int(_shuffle_write(task), "bytesWritten"),
    )
    task_memory_spill = _sum_task_field(
        successful_task_rows,
        lambda task: _optional_int(_task_metrics(task), "memoryBytesSpilled"),
    )
    task_disk_spill = _sum_task_field(
        successful_task_rows,
        lambda task: _optional_int(_task_metrics(task), "diskBytesSpilled"),
    )
    task_gc = _sum_task_field(
        successful_task_rows,
        lambda task: _optional_int(_task_metrics(task), "jvmGcTime"),
    )
    task_executor_run = _sum_task_field(
        successful_task_rows,
        lambda task: _optional_int(_task_metrics(task), "executorRunTime"),
    )

    stage_remote = _optional_int(stage, "shuffleRemoteBytesRead")
    stage_local = _optional_int(stage, "shuffleLocalBytesRead")
    stage_remote_to_disk = _optional_int(stage, "shuffleRemoteBytesReadToDisk")
    stage_read = _optional_int(stage, "shuffleReadBytes")
    remote_bytes = stage_remote if stage_remote is not None else task_remote
    local_bytes = stage_local if stage_local is not None else task_local
    remote_to_disk = (
        stage_remote_to_disk if stage_remote_to_disk is not None else task_remote_to_disk
    )
    if stage_read is None:
        shuffle_read_bytes = remote_bytes + local_bytes
    else:
        shuffle_read_bytes = stage_read
    shuffle_write_bytes = _optional_int(stage, "shuffleWriteBytes")
    if shuffle_write_bytes is None:
        shuffle_write_bytes = task_write
    memory_spilled = _optional_int(stage, "memoryBytesSpilled")
    if memory_spilled is None:
        memory_spilled = task_memory_spill
    disk_spilled = _optional_int(stage, "diskBytesSpilled")
    if disk_spilled is None:
        disk_spilled = task_disk_spill
    jvm_gc_time_ms = _optional_int(stage, "jvmGcTime")
    if jvm_gc_time_ms is None:
        jvm_gc_time_ms = task_gc
    executor_run_time_ms = _optional_int(stage, "executorRunTime")
    if executor_run_time_ms is None:
        executor_run_time_ms = task_executor_run
    num_tasks = _optional_int(stage, "numTasks")
    if num_tasks is None:
        num_tasks = len(task_rows)

    task_duration = compute_task_duration_summary(_successful_task_durations(task_rows))
    return {
        "stage_id": stage_id,
        "attempt_id": attempt_id,
        "name": name,
        "status": status,
        "num_tasks": num_tasks,
        "shuffle_read_bytes": shuffle_read_bytes,
        "shuffle_remote_bytes_read": remote_bytes,
        "shuffle_local_bytes_read": local_bytes,
        "shuffle_remote_bytes_read_to_disk": remote_to_disk,
        "shuffle_write_bytes": shuffle_write_bytes,
        "memory_bytes_spilled": memory_spilled,
        "disk_bytes_spilled": disk_spilled,
        "executor_run_time_ms": executor_run_time_ms,
        "jvm_gc_time_ms": jvm_gc_time_ms,
        "gc_time_ratio_pct": compute_gc_ratio_pct(jvm_gc_time_ms, executor_run_time_ms),
        "task_duration_ms": task_duration,
    }


def _normalize_stages(
    stages: Sequence[Mapping[str, Any]], stage_ids: Iterable[int] | None
) -> list[dict[str, Any]]:
    wanted: set[int] | None = None
    if stage_ids is not None:
        wanted = {_as_int(stage_id, field="stage_id") for stage_id in stage_ids}
    latest: dict[int, dict[str, Any]] = {}
    for stage in stages:
        stage_id = _as_int(stage.get("stageId"), field="stageId")
        if wanted is not None and stage_id not in wanted:
            continue
        attempt_id = _as_int(stage.get("attemptId", 0), field="attemptId")
        prior = latest.get(stage_id)
        if prior is None or attempt_id >= _as_int(prior.get("attemptId", 0), field="attemptId"):
            latest[stage_id] = dict(stage)
    return [latest[stage_id] for stage_id in sorted(latest)]


def _lookup_tasks(
    tasks_by_stage: Mapping[Any, Any] | None, stage_id: int, attempt_id: int
) -> list[dict[str, Any]] | None:
    if not tasks_by_stage:
        return None
    for key in (
        (stage_id, attempt_id),
        f"{stage_id}:{attempt_id}",
        str(stage_id),
        stage_id,
    ):
        if key in tasks_by_stage:
            raw = tasks_by_stage[key]
            if raw is None:
                return []
            if isinstance(raw, Mapping):
                raw = raw.get("tasks", raw.get("taskList", raw))
            return parse_task_list(raw)
    return None


def aggregate_job_metrics(
    stages_payload: Any,
    tasks_by_stage: Mapping[Any, Any] | None = None,
    *,
    stage_ids: Iterable[int] | None = None,
    select_skew_stage_id: int | None = None,
) -> dict[str, Any]:
    """Aggregate Spark REST stage/task data into distributed job metrics."""
    stages = _normalize_stages(parse_stage_list(stages_payload), stage_ids)
    summaries: list[dict[str, Any]] = []
    all_durations: list[float] = []
    for stage in stages:
        stage_id = _as_int(stage.get("stageId"), field="stageId")
        attempt_id = _as_int(stage.get("attemptId", 0), field="attemptId")
        tasks = _lookup_tasks(tasks_by_stage, stage_id, attempt_id)
        summary = summarize_stage(stage, tasks)
        summaries.append(summary)
        all_durations.extend(_successful_task_durations(tasks or []))

    total_shuffle_read = sum(int(item["shuffle_read_bytes"]) for item in summaries)
    total_remote = sum(int(item["shuffle_remote_bytes_read"]) for item in summaries)
    total_local = sum(int(item["shuffle_local_bytes_read"]) for item in summaries)
    total_remote_to_disk = sum(
        int(item["shuffle_remote_bytes_read_to_disk"]) for item in summaries
    )
    total_shuffle_write = sum(int(item["shuffle_write_bytes"]) for item in summaries)
    total_memory_spilled = sum(int(item["memory_bytes_spilled"]) for item in summaries)
    total_disk_spilled = sum(int(item["disk_bytes_spilled"]) for item in summaries)
    total_executor_run = sum(int(item["executor_run_time_ms"]) for item in summaries)
    total_gc = sum(int(item["jvm_gc_time_ms"]) for item in summaries)

    skew_stage: dict[str, Any] | None = None
    selection = "none"
    if select_skew_stage_id is not None:
        for item in summaries:
            if item["stage_id"] == select_skew_stage_id:
                skew_stage = item
                selection = "explicit_stage_id"
                break
        if skew_stage is None:
            raise MetricsCollectorError(
                f"select_skew_stage_id={select_skew_stage_id} not present in selected stages"
            )
    elif summaries:
        with_tasks = [
            item
            for item in summaries
            if isinstance(item.get("task_duration_ms"), Mapping)
            and int(item["task_duration_ms"].get("count") or 0) > 0
        ]
        candidates = with_tasks or summaries
        with_shuffle = [item for item in candidates if int(item["shuffle_read_bytes"]) > 0]
        if with_shuffle:
            skew_stage = max(
                with_shuffle,
                key=lambda item: (int(item["shuffle_read_bytes"]), int(item["stage_id"])),
            )
            selection = "largest_shuffle_read_bytes"
        else:
            skew_stage = max(
                candidates,
                key=lambda item: (
                    float((item.get("task_duration_ms") or {}).get("max_ms") or 0.0),
                    int(item["stage_id"]),
                ),
            )
            selection = "largest_max_task_duration"

    skew_task_summary = (
        dict(skew_stage["task_duration_ms"])
        if skew_stage is not None and isinstance(skew_stage.get("task_duration_ms"), Mapping)
        else compute_task_duration_summary([])
    )
    whole_job_summary = compute_task_duration_summary(all_durations)

    return {
        "stage_count": len(summaries),
        "selected_stage_ids": [int(item["stage_id"]) for item in summaries],
        "shuffle_read_bytes": total_shuffle_read,
        "shuffle_remote_bytes_read": total_remote,
        "shuffle_local_bytes_read": total_local,
        "shuffle_remote_bytes_read_to_disk": total_remote_to_disk,
        "shuffle_write_bytes": total_shuffle_write,
        "memory_bytes_spilled": total_memory_spilled,
        "disk_bytes_spilled": total_disk_spilled,
        "executor_run_time_ms": total_executor_run,
        "jvm_gc_time_ms": total_gc,
        "gc_time_ratio_pct": compute_gc_ratio_pct(total_gc, total_executor_run),
        "stages": summaries,
        "stage_task_skew": {
            "stage_id": skew_stage["stage_id"] if skew_stage is not None else None,
            "selection": selection,
            "task_duration_ms": skew_task_summary,
        },
        "task_duration_p50_ms": skew_task_summary.get("p50_ms"),
        "task_duration_p95_ms": skew_task_summary.get("p95_ms"),
        "task_duration_max_ms": skew_task_summary.get("max_ms"),
        "task_max_to_median_ratio": skew_task_summary.get("max_to_median_ratio"),
        "whole_job_task_duration_ms": whole_job_summary,
    }


def _http_get_json(url: str, timeout: float) -> Any:
    request = urllib.request.Request(url, headers={"Accept": "application/json"})
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:  # noqa: S310
            payload = response.read()
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        raise MetricsCollectorError(f"unable to fetch Spark REST JSON from {url}: {exc}") from exc
    return _decode_json(payload)


def collect_live_job_metrics(
    base_url: str,
    application_id: str,
    *,
    stage_ids: Iterable[int] | None = None,
    select_skew_stage_id: int | None = None,
    timeout: float = 30.0,
    http_get: Any | None = None,
) -> dict[str, Any]:
    """Fetch Spark REST API stage/task JSON and aggregate real job metrics."""
    getter = http_get or _http_get_json
    base = base_url.rstrip("/")
    app = urllib.parse.quote(application_id, safe="")
    stages_payload = getter(f"{base}/api/v1/applications/{app}/stages", timeout)
    selected = _normalize_stages(parse_stage_list(stages_payload), stage_ids)
    tasks_by_stage: dict[tuple[int, int], list[dict[str, Any]]] = {}
    for stage in selected:
        stage_id = _as_int(stage.get("stageId"), field="stageId")
        attempt_id = _as_int(stage.get("attemptId", 0), field="attemptId")
        if str(stage.get("status", "")).upper() == "SKIPPED":
            # AQE can skip whole stages; Spark REST returns 404 for their
            # taskList, and there are no tasks to aggregate.
            tasks_by_stage[(stage_id, attempt_id)] = []
            continue
        num_tasks = _optional_int(stage, "numTasks") or 0
        length = max(10000, num_tasks * 2)
        tasks_url = (
            f"{base}/api/v1/applications/{app}/stages/"
            f"{stage_id}/{attempt_id}/taskList?offset=0&length={length}"
        )
        tasks_by_stage[(stage_id, attempt_id)] = parse_task_list(getter(tasks_url, timeout))
    return aggregate_job_metrics(
        selected,
        tasks_by_stage,
        stage_ids=stage_ids,
        select_skew_stage_id=select_skew_stage_id,
    )
