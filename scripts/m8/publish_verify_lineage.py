"""Verify and publish sanitized OpenLineage CI fixture events to Marquez."""

from __future__ import annotations

import argparse
import json
import os
import sys
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

from dataforge.soak.m8_lineage import CI_FIXTURE_NAMESPACE, TASK_DATASETS

DAG_ID = "dataforge_daily_platform"
JOB_NAMESPACE = "dataforge_m8_ci_fixture"


def _read_events(path: Path) -> list[dict[str, Any]]:
    raw = path.read_text(encoding="utf-8")
    try:
        decoded = json.loads(raw)
    except json.JSONDecodeError:
        decoded = [json.loads(line) for line in raw.splitlines() if line.strip()]
    if isinstance(decoded, dict):
        return [decoded]
    if not isinstance(decoded, list) or not all(isinstance(item, dict) for item in decoded):
        raise ValueError("OpenLineage transport output must contain event objects")
    return decoded


def _airflow_facet(event: dict[str, Any]) -> dict[str, Any]:
    facets = ((event.get("run") or {}).get("facets") or {})
    airflow = facets.get("airflow") or facets.get("airflowDagRun")
    if not isinstance(airflow, dict):
        raise ValueError(
            f"event is missing the Airflow run facet: type={event.get('eventType')!r}, "
            f"run facet keys={sorted(facets)}"
        )
    return airflow


def _sanitize_airflow_facet(facet: dict[str, Any]) -> dict[str, Any]:
    safe: dict[str, Any] = {}
    for key in ("_producer", "_schemaURL", "dag", "dagRun", "task", "taskInstance"):
        value = facet.get(key)
        if key.startswith("_") and isinstance(value, str):
            safe[key] = value
        elif isinstance(value, dict):
            safe[key] = {
                item_key: item_value
                for item_key, item_value in value.items()
                if item_key in {
                    "dag_id", "dag_run_id", "run_id", "task_id", "logical_date", "run_type",
                    "operator", "try_number", "map_index", "owner"
                }
                and isinstance(item_value, (str, int, float, bool, type(None)))
            }
    return safe


def _sanitize_event(event: dict[str, Any]) -> dict[str, Any]:
    airflow = _sanitize_airflow_facet(_airflow_facet(event))
    run = event.get("run") or {}
    job = event.get("job") or {}
    facet_key = "airflow" if "airflow" in (run.get("facets") or {}) else "airflowDagRun"
    return {
        "eventType": event.get("eventType"),
        "eventTime": event.get("eventTime"),
        "producer": event.get("producer"),
        "schemaURL": event.get("schemaURL"),
        "run": {"runId": run.get("runId"), "facets": {facet_key: airflow}},
        "job": {
            "namespace": job.get("namespace"),
            "name": job.get("name"),
            "facets": {},
        },
        "inputs": [
            {"namespace": item.get("namespace"), "name": item.get("name"), "facets": {}}
            for item in event.get("inputs") or []
        ],
        "outputs": [
            {"namespace": item.get("namespace"), "name": item.get("name"), "facets": {}}
            for item in event.get("outputs") or []
        ],
    }


def _event_task(event: dict[str, Any]) -> tuple[str, str, str]:
    airflow = _airflow_facet(event)
    dag = airflow.get("dag") or {}
    dag_run = airflow.get("dagRun") or {}
    task = airflow.get("task") or airflow.get("taskInstance") or {}
    dag_id = str(dag.get("dag_id") or "")
    task_id = str(task.get("task_id") or "")
    dag_run_id = str(dag_run.get("dag_run_id") or dag_run.get("run_id") or "")
    return dag_id, task_id, dag_run_id


def _verify_events(events: list[dict[str, Any]], *, expected_dag_run_id: str) -> dict[str, Any]:
    if not expected_dag_run_id:
        raise ValueError("expected fixture DAG run ID is required")
    task_events: dict[str, set[str]] = {task_id: set() for task_id in TASK_DATASETS}
    task_run_ids: dict[str, set[str]] = {task_id: set() for task_id in TASK_DATASETS}
    observed_edges: set[tuple[str, str, str]] = set()
    dag_run_ids: set[str] = set()
    dag_events: set[str] = set()
    run_owners: dict[str, str] = {}
    for event in events:
        event_type = str(event.get("eventType", ""))
        if event_type not in {"START", "COMPLETE", "FAIL"}:
            continue
        airflow = _airflow_facet(event)
        dag, task_id, dag_run_id = _event_task(event)
        if dag != DAG_ID or dag_run_id != expected_dag_run_id:
            raise ValueError("OpenLineage event does not identify the expected DAG run")
        dag_run_ids.add(dag_run_id)
        job = event.get("job") or {}
        expected_job = f"{DAG_ID}.{task_id}" if task_id else DAG_ID
        if job.get("namespace") != JOB_NAMESPACE or job.get("name") != expected_job:
            raise ValueError("OpenLineage job identity differs from the Airflow facet")
        if not task_id:
            dag_events.add(event_type)
            continue
        if task_id not in task_events:
            raise ValueError("unexpected fixture task identity")
        run_id = str((event.get("run") or {}).get("runId") or "")
        if not run_id:
            raise ValueError(f"task event {task_id!r} omitted its OpenLineage run ID")
        if run_id in run_owners and run_owners[run_id] != task_id:
            raise ValueError("OpenLineage run ID reused across tasks")
        run_owners[run_id] = task_id
        task_run_ids[task_id].add(run_id)
        task_events[task_id].add(event_type)
        for direction in ("inputs", "outputs"):
            for dataset in event.get(direction, []) or []:
                if dataset.get("namespace") != CI_FIXTURE_NAMESPACE:
                    continue
                observed_edges.add((task_id, direction, str(dataset.get("name", ""))))
        if not (airflow.get("task") or airflow.get("taskInstance")):
            raise ValueError(f"task event {task_id!r} omitted its Airflow task facet")

    missing_tasks = [
        task_id
        for task_id, types in task_events.items()
        if not ({"START", "COMPLETE"} <= types) or "FAIL" in types or len(task_run_ids[task_id]) != 1
    ]
    if missing_tasks:
        raise ValueError(f"tasks lack START/COMPLETE events: {missing_tasks}")
    if len(dag_run_ids) != 1:
        raise ValueError(f"expected one matching DAG run id, found {sorted(dag_run_ids)}")
    # Airflow's dags test creates the run already RUNNING; the provider emits its
    # DAG COMPLETE but no DAG START. Every task still requires both lifecycle events.
    if "COMPLETE" not in dag_events:
        raise ValueError("DAG run lacks a COMPLETE event")

    expected_edges = {
        (task_id, "inputs", name)
        for task_id, edge in TASK_DATASETS.items()
        for name in edge.inputs
    } | {
        (task_id, "outputs", name)
        for task_id, edge in TASK_DATASETS.items()
        for name in edge.outputs
    }
    missing_edges = sorted(expected_edges - observed_edges)
    if missing_edges:
        raise ValueError(f"expected CI fixture dataset edges are missing: {missing_edges}")

    return {
        "dag_id": DAG_ID,
        "dag_run_id": next(iter(dag_run_ids)),
        "task_count": len(task_events),
        "event_count": len(events),
        "edge_count": len(observed_edges),
        "fixture_namespace": CI_FIXTURE_NAMESPACE,
        "label": "CI_FIXTURE lineage",
    }


def _post_event(api_url: str, event: dict[str, Any]) -> None:
    request = urllib.request.Request(
        api_url,
        data=json.dumps(event, separators=(",", ":")).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(request, timeout=20) as response:
            if not 200 <= response.status < 300:
                raise RuntimeError(f"Marquez rejected OpenLineage event with HTTP {response.status}")
    except urllib.error.HTTPError as exc:
        raise RuntimeError(f"Marquez rejected OpenLineage event with HTTP {exc.code}") from exc


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--events", type=Path, required=True)
    parser.add_argument("--sanitized-output", type=Path, required=True)
    parser.add_argument("--summary-output", type=Path, required=True)
    parser.add_argument("--expected-dag-run-file", type=Path, required=True)
    parser.add_argument("--marquez-api", default=os.environ.get("M8_MARQUEZ_API_URL", ""))
    args = parser.parse_args()
    try:
        events = _read_events(args.events)
        summary = _verify_events(events, expected_dag_run_id=args.expected_dag_run_file.read_text(encoding="utf-8").strip())
        sanitized = [_sanitize_event(event) for event in events]
        if args.marquez_api:
            for event in sanitized:
                _post_event(args.marquez_api, event)
        args.sanitized_output.parent.mkdir(parents=True, exist_ok=True)
        args.sanitized_output.write_text(
            "".join(json.dumps(event, sort_keys=True) + "\n" for event in sanitized),
            encoding="utf-8",
        )
        args.summary_output.parent.mkdir(parents=True, exist_ok=True)
        args.summary_output.write_text(json.dumps(summary, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        print(json.dumps(summary, sort_keys=True))
        return 0
    except Exception as exc:
        print(f"M8 lineage verification failed: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
