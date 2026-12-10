"""Offline verifier tests for OpenLineage IDs, lifecycle events, and fixture edges."""

from __future__ import annotations

import pytest

from dataforge.soak.m8_lineage import CI_FIXTURE_NAMESPACE, TASK_DATASETS
from scripts.m8.publish_verify_lineage import _sanitize_event, _verify_events

DAG_ID = "dataforge_daily_platform"
DAG_RUN_ID = "manual__m8_ci_fixture"


def _event(event_type: str, task_id: str | None = None) -> dict[str, object]:
    airflow: dict[str, object] = {
        "dag": {"dag_id": DAG_ID, "owner": "ci_fixture"},
        "dagRun": {"run_id": DAG_RUN_ID, "run_type": "manual"},
        "unapproved_field": "discarded",
    }
    job_name = DAG_ID
    inputs: list[dict[str, str]] = []
    outputs: list[dict[str, str]] = []
    if task_id is not None:
        airflow["task"] = {"task_id": task_id, "operator": "_PythonDecoratedOperator"}
        job_name = f"{DAG_ID}.{task_id}"
        edges = TASK_DATASETS[task_id]
        inputs = [{"namespace": CI_FIXTURE_NAMESPACE, "name": name} for name in edges.inputs]
        outputs = [{"namespace": CI_FIXTURE_NAMESPACE, "name": name} for name in edges.outputs]
    return {
        "eventType": event_type,
        "eventTime": "2026-12-10T00:00:00Z",
        "producer": "ci-fixture",
        "schemaURL": "urn:openlineage:test",
        "run": {
            "runId": f"task-run-{task_id or 'dag'}",
            "facets": {"airflow" if task_id else "airflowDagRun": airflow},
        },
        "job": {"namespace": "dataforge_m8_ci_fixture", "name": job_name, "facets": {}},
        "inputs": inputs,
        "outputs": outputs,
    }


def test_verifier_requires_all_daily_task_edges_and_matching_run_ids() -> None:
    events = [_event("COMPLETE")]
    for task_id in TASK_DATASETS:
        events.extend((_event("START", task_id), _event("COMPLETE", task_id)))
    summary = _verify_events(events, expected_dag_run_id=DAG_RUN_ID)
    assert summary["dag_id"] == DAG_ID
    assert summary["dag_run_id"] == DAG_RUN_ID
    assert summary["task_count"] == len(TASK_DATASETS)
    assert summary["edge_count"] > 0
    assert summary["label"] == "CI_FIXTURE lineage"
    with pytest.raises(ValueError, match="DAG run lacks a COMPLETE"):
        _verify_events(events[1:], expected_dag_run_id=DAG_RUN_ID)


def test_sanitizer_drops_unapproved_facet_fields_and_keeps_fixture_ids() -> None:
    event = _event("COMPLETE", "dbt_candidate_build")
    sanitized = _sanitize_event(event)
    airflow = sanitized["run"]["facets"]["airflow"]
    assert "unapproved_field" not in airflow
    assert airflow["dag"]["dag_id"] == DAG_ID
    assert airflow["task"]["task_id"] == "dbt_candidate_build"
    assert all(dataset["namespace"] == CI_FIXTURE_NAMESPACE for dataset in sanitized["inputs"])


def test_dag_facet_and_run_id_survive_sanitization() -> None:
    sanitized = _sanitize_event(_event("START"))
    assert sanitized["run"]["facets"]["airflowDagRun"]["dagRun"]["run_id"] == DAG_RUN_ID


def test_task_lifecycle_requires_the_same_openlineage_run_id() -> None:
    events = [_event("COMPLETE")]
    for task_id in TASK_DATASETS:
        events.extend((_event("START", task_id), _event("COMPLETE", task_id)))
    events[2]["run"]["runId"] = "different-run"
    with pytest.raises(ValueError, match="tasks lack START/COMPLETE"):
        _verify_events(events, expected_dag_run_id=DAG_RUN_ID)

@pytest.mark.parametrize("mutate", ["job_name", "namespace", "shared_run", "facet"])
def test_verifier_rejects_mismatched_job_identities(mutate: str) -> None:
    events = [_event("COMPLETE")]
    for task_id in TASK_DATASETS:
        events.extend((_event("START", task_id), _event("COMPLETE", task_id)))
    if mutate == "job_name":
        events[1]["job"]["name"] = "wrong"
    elif mutate == "namespace":
        events[1]["job"]["namespace"] = "wrong"
    elif mutate == "shared_run":
        events[3]["run"]["runId"] = events[1]["run"]["runId"]
    else:
        events[1]["run"]["facets"]["airflow"]["task"]["task_id"] = "wrong"
    with pytest.raises(ValueError):
        _verify_events(events, expected_dag_run_id=DAG_RUN_ID)


def test_verifier_rejects_consistent_but_wrong_dag_run() -> None:
    events = [_event("COMPLETE")]
    for task_id in TASK_DATASETS:
        events.extend((_event("START", task_id), _event("COMPLETE", task_id)))
    with pytest.raises(ValueError, match="expected DAG run"):
        _verify_events(events, expected_dag_run_id="different-actual-run")
