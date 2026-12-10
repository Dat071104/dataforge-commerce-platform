"""Spark 3.5 scheduler JSON shapes, without a JVM or cloud resources.

Stage Infos is the DAG, not the list of stages submitted by a job. See
apache/spark v3.5.9 DAGScheduler.submitMissingTasks / handleMapStageSubmitted.
"""

from __future__ import annotations

from copy import deepcopy

import pytest

from labs.spark_depth.eventlog_metrics import extract_group_metrics
from labs.spark_depth.experiments import (
    _aggregate_event_metrics,
    _select_join_stage_metrics,
    _verify_w6_executed_plan,
)

GROUP = "fixture-aqe"


def info(sid=7, attempt=0, tasks=2, failure=None):
    stage = {
        "Stage ID": sid, "Stage Attempt ID": attempt,
        "Stage Name": "collect at fixture", "Number of Tasks": tasks,
        "Parent IDs": [], "RDD Info": [], "Accumulables": [],
    }
    if failure:
        stage["Failure Reason"] = failure
    return stage


def start(job=1, stages=None, group=GROUP, execution=42):
    props = {"spark.sql.execution.id": str(execution)}
    if group:
        props["spark.jobGroup.id"] = group
    return {
        "Event": "SparkListenerJobStart", "Job ID": job, "Submission Time": 100,
        "Stage Infos": [info()] if stages is None else stages, "Properties": props,
    }


def stage_event(kind, stage=None, group=GROUP):
    event = {"Event": f"SparkListenerStage{kind}", "Stage Info": stage or info()}
    if kind == "Submitted":
        event["Properties"] = {"spark.jobGroup.id": group} if group else {}
    return event


def task(index=0, sid=7, attempt=0, reason="Success", task_id=None):
    return {
        "Event": "SparkListenerTaskEnd", "Stage ID": sid, "Stage Attempt ID": attempt,
        "Task Type": "ShuffleMapTask", "Task End Reason": {"Reason": reason},
        "Task Info": {
            "Task ID": index if task_id is None else task_id, "Index": index,
            "Attempt": 0, "Launch Time": 100, "Finish Time": 200 + index * 100,
            "Failed": reason != "Success", "Speculative": False,
        },
        "Task Metrics": {"Executor Run Time": 100, "Input Metrics": {"Records Read": 10}},
    }


def end(job=1, failure=None):
    result = {"Result": "JobSucceeded"}
    if failure:
        result = {"Result": "JobFailed", "Exception": {"Message": failure, "Stack Trace": []}}
    return {"Event": "SparkListenerJobEnd", "Job ID": job, "Completion Time": 400, "Job Result": result}


def normal():
    return [start(), stage_event("Submitted"), task(), task(1), stage_event("Completed"), end(), sql_end()]


def sql_end(execution=42):
    return {
        "Event": "org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionEnd",
        "executionId": execution, "time": 500, "errorMessage": "",
    }


def metrics(events):
    return extract_group_metrics(events, [GROUP])[GROUP]


def test_dag_only_stage_is_reported_skipped_not_expected():
    events = normal()
    events[0]["Stage Infos"].insert(0, info(6, tasks=96))
    result = metrics(events)
    assert result["status"] == "CAPTURED", result["validation_errors"]
    assert result["skipped_stage_attempts"] == ["6:0"]
    assert result["stage_metrics"]["6:0"]["status"] == "SKIPPED"
    assert result["job_task_counts"]["1"]["expected_successful_tasks"] == 2


def test_reused_stage_does_not_steal_or_duplicate_previous_groups_tasks():
    events = normal()
    events += [start(2, [info(), info(8)], group="second")]
    events += [stage_event("Submitted", info(8), group="second"), task(sid=8), task(1, sid=8), stage_event("Completed", info(8)), end(2)]
    result = extract_group_metrics(events, [GROUP, "second"])
    assert all(group["status"] == "CAPTURED" for group in result.values())
    assert result[GROUP]["successful_tasks"] == result["second"]["successful_tasks"] == 2
    assert result["second"]["skipped_stage_attempts"] == ["7:0"]


@pytest.mark.parametrize("stages", [[], [info(tasks=0)]])
def test_zero_task_job_is_valid(stages):
    events = [start(stages=stages)]
    if stages:
        events += [stage_event("Submitted", stages[0]), stage_event("Completed", stages[0])]
    result = metrics(events + [end(), sql_end()])
    assert result["status"] == "CAPTURED"
    assert result["successful_tasks"] == 0
    assert result["task_duration_ms"]["median"] is None
    assert result["job_task_counts"]["1"]["task_count_match"] is True


def test_retry_uses_submitted_task_count_not_dag_partition_count():
    events = [start(stages=[info(tasks=96)]), stage_event("Submitted"), task()]
    events += [stage_event("Completed", info(failure="FetchFailed"))]
    events += [stage_event("Submitted", info(attempt=1, tasks=1)), task(1, attempt=1), stage_event("Completed", info(attempt=1, tasks=1)), end(), sql_end()]
    result = metrics(events)
    assert result["status"] == "CAPTURED", result["validation_errors"]
    assert result["stage_metrics"]["7:0"]["status"] == "SUPERSEDED"
    assert result["job_task_counts"]["1"]["completed_stage_attempts"] == ["7:1"]
    assert result["job_task_counts"]["1"]["expected_successful_tasks"] == 1
    assert result["successful_tasks"] == 2  # Include wasted work in resource totals.
    assert result["task_attempts"]["retried_stage_attempt_count"] == 1
    assert result["timing_status"] == "ELIGIBLE_WITH_STAGE_RETRIES"


def cancelled():
    events = [start(), stage_event("Submitted"), task()]
    events += [stage_event("Completed", info(failure="Job 1 cancelled")), end(failure="Job 1 cancelled ")]
    # AQE's obsolete query-stage task can return after cancellation/JobEnd.
    zombie = task(1, reason="TaskKilled")
    zombie["Task Metrics"] = None
    events += [zombie, start(2, [info(8)]), stage_event("Submitted", info(8)), task(sid=8), task(1, sid=8), stage_event("Completed", info(8)), end(2)]
    events.append({
        "Event": "org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionEnd",
        "executionId": 42, "time": 500, "errorMessage": "",
    })
    return events


def test_aqe_cancelled_stage_and_late_zombie_are_reported():
    result = metrics(cancelled())
    assert result["status"] == "CAPTURED", result["validation_errors"]
    assert result["cancelled_jobs"] == [1]
    assert result["stage_metrics"]["7:0"]["status"] == "CANCELLED"
    assert result["failed_tasks"] == 1


def test_broadcast_query_stage_tag_cancellation_is_valid_after_sql_success():
    events = cancelled()
    events[4] = end(failure="Job 1 cancelled part of cancelled job tag broadcast-exchange-fixture")
    assert metrics(events)["status"] == "CAPTURED"


@pytest.mark.parametrize("sql_end", [None, "execution failed"])
def test_cancelled_job_requires_explicit_successful_sql_end(sql_end):
    events = cancelled()
    events[-1]["errorMessage"] = sql_end
    assert metrics(events)["status"] == "INCOMPLETE"


@pytest.mark.parametrize("mutation", ["no_success", "other_execution", "real_failure", "shutdown"])
def test_failed_or_unrecovered_cancelled_jobs_are_rejected(mutation):
    events = cancelled()
    if mutation == "no_success":
        events = events[:6]
    elif mutation == "other_execution":
        events[6]["Properties"]["spark.sql.execution.id"] = "43"
    elif mutation == "real_failure":
        events[4] = end(failure="Executor lost: out of memory")
    else:
        events[4] = end(failure="Job 1 cancelled because SparkContext was shut down")
    assert metrics(events)["status"] == "INCOMPLETE"


def test_delta_internal_ungrouped_jobs_are_not_guessed_into_measurement():
    internal = [start(0, [info(6)], group=None), stage_event("Submitted", info(6), group=None), task(sid=6), task(1, sid=6), stage_event("Completed", info(6)), end(0)]
    events = internal + normal()
    events[6]["Stage Infos"].insert(0, info(6))
    result = metrics(events)
    assert result["status"] == "CAPTURED"
    assert result["successful_tasks"] == 2
    assert result["jobs_started"] == 1
    assert result["stage_metrics"]["6:0"]["status"] == "SKIPPED"


@pytest.mark.parametrize("missing", ["SparkListenerStageSubmitted", "SparkListenerStageCompleted", "SparkListenerTaskEnd", "SparkListenerJobEnd"])
def test_missing_real_work_evidence_is_rejected(missing):
    events = normal()
    events.pop(next(index for index, event in enumerate(events) if event["Event"] == missing))
    assert metrics(events)["status"] == "INCOMPLETE"


def test_failed_stage_cannot_be_relabelled_skipped():
    events = normal()
    events[4] = stage_event("Completed", info(failure="Executor lost"))
    assert metrics(events)["status"] == "INCOMPLETE"


def test_task_retry_or_speculation_counts_partition_once():
    events = normal()
    duplicate = deepcopy(events[2])
    duplicate["Task Info"].update({"Task ID": 100, "Attempt": 1, "Speculative": True})
    events.insert(3, duplicate)
    result = metrics(events)
    assert result["status"] == "CAPTURED"
    assert result["job_task_counts"]["1"]["parsed_successful_tasks"] == 2
    assert result["successful_tasks"] == 3  # Resource usage includes the extra attempt.


def test_join_stage_selection_reads_reconciled_task_count():
    result = metrics(normal())
    result["event_log_final_plan"] = "BroadcastHashJoin"
    selected = _select_join_stage_metrics("broadcast", result)
    assert selected["task_count"] == 2
    assert selected["max_to_median_ratio"] == pytest.approx(1.33)


@pytest.mark.parametrize("final", [True, False])
def test_w6_requires_final_executed_aqe_plan(final):
    plan = f"AdaptiveSparkPlan isFinalPlan={str(final).lower()}\nObjectHashAggregate percentile_approx SortMergeJoin"
    if final:
        assert _verify_w6_executed_plan("shuffle_aqe", plan)["is_final_adaptive_plan"] is True
    else:
        with pytest.raises(AssertionError, match="final_adaptive_plan=False"):
            _verify_w6_executed_plan("shuffle_aqe", plan)


def test_missing_completion_on_failed_retry_attempt_still_rejected():
    events = normal()
    events[4:4] = [stage_event("Submitted", info(attempt=1)), task(attempt=1), task(1, attempt=1), stage_event("Completed", info(attempt=1))]
    events = [event for event in events if not (event["Event"] == "SparkListenerStageCompleted" and event["Stage Info"]["Stage Attempt ID"] == 0)]
    assert metrics(events)["status"] == "INCOMPLETE"


def aggregate(result):
    return _aggregate_event_metrics(
        [{"group_id": GROUP, "kind": "timed", "elapsed_seconds": 1.0}], {GROUP: result}
    )


@pytest.mark.parametrize("reason", ["ExceptionFailure", "ExecutorLostFailure", "TaskKilled"])
def test_recovered_task_failure_is_counted_and_excluded_from_timing(reason):
    events = normal()
    events[2]["Task Info"].update({"Attempt": 1, "Task ID": 100})
    events.insert(2, task(reason=reason))
    result = metrics(events)
    assert result["status"] == "CAPTURED"  # Completeness is distinct from timing eligibility.
    assert result["timing_status"] == "EXCLUDED_FAILED_TASK_ATTEMPTS"
    attempts = result["task_attempts"]
    assert attempts["failed_count"] == attempts["non_exempt_failed_count"] == 1
    assert attempts["retried_task_attempt_count"] == 1
    assert attempts["failed_attempts"][0]["end_reason"] == reason
    assert attempts["failed_attempts"][0]["timing_exemption"] is None
    with pytest.raises(RuntimeError, match="failed task attempts contaminate"):
        aggregate(result)


def test_proven_cancelled_stage_task_kill_is_explicitly_reported_and_eligible():
    result = metrics(cancelled())
    assert result["timing_status"] == "ELIGIBLE_WITH_EXPECTED_TASK_KILLS"
    assert result["task_attempts"]["failed_attempts"][0]["timing_exemption"] == "accepted_cancelled_stage"
    summary = aggregate(result)
    assert summary["failed_task_attempts"] == summary["exempt_task_kills"] == 1


def test_only_a_killed_speculative_duplicate_with_a_successful_partition_is_exempt():
    events = normal()
    duplicate = task(reason="TaskKilled", task_id=100)
    duplicate["Task Info"].update({"Attempt": 1, "Speculative": True})
    events.insert(3, duplicate)
    result = metrics(events)
    assert result["task_attempts"]["non_exempt_failed_count"] == 0
    assert result["task_attempts"]["speculative_task_attempt_count"] == 1
    assert aggregate(result)["exempt_task_kills"] == 1
    duplicate["Task End Reason"]["Reason"] = "ExecutorLostFailure"
    with pytest.raises(RuntimeError, match="failed task attempts contaminate"):
        aggregate(metrics(events))


def test_sql_execution_requires_an_end_even_when_all_tasks_and_jobs_succeed():
    events = [event for event in normal() if not event["Event"].endswith("SQLExecutionEnd")]
    result = metrics(events)
    assert result["status"] == "INCOMPLETE"
    assert "SQL execution 42 has no SQLExecutionEnd event" in result["validation_errors"]
    with pytest.raises(RuntimeError, match="metrics incomplete"):
        aggregate(result)
