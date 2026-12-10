"""Adversarial, offline settlement tests for both M8 BigQuery query paths."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from dataforge.privacy import bigquery_jobs, erasure
from dataforge.privacy.bigquery_jobs import (
    BILLING_ERROR_NO_STATISTIC,
    BILLING_SUBMISSION_REJECTED,
    TERMINAL_ERROR,
    TERMINAL_SUCCESS,
    TERMINAL_UNKNOWN,
)
from dataforge.privacy.erasure import M8_PRIVACY_LABELS, M8_PRIVACY_TARGETS, M8ErasureTarget
from scripts import m8_privacy_drill as runner

PROJECT = "dataforge-test-1234"
TOKEN = "a" * 64
LEDGER_HEADER = (
    "# test ledger\n\n"
    "| job_id | purpose | estimated_bytes | billed_bytes | status | reserved_bytes |\n"
    "| --- | --- | ---: | ---: | --- | ---: |\n"
)


class NotFound(Exception):
    """Same class name as google.api_core.exceptions.NotFound."""


class BadRequest(Exception):
    """Same class name as google.api_core.exceptions.BadRequest."""


@pytest.fixture(autouse=True)
def _no_wall_clock_soak_window(monkeypatch: pytest.MonkeyPatch) -> None:
    """The M8 job window guard reads the wall clock; keep these tests independent of it."""
    monkeypatch.setattr(runner, "assert_m8_job_window", lambda *_args, **_kwargs: None)


# DONE + errorResult without a billing statistic: (error reason, processed bytes).
UNBILLED_ERRORS = {
    "error_invalid_query": ("invalidQuery", None),
    "error_dml_quota": ("rateLimitExceeded", None),
}
UNPROVABLE_ERRORS = {
    "error_processed_bytes": ("resourcesExceeded", 4096),
    "error_stopped": ("stopped", None),
}


class FakeClock:
    def __init__(self) -> None:
        self.value = 0.0

    def monotonic(self) -> float:
        return self.value

    def sleep(self, seconds: float) -> None:
        self.value += seconds


class FakeJob:
    def __init__(self, job_id: str, *, scenario: str, query: str) -> None:
        self.job_id = job_id
        self.scenario = scenario
        self.query = query
        self.state = "RUNNING"
        self.total_bytes_billed: int | None = None
        self.total_bytes_processed: int | None = None
        self.error_result: dict[str, str] | None = None
        self.num_dml_affected_rows = 0
        self.created = datetime(2026, 12, 10, 6, 0, tzinfo=timezone.utc)
        self.started = self.created
        self.ended: datetime | None = None
        self.result_calls = 0

    def result(self, timeout: int) -> list[dict[str, int]]:
        self.result_calls += 1
        if self.scenario == "terminal_error" and self.result_calls == 1:
            self.state = "DONE"
            self.error_result = {"reason": "invalidQuery"}
            self.total_bytes_billed = 42 * 1024**2
            self.ended = self.created
            raise RuntimeError("terminal BigQuery error")
        outcome = {**UNBILLED_ERRORS, **UNPROVABLE_ERRORS}.get(self.scenario)
        if outcome is not None and self.result_calls == 1:
            self.state = "DONE"
            self.error_result = {"reason": outcome[0]}
            self.total_bytes_billed = None  # the live API omits the statistic for these jobs
            self.total_bytes_processed = outcome[1]
            self.ended = self.created
            raise RuntimeError("terminal BigQuery error without billing statistic")
        if self.scenario in {"truthy_running", "cancel_false", "cancel_exception", "delayed_billing"} and self.result_calls == 1:
            raise TimeoutError("local wait expired")
        self.state = "DONE"
        self.total_bytes_billed = self.total_bytes_billed or 20 * 1024**2
        self.ended = self.created
        self.num_dml_affected_rows = 0
        return [{"value": 1}]


class FakeClient:
    location = "us-central1"

    def __init__(self, scenario: str) -> None:
        self.scenario = scenario
        self.jobs: dict[str, FakeJob] = {}
        self.queries: list[str] = []
        self.get_counts: dict[str, int] = {}
        self.cancelled: list[str] = []

    def get_table(self, resource_id: str) -> Any:
        project, dataset, table_id = resource_id.split(".")
        return SimpleNamespace(
            reference=SimpleNamespace(project=project, dataset_id=dataset, table_id=table_id),
            table_type="TABLE",
            clone_definition=None,
            snapshot_definition=None,
            labels=dict(M8_PRIVACY_LABELS),
            created=datetime(2026, 12, 10, 5, 21, tzinfo=timezone.utc),
            expires=datetime(2026, 12, 24, tzinfo=timezone.utc),
        )

    def query(self, query: str, *, job_config: Any, job_id: str, location: str, job_retry: Any) -> FakeJob:
        self.queries.append(query)
        if self.scenario in {"rejected_submission", "submit_timeout_no_job", "rejected_then_lookup_forbidden"}:
            raise {"submit_timeout_no_job": TimeoutError}.get(self.scenario, BadRequest)("submission failed")
        job = FakeJob(job_id, scenario=self.scenario if len(self.queries) == 1 else "success", query=query)
        job.labels = dict(job_config.labels or {})
        self.jobs[job_id] = job
        if self.scenario == "lost_submission" and len(self.queries) == 1:
            raise TimeoutError("response lost after acceptance")
        return job

    def get_job(self, job_id: str, *, location: str) -> FakeJob:
        if job_id not in self.jobs:
            if self.scenario == "rejected_then_lookup_forbidden":
                raise PermissionError("lookup denied")
            raise NotFound(job_id)
        job = self.jobs[job_id]
        count = self.get_counts.get(job_id, 0) + 1
        self.get_counts[job_id] = count
        if job.scenario == "delayed_billing":
            # The first reload is before cancel; subsequent reloads show DONE before bytes settle.
            if count >= 2:
                job.state = "DONE"
                job.ended = job.created
            if count >= 4:
                job.total_bytes_billed = 33 * 1024**2
        return job

    def cancel_job(self, job_id: str, *, location: str) -> Any:
        self.cancelled.append(job_id)
        if self.scenario == "cancel_false":
            return False
        if self.scenario == "cancel_exception":
            raise RuntimeError("cancel API failed")
        return SimpleNamespace(state="RUNNING")


def _targets() -> tuple[M8ErasureTarget, ...]:
    return tuple(
        M8ErasureTarget(
            layer=layer,
            project_id=PROJECT,
            dataset_id="m8_privacy",
            table_id=table_id,
            table_type="BASE TABLE",
            labels=dict(M8_PRIVACY_LABELS),
            expires_at="2026-12-24T00:00:00Z",
        )
        for layer, table_id in M8_PRIVACY_TARGETS
    )


def _fast_settlement(monkeypatch: pytest.MonkeyPatch, module: Any) -> None:
    original = module.settle_m8_query
    clock = FakeClock()

    def wrapped(*args: Any, **kwargs: Any) -> Any:
        kwargs.update(
            drain_timeout_seconds=3,
            poll_interval_seconds=1,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
        )
        return original(*args, **kwargs)

    monkeypatch.setattr(module, "settle_m8_query", wrapped)


def _run_path(
    path: str,
    scenario: str,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    client: FakeClient | None = None,
) -> tuple[Any, FakeClient]:
    client = client or FakeClient(scenario)
    if path == "query_runner":
        _fast_settlement(monkeypatch, runner)
        ledger = tmp_path / f"{scenario}.md"
        ledger.write_text(LEDGER_HEADER, encoding="utf-8")
        return runner._run_query(
            client,
            sql="SELECT 1 AS value",
            purpose="m8-review-94-fixture",
            location="us-central1",
            ledger_path=ledger,
            estimate_bytes=1024,
        ), client
    _fast_settlement(monkeypatch, erasure)
    return erasure.apply_m8_cloud_erasure(
        client,
        _targets(),
        TOKEN,
        project_id=PROJECT,
        apply=True,
    ), client


@pytest.mark.parametrize("path", ["query_runner", "erasure"])
@pytest.mark.parametrize("scenario", ["truthy_running", "cancel_false", "cancel_exception"])
def test_cancel_ack_or_failure_never_proves_terminal_cancellation(
    path: str, scenario: str, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    client = FakeClient(scenario)
    with pytest.raises((runner.M8CloudGuardError, erasure.M8ErasureApplyError)) as failure:
        _run_path(path, scenario, monkeypatch, tmp_path, client)
    assert client.cancelled == [next(iter(client.jobs))]
    if path == "query_runner":
        ledger_path = tmp_path / f"{scenario}.md"
        entries = runner._ledger_entries(ledger_path)
        assert len(entries) == 1
        assert entries[0]["status"] == "TERMINAL_UNKNOWN"
        assert entries[0]["billed_bytes"] is None
        assert entries[0]["reserved_bytes"] > 0
        journal = json.loads(
            (tmp_path / "job_status_events.json").read_text(encoding="utf-8")
        )["events"]
        statuses = [item["status"] for item in journal]
        assert "TERMINAL_UNKNOWN" in statuses
        assert ("CANCEL_REQUESTED" in statuses) is (scenario == "truthy_running")
        assert ("CANCEL_FAILED" in statuses) is (scenario != "truthy_running")
    else:
        assert failure.value.job_status == TERMINAL_UNKNOWN
        assert failure.value.reservation_bytes > 0
        assert failure.value.cancellation_confirmed is None


@pytest.mark.parametrize("path", ["query_runner", "erasure"])
def test_lost_submission_response_reconciles_exact_job_without_resubmission(
    path: str, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    result, client = _run_path(path, "lost_submission", monkeypatch, tmp_path)
    assert len(client.queries) == (1 if path == "query_runner" else 5)
    if path == "query_runner":
        job, rows = result
        assert job.state == "DONE"
        assert rows == [{"value": 1}]
        ledger = runner._ledger_entries(tmp_path / "lost_submission.md")
        assert ledger[0]["status"] == TERMINAL_SUCCESS
        assert ledger[0]["billed_bytes"] == 20 * 1024**2
        assert ledger[0]["reserved_bytes"] == 0
    else:
        assert result["status"] == "APPLIED"


@pytest.mark.parametrize("path", ["query_runner", "erasure"])
def test_terminal_job_billing_is_polled_before_settling_reservation(
    path: str, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    result, client = _run_path(path, "delayed_billing", monkeypatch, tmp_path)
    assert client.cancelled
    if path == "query_runner":
        job, rows = result
        assert job.total_bytes_billed == 33 * 1024**2
        assert rows == [{"value": 1}]
        entry = runner._ledger_entries(tmp_path / "delayed_billing.md")[0]
        assert entry["status"] == TERMINAL_SUCCESS
        assert entry["billed_bytes"] == 33 * 1024**2
        assert entry["reserved_bytes"] == 0
    else:
        assert result["status"] == "APPLIED"
        assert result["completed"][0]["billed_bytes"] == 33 * 1024**2


@pytest.mark.parametrize("path", ["query_runner", "erasure"])
def test_terminal_error_is_distinct_and_final_billing_is_retained(
    path: str, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    client = FakeClient("terminal_error")
    if path == "query_runner":
        _fast_settlement(monkeypatch, runner)
        ledger = tmp_path / "terminal-error.md"
        ledger.write_text(LEDGER_HEADER, encoding="utf-8")
        with pytest.raises(runner.M8CloudGuardError):
            runner._run_query(
                client,
                sql="SELECT 1 AS value",
                purpose="m8-review-94-fixture",
                location="us-central1",
                ledger_path=ledger,
                estimate_bytes=1024,
            )
        entry = runner._ledger_entries(ledger)[0]
        assert entry["status"] == TERMINAL_ERROR
        assert entry["billed_bytes"] == 42 * 1024**2
        assert entry["reserved_bytes"] == 0
    else:
        _fast_settlement(monkeypatch, erasure)
        with pytest.raises(erasure.M8ErasureApplyError) as failure:
            erasure.apply_m8_cloud_erasure(
                client,
                _targets(),
                TOKEN,
                project_id=PROJECT,
                apply=True,
            )
        assert failure.value.job_status == TERMINAL_ERROR
        assert failure.value.reservation_bytes == 0
        assert client.cancelled == []


def _settle(client: FakeClient, **overrides: Any) -> tuple[bigquery_jobs.QuerySettlement, list[dict[str, Any]]]:
    clock = FakeClock()
    events: list[dict[str, Any]] = []
    settlement = bigquery_jobs.settle_m8_query(
        client,
        sql="SELECT 1",
        job_config=SimpleNamespace(labels={}),
        job_id="m8_unit_job",
        location="us-central1",
        result_timeout_seconds=5,
        reserved_bytes=5 * 1024**3,
        drain_timeout_seconds=3,
        poll_interval_seconds=1,
        sleep_fn=clock.sleep,
        monotonic_fn=clock.monotonic,
        on_status=lambda **record: events.append(record),
        **overrides,
    )
    return settlement, events


@pytest.mark.parametrize("scenario", sorted(UNBILLED_ERRORS))
def test_done_error_without_billing_statistic_settles_at_zero_and_releases_reservation(scenario: str) -> None:
    client = FakeClient(scenario)
    settlement, events = _settle(client)

    assert settlement.status == TERMINAL_ERROR
    assert settlement.billed_bytes == 0
    assert settlement.reserved_bytes == 0
    assert settlement.billing_basis == BILLING_ERROR_NO_STATISTIC
    assert client.cancelled == []
    final = events[-1]
    assert (final["status"], final["billed_bytes"], final["reserved_bytes"]) == (TERMINAL_ERROR, 0, 0)
    assert final["billing_basis"] == BILLING_ERROR_NO_STATISTIC


@pytest.mark.parametrize("scenario", sorted(UNPROVABLE_ERRORS))
def test_done_error_that_processed_bytes_or_was_stopped_keeps_the_reservation(scenario: str) -> None:
    settlement, _ = _settle(FakeClient(scenario))

    assert settlement.status == TERMINAL_UNKNOWN
    assert settlement.billed_bytes is None
    assert settlement.reserved_bytes == 5 * 1024**3
    assert settlement.billing_basis is None


def test_done_success_without_billing_is_never_inferred_as_zero() -> None:
    job = SimpleNamespace(state="DONE", error_result=None, total_bytes_billed=None, total_bytes_processed=None)
    assert bigquery_jobs.settled_billing(job) == (None, None)
    errored = SimpleNamespace(
        state="DONE", error_result={"reason": "invalidQuery"}, total_bytes_billed=None, total_bytes_processed=None
    )
    assert bigquery_jobs.settled_billing(errored) == (0, BILLING_ERROR_NO_STATISTIC)
    assert bigquery_jobs.settled_billing(errored, cancellation_requested=True) == (None, None)
    assert bigquery_jobs.settled_billing(SimpleNamespace(**{**vars(errored), "state": "RUNNING"})) == (None, None)
    reported = SimpleNamespace(**{**vars(errored), "total_bytes_billed": 7})
    assert bigquery_jobs.settled_billing(reported) == (7, bigquery_jobs.BILLING_REPORTED)


def test_definitive_submission_rejection_with_no_job_releases_the_reservation() -> None:
    client = FakeClient("rejected_submission")
    settlement, _ = _settle(client)

    assert settlement.status == TERMINAL_ERROR
    assert settlement.job is None
    assert (settlement.billed_bytes, settlement.reserved_bytes) == (0, 0)
    assert settlement.billing_basis == BILLING_SUBMISSION_REJECTED
    assert settlement.submit_error_class == "BadRequest"
    assert len(client.queries) == 1


@pytest.mark.parametrize("scenario", ["submit_timeout_no_job", "rejected_then_lookup_forbidden"])
def test_ambiguous_submission_failure_keeps_the_reservation(scenario: str) -> None:
    settlement, _ = _settle(FakeClient(scenario))

    assert settlement.status == TERMINAL_UNKNOWN
    assert settlement.job is None
    assert settlement.reserved_bytes == 5 * 1024**3


@pytest.mark.parametrize("scenario", sorted(UNBILLED_ERRORS))
def test_query_runner_ledger_releases_a_done_error_reservation(
    scenario: str, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    client = FakeClient(scenario)
    _fast_settlement(monkeypatch, runner)
    ledger = tmp_path / f"{scenario}.md"
    ledger.write_text(LEDGER_HEADER, encoding="utf-8")

    with pytest.raises(runner.M8CloudGuardError, match="terminal-error"):
        runner._run_query(
            client,
            sql="SELECT 1 AS value",
            purpose="m8-review-94-fixture",
            location="us-central1",
            ledger_path=ledger,
            estimate_bytes=1024,
        )

    entry = runner._ledger_entries(ledger)[0]
    assert (entry["status"], entry["billed_bytes"], entry["reserved_bytes"]) == (TERMINAL_ERROR, 0, 0)
    assert runner._pending_ledger_entries(ledger) == []
    events = json.loads((tmp_path / "job_status_events.json").read_text(encoding="utf-8"))["events"]
    assert events[-1]["billing_basis"] == BILLING_ERROR_NO_STATISTIC
    # The settled ledger no longer blocks the next query.
    runner._require_no_pending_jobs(ledger)


def test_query_runner_ledger_releases_a_rejected_submission(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    client = FakeClient("rejected_submission")
    _fast_settlement(monkeypatch, runner)
    ledger = tmp_path / "rejected.md"
    ledger.write_text(LEDGER_HEADER, encoding="utf-8")

    with pytest.raises(runner.M8CloudGuardError, match="terminal-error"):
        runner._run_query(
            client,
            sql="SELECT 1 AS value",
            purpose="m8-review-94-fixture",
            location="us-central1",
            ledger_path=ledger,
            estimate_bytes=1024,
        )

    entry = runner._ledger_entries(ledger)[0]
    assert (entry["status"], entry["billed_bytes"], entry["reserved_bytes"]) == (TERMINAL_ERROR, 0, 0)
    assert runner._pending_ledger_entries(ledger) == []


@pytest.mark.parametrize("scenario", sorted(UNBILLED_ERRORS))
def test_erasure_path_reports_a_released_reservation_for_a_done_error(
    scenario: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    client = FakeClient(scenario)
    _fast_settlement(monkeypatch, erasure)

    with pytest.raises(erasure.M8ErasureApplyError) as failure:
        erasure.apply_m8_cloud_erasure(client, _targets(), TOKEN, project_id=PROJECT, apply=True)

    assert failure.value.job_status == TERMINAL_ERROR
    assert failure.value.reservation_bytes == 0
    assert client.cancelled == []


@pytest.mark.parametrize("scenario", sorted(UNBILLED_ERRORS))
def test_resume_reconciliation_settles_a_pending_done_error_job(
    scenario: str, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    purpose = "m8-privacy-count"
    reason, processed = UNBILLED_ERRORS[scenario]
    client = FakeClient("success")
    job = FakeJob("m8_pending_job", scenario="success", query="SELECT 1")
    job.state = "DONE"
    job.error_result = {"reason": reason}
    job.total_bytes_processed = processed
    job.labels = runner._job_labels(purpose)
    client.jobs[job.job_id] = job
    ledger = tmp_path / "ledger.md"
    ledger.write_text(LEDGER_HEADER, encoding="utf-8")
    runner._upsert_ledger_job(
        ledger,
        job_id=job.job_id,
        purpose=purpose,
        estimated_bytes=1024,
        billed_bytes=None,
        status="SUBMISSION_PENDING",
        reserved_bytes=5 * 1024**3,
    )
    clock = FakeClock()
    original = runner.reconcile_m8_job
    monkeypatch.setattr(
        runner,
        "reconcile_m8_job",
        lambda *args, **kwargs: original(
            *args, **{**kwargs, "drain_timeout_seconds": 3, "sleep_fn": clock.sleep, "monotonic_fn": clock.monotonic}
        ),
    )

    # First pass settles the ledger at zero but still asks for operator review of the failed job.
    with pytest.raises(runner.M8CloudGuardError, match="terminal-error"):
        runner._reconcile_pending_jobs(client, ledger, "us-central1")

    entry = runner._ledger_entries(ledger)[0]
    assert (entry["status"], entry["billed_bytes"], entry["reserved_bytes"]) == (TERMINAL_ERROR, 0, 0)
    # The next attempt has nothing pending, so resume is no longer blocked.
    runner._reconcile_pending_jobs(client, ledger, "us-central1")
