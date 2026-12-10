from __future__ import annotations

from datetime import datetime, timezone
from types import SimpleNamespace
from typing import Any

import pytest

from dataforge.privacy.erasure import (
    M8_PRIVACY_LABELS,
    M8_PRIVACY_TARGETS,
    ErasureDrillError,
    M8ErasureApplyError,
    M8ErasureTarget,
    apply_m8_cloud_erasure,
    m8_targets_from_manifest,
    plan_m8_erasure,
)

PROJECT = "dataforge-test-1234"
EXPIRES = "2026-12-24T00:00:00Z"
TOKEN = "a" * 64


def _targets() -> tuple[M8ErasureTarget, ...]:
    return tuple(
        M8ErasureTarget(
            layer=layer,
            project_id=PROJECT,
            dataset_id="m8_privacy",
            table_id=table,
            table_type="BASE TABLE",
            labels=dict(M8_PRIVACY_LABELS),
            expires_at=EXPIRES,
        )
        for layer, table in M8_PRIVACY_TARGETS
    )


def _metadata(target: M8ErasureTarget) -> Any:
    return SimpleNamespace(
        reference=SimpleNamespace(
            project=target.project_id,
            dataset_id=target.dataset_id,
            table_id=target.table_id,
        ),
        table_type="TABLE",
        clone_definition=None,
        snapshot_definition=None,
        labels=dict(target.labels),
        created=datetime(2026, 12, 10, 5, 21, tzinfo=timezone.utc),
        expires=datetime.fromisoformat(target.expires_at.replace("Z", "+00:00")),
    )


class _FakeJob:
    def __init__(self, job_id: str, fail: bool = False, pending_on_error: bool = False) -> None:
        self.job_id = job_id
        self.num_dml_affected_rows = 1
        self.fail = fail
        self.pending_on_error = pending_on_error
        self.state = "RUNNING"
        self.error_result = None
        self.total_bytes_billed = None
        self.labels = {"team": "dataforge", "phase": "m8", "purpose": "m8-erasure-delete"}
        self.created = datetime(2026, 12, 10, 6, 0, tzinfo=timezone.utc)
        self.started = self.created
        self.ended = None
        self.query = "DELETE FROM `dataforge-test-1234.m8_privacy.fixture` WHERE customer_token=@subject_token"

    def result(self, timeout: int) -> None:
        assert timeout == 480
        if self.fail:
            if not self.pending_on_error:
                self.state = "DONE"
                self.error_result = {"reason": "invalidQuery"}
                self.total_bytes_billed = 10 * 1024**2
                self.ended = self.created
            raise TimeoutError("offline fake timeout")
        self.state = "DONE"
        self.total_bytes_billed = 10 * 1024**2
        self.ended = self.created
        return []

    def done(self) -> bool:
        return self.state == "DONE"


class _FakeClient:
    def __init__(
        self,
        targets: tuple[M8ErasureTarget, ...],
        fail_at: int | None = None,
        pending_at: int | None = None,
    ) -> None:
        self.targets = targets
        self.fail_at = fail_at
        self.pending_at = pending_at
        self.metadata_reads: list[str] = []
        self.queries: list[tuple[str, Any, str]] = []
        self.cancellations: list[str] = []
        self.jobs: dict[str, _FakeJob] = {}

    def get_table(self, resource: str) -> Any:
        self.metadata_reads.append(resource)
        target = next(target for target in self.targets if target.resource_id == resource)
        return _metadata(target)

    def query(
        self,
        query: str,
        *,
        job_config: Any,
        job_id: str,
        job_retry: Any,
        location: str | None = None,
    ) -> _FakeJob:
        assert job_retry is None
        self.queries.append((query, job_config, job_id))
        index = len(self.queries)
        job = _FakeJob(
            job_id,
            fail=index == self.fail_at,
            pending_on_error=index == self.pending_at,
        )
        job.query = query
        self.jobs[job_id] = job
        return job

    def get_job(self, job_id: str, *, location: str) -> _FakeJob:
        return self.jobs[job_id]

    def cancel_job(self, job_id: str, **kwargs: Any) -> bool:
        self.cancellations.append(job_id)
        job = self.jobs[job_id]
        job.state = "DONE"
        job.error_result = {"reason": "stopped"}
        job.total_bytes_billed = 10 * 1024**2
        job.ended = job.created
        return True


def test_private_manifest_expands_only_the_five_exact_native_targets() -> None:
    manifest = {
        "subphase": "M8.1+M8.2",
        "project_id": PROJECT,
        "datasets": [
            {
                "dataset_id": "m8_privacy",
                "create_options": {"labels": dict(M8_PRIVACY_LABELS)},
            }
        ],
        "table_manifest": [
            {
                "table": table,
                "table_type": "BASE TABLE",
                "table_expiration_utc": EXPIRES,
                "labels": dict(M8_PRIVACY_LABELS),
            }
            for _, table in reversed(M8_PRIVACY_TARGETS)
        ],
    }

    targets = m8_targets_from_manifest(manifest)

    assert [(target.layer, target.table_id) for target in targets] == list(M8_PRIVACY_TARGETS)


@pytest.mark.parametrize(
    "change",
    [
        lambda target: {**target.__dict__, "project_id": "another-project-123"},
        lambda target: {**target.__dict__, "table_id": "raw_customer_profiles*"},
        lambda target: {**target.__dict__, "table_id": "retained_customer_profiles"},
        lambda target: {**target.__dict__, "dataset_id": "m6_perf"},
        lambda target: {**target.__dict__, "table_type": "VIEW"},
        lambda target: {**target.__dict__, "table_type": "SNAPSHOT"},
        lambda target: {**target.__dict__, "labels": {"team": "pose"}},
        lambda target: {**target.__dict__, "expires_at": "not-a-date"},
    ],
    ids=["cross-project", "wildcard", "unowned-name", "other-dataset", "view", "snapshot", "external-label", "bad-expiry"],
)
def test_manifest_refuses_cross_scope_and_non_native_targets(change) -> None:
    targets = list(_targets())
    targets[0] = M8ErasureTarget(**change(targets[0]))

    with pytest.raises(ErasureDrillError):
        plan_m8_erasure(targets, TOKEN, project_id=PROJECT)


def test_manifest_refuses_duplicates_and_omissions() -> None:
    targets = _targets()

    with pytest.raises(ErasureDrillError):
        plan_m8_erasure((*targets[:-1], targets[0]), TOKEN, project_id=PROJECT)
    with pytest.raises(ErasureDrillError):
        plan_m8_erasure(targets[:-1], TOKEN, project_id=PROJECT)


def test_manifest_rejects_expiry_beyond_the_independent_m3_source_cap() -> None:
    targets = list(_targets())
    targets[0] = M8ErasureTarget(**{**targets[0].__dict__, "expires_at": "2099-12-24T00:00:00Z"})
    with pytest.raises(ErasureDrillError, match="source retention cap"):
        plan_m8_erasure(targets, TOKEN, project_id=PROJECT)


def test_apply_rejects_expiry_after_creation_plus_fourteen_days_before_any_delete() -> None:
    targets = list(_targets())
    too_late = M8ErasureTarget(**{**targets[0].__dict__, "expires_at": "2026-12-25T00:00:00Z"})
    targets[0] = too_late
    client = _FakeClient(tuple(targets))
    with pytest.raises(ErasureDrillError, match="creation plus 14 days"):
        apply_m8_cloud_erasure(client, targets, TOKEN, project_id=PROJECT, apply=True)
    assert client.queries == []


def test_dry_run_is_default_and_sql_has_parameter_without_subject_value() -> None:
    targets = _targets()
    client = _FakeClient(targets)

    result = apply_m8_cloud_erasure(client, targets, TOKEN, project_id=PROJECT)

    assert result["status"] == "DRY_RUN_ONLY"
    assert result["cloud_mutations"] is False
    assert client.metadata_reads == []
    assert client.queries == []
    assert result["order"] == [layer for layer, _ in M8_PRIVACY_TARGETS]
    assert all("@subject_token" in item["sql"] for item in result["targets"])
    assert TOKEN not in repr(result)


def test_all_cloud_metadata_is_validated_before_any_delete() -> None:
    targets = _targets()
    client = _FakeClient(targets)
    bad = _metadata(targets[-1])
    bad.labels = {"team": "dataforge", "phase": "m8"}
    client.get_table = lambda resource: bad if resource == targets[-1].resource_id else _metadata(
        next(target for target in targets if target.resource_id == resource)
    )

    with pytest.raises(ErasureDrillError, match="metadata mismatch"):
        apply_m8_cloud_erasure(client, targets, TOKEN, project_id=PROJECT, apply=True)
    assert client.queries == []


def test_apply_uses_reverse_dependency_order_and_partial_failure_is_retryable() -> None:
    targets = _targets()
    client = _FakeClient(targets, fail_at=2)

    with pytest.raises(M8ErasureApplyError) as failure:
        apply_m8_cloud_erasure(client, targets, TOKEN, project_id=PROJECT, apply=True)

    assert len(client.metadata_reads) == 5
    assert len(client.queries) == 2
    assert [query.split(".m8_privacy.")[1].split("`")[0] for query, _, _ in client.queries] == [
        "snap_customer_profiles",
        "gold_customer_profiles",
    ]
    assert failure.value.failed_layer == "gold"
    assert failure.value.completed == (
        {
            "layer": "scd2_snapshot",
            "job_id": client.queries[0][2],
            "deleted_rows": 1,
            "billed_bytes": 10 * 1024**2,
        },
    )
    assert failure.value.pending_job_id == client.queries[1][2]
    assert failure.value.job_status == "TERMINAL_ERROR"
    assert failure.value.cancellation_confirmed is True
    assert client.cancellations == []
    assert all(TOKEN not in query for query, _, _ in client.queries)
    assert all(config.query_parameters[0].value == TOKEN for _, config, _ in client.queries)

    retry_client = _FakeClient(targets)
    receipt = apply_m8_cloud_erasure(retry_client, targets, TOKEN, project_id=PROJECT, apply=True)
    assert receipt["status"] == "APPLIED"
    assert [item["layer"] for item in receipt["completed"]] == [layer for layer, _ in M8_PRIVACY_TARGETS]
    assert all(config.maximum_bytes_billed == 5 * 1024**3 for _, config, _ in retry_client.queries)


def test_pending_failed_delete_is_cancelled_by_its_exact_job_id() -> None:
    targets = _targets()
    client = _FakeClient(targets, fail_at=2, pending_at=2)

    with pytest.raises(M8ErasureApplyError) as failure:
        apply_m8_cloud_erasure(client, targets, TOKEN, project_id=PROJECT, apply=True)

    assert failure.value.pending_job_id == client.queries[1][2]
    assert failure.value.job_status == "TERMINAL_ERROR"
    assert failure.value.cancellation_confirmed is True
    assert client.cancellations == [client.queries[1][2]]


def test_before_job_guard_stops_without_retrying_or_losing_completed_job_ids() -> None:
    targets = _targets()
    client = _FakeClient(targets)
    calls = 0

    def stop_before_second() -> int:
        nonlocal calls
        calls += 1
        if calls == 2:
            raise RuntimeError("window guard")
        return 5 * 1024**3

    with pytest.raises(M8ErasureApplyError) as failure:
        apply_m8_cloud_erasure(
            client, targets, TOKEN, project_id=PROJECT, apply=True, before_job=stop_before_second
        )
    assert failure.value.failed_layer == "gold"
    assert len(failure.value.completed) == 1
    assert len(client.queries) == 1


@pytest.mark.parametrize("completed_prefix", range(len(M8_PRIVACY_TARGETS) + 1))
def test_cold_resume_skips_only_exact_terminal_success_deletes(completed_prefix: int) -> None:
    targets = _targets()
    client = _FakeClient(targets)
    completed: list[dict[str, Any]] = []
    for index, target in enumerate(targets[:completed_prefix]):
        job_id = f"prior-delete-{index}"
        proof = _FakeJob(job_id)
        proof.state = "DONE"
        proof.total_bytes_billed = 10 * 1024**2
        proof.ended = proof.created
        proof.query = f"DELETE FROM `{target.resource_id}` WHERE customer_token = @subject_token"
        proof.num_dml_affected_rows = 1
        client.jobs[job_id] = proof
        completed.append({"layer": target.layer, "job_id": job_id, "deleted_rows": 1})

    result = apply_m8_cloud_erasure(
        client,
        targets,
        TOKEN,
        project_id=PROJECT,
        apply=True,
        skip_completed=completed,
    )
    assert len(client.queries) == len(M8_PRIVACY_TARGETS) - completed_prefix
    assert len(result["completed"]) == len(M8_PRIVACY_TARGETS)
    assert [item["layer"] for item in result["completed"][:completed_prefix]] == [
        item["layer"] for item in completed
    ]


def test_cold_resume_refuses_checkpoint_job_for_wrong_target_before_new_delete() -> None:
    targets = _targets()
    client = _FakeClient(targets)
    target = targets[0]
    proof = _FakeJob("wrong-target-job")
    proof.state = "DONE"
    proof.total_bytes_billed = 10 * 1024**2
    proof.ended = proof.created
    proof.query = f"DELETE FROM `{targets[1].resource_id}` WHERE customer_token=@subject_token"
    client.jobs[proof.job_id] = proof
    with pytest.raises(ErasureDrillError, match="exact successful DELETE"):
        apply_m8_cloud_erasure(
            client,
            targets,
            TOKEN,
            project_id=PROJECT,
            apply=True,
            skip_completed=[{"layer": target.layer, "job_id": proof.job_id}],
        )
    assert client.queries == []
