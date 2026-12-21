"""Offline cold-resume tests for the M8.1 erasure drill (review finding N2).

A fake BigQuery client holds the "server" state. Each scenario runs the real first-pass or
idempotency DELETE orchestration until a simulated process death, then resumes from the
private files on disk only, exactly like a new process would.
"""

from __future__ import annotations

import copy
import hashlib
import json
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

pytest.importorskip("google.cloud.bigquery")

from dataforge.privacy import bigquery_jobs, erasure  # noqa: E402
from dataforge.privacy.erasure import M8_PRIVACY_LABELS, M8_PRIVACY_TARGETS  # noqa: E402
from scripts import m8_privacy_drill as runner  # noqa: E402

PROJECT = "dataforge-test-1234"
LOCATION = "us-central1"
MIB = 1024**2
SUBJECT = "a1" * 32
CONTROL = "b2" * 32
TABLES = [table for _, table in M8_PRIVACY_TARGETS]

# Deterministic test clock. The M8 freeze manifest is pinned inside December 2026 so the
# fixture can never drift past the real M3/M4 source retention cap (2027-01-02T00:00:00Z),
# the 14-day policy ceiling, or onto a different UTC partition date. Only the test runner's
# `datetime` symbol is monkeypatched; the production retention guards are left untouched.
FROZEN_NOW = datetime(2026, 12, 18, 6, 0, tzinfo=timezone.utc)
M3_M4_SOURCE_RETENTION_CAP_UTC = datetime(2027, 1, 2, tzinfo=timezone.utc)


class FixedDatetime(datetime):
    """A frozen datetime subclass so parser results stay instances of the patched symbol."""

    @classmethod
    def now(cls, tz: timezone | None = None) -> "FixedDatetime":
        local = FROZEN_NOW if tz is None else FROZEN_NOW.astimezone(tz)
        return cls(
            local.year,
            local.month,
            local.day,
            local.hour,
            local.minute,
            local.second,
            local.microsecond,
            tzinfo=local.tzinfo,
        )


class Crash(BaseException):
    """Simulated process death; deliberately not an Exception so no handler swallows it."""


class NotFound(Exception):
    pass


class FakeClock:
    def __init__(self) -> None:
        self.value = 0.0

    def monotonic(self) -> float:
        return self.value

    def sleep(self, seconds: float) -> None:
        self.value += seconds


class FakeJob:
    def __init__(self, client: "FakeBQ", job_id: str, sql: str, labels: dict[str, str], params: dict[str, Any]):
        self.client = client
        self.job_id = job_id
        self.query = sql
        self.labels = dict(labels)
        self.params = params
        self.state = "RUNNING"
        self.error_result = None
        self.total_bytes_billed: int | None = None
        self.num_dml_affected_rows: int | None = None
        self.created = FixedDatetime.now(timezone.utc) - timedelta(seconds=5)
        self.started = self.created
        self.ended: datetime | None = None
        self.executed = False
        self._rows: list[dict[str, Any]] = []

    def execute(self) -> list[dict[str, Any]]:
        if self.executed:
            return self._rows
        self.executed = True
        sql, client = self.query, self.client
        rows: list[dict[str, Any]] = []
        if sql.startswith("DELETE FROM"):
            table = re.search(r"m8_privacy\.([a-z_]+)`", sql).group(1)  # type: ignore[union-attr]
            before = len(client.tables[table])
            client.tables[table] = [
                row for row in client.tables[table] if row["customer_token"] != self.params["subject_token"]
            ]
            self.num_dml_affected_rows = before - len(client.tables[table])
        elif "@checkpoint_timestamp" in sql:
            rows = [
                {"fixture_role": row["fixture_role"], "customer_token": row["customer_token"]}
                for row in client.history["raw_customer_profiles"]
                if row["fixture_role"] in {"subject", "control"}
            ]
        elif "COUNTIF" in sql:
            table = re.search(r"m8_privacy\.([a-z_]+)`", sql).group(1)  # type: ignore[union-attr]
            current = client.tables[table]
            rows = [
                {
                    "total_rows": len(current),
                    "subject_rows": sum(r["customer_token"] == self.params["subject_token"] for r in current),
                    "control_rows": sum(r["customer_token"] == self.params["control_token"] for r in current),
                }
            ]
        elif "@as_of" in sql:
            table = re.search(r"m8_privacy\.([a-z_]+)`", sql).group(1)  # type: ignore[union-attr]
            rows = [
                {
                    "subject_rows": sum(
                        r["customer_token"] == self.params["subject_token"] for r in client.history[table]
                    )
                }
            ]
        self._rows = rows
        self.state = "DONE"
        self.total_bytes_billed = 10 * MIB
        self.ended = FixedDatetime.now(timezone.utc)
        return rows

    def result(self, timeout: int | None = None) -> list[dict[str, Any]]:
        if self.client.hook:
            self.client.hook("result", self)
        return list(self.execute())


class FakeBQ:
    location = LOCATION

    def __init__(self, created: datetime, expires: datetime) -> None:
        self.created, self.expires = created, expires
        subject = {"customer_token": SUBJECT, "fixture_role": "subject"}
        control = {"customer_token": CONTROL, "fixture_role": "control"}
        base = {"customer_token": "c3" * 32, "fixture_role": "m3-base"}
        self.tables: dict[str, list[dict[str, str]]] = {}
        for table in TABLES:
            if table == "snap_customer_profiles":
                rows = [dict(base), dict(subject), dict(subject), dict(control), dict(control), dict(base)]
            else:
                rows = [dict(base), dict(subject), dict(control)]
            self.tables[table] = rows
        self.history = copy.deepcopy(self.tables)
        self.jobs: dict[str, FakeJob] = {}
        self.hook: Any = None
        self.deletes = 0

    def query(self, sql: str, *, job_config: Any, job_id: str | None = None, location: str | None = None,
              job_retry: Any = None) -> Any:
        params = {p.name: p.value for p in (job_config.query_parameters or [])}
        if job_config.dry_run:
            return SimpleNamespace(total_bytes_processed=1000, job_id="dry", state="DONE")
        if self.hook:
            self.hook("query", sql)
        job = FakeJob(self, str(job_id), sql, job_config.labels or {}, params)
        self.jobs[str(job_id)] = job
        if sql.startswith("DELETE FROM"):
            self.deletes += 1
        return job

    def get_job(self, job_id: str, *, location: str | None = None) -> FakeJob:
        if job_id not in self.jobs:
            raise NotFound(job_id)
        job = self.jobs[job_id]
        if self.hook:
            self.hook("get_job", job)
        return job

    def cancel_job(self, job_id: str, **kwargs: Any) -> Any:
        return SimpleNamespace(state="RUNNING")

    def get_table(self, resource_id: str) -> Any:
        _, dataset, table = resource_id.split(".")
        return SimpleNamespace(
            reference=SimpleNamespace(project=PROJECT, dataset_id=dataset, table_id=table),
            table_id=table,
            table_type="TABLE",
            clone_definition=None,
            snapshot_definition=None,
            labels=dict(M8_PRIVACY_LABELS),
            created=self.created,
            expires=self.expires,
            time_partitioning=SimpleNamespace(expiration_ms=14 * 24 * 3600 * 1000),
            num_bytes=1234,
        )

    def get_dataset(self, ref: Any) -> Any:
        return SimpleNamespace(max_time_travel_hours=48, location=LOCATION)


def _iso(moment: datetime) -> str:
    return moment.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _build_private_dir(root: Path) -> tuple[Path, dict[str, Any], dict[str, Any], datetime, datetime]:
    """Write the manifest, preflight, ledger and checkpoint exactly as the drill leaves them before DELETE 1."""
    root.mkdir(parents=True, exist_ok=True)
    now = FROZEN_NOW
    marker = now - timedelta(hours=1)
    created = marker - timedelta(hours=1)
    # Stay inside the 14-day policy and never past the real M3/M4 source retention cap.
    expires = min(now + timedelta(days=13), erasure.M8_M3_M4_SOURCE_RETENTION_CAP_UTC)
    sources = {
        "raw_customer_profiles": "m3_dev.dim_customer (synthetic)",
        "bronze_customer_profiles": "m8_privacy.raw_customer_profiles",
        "stg_customer_profiles": "m8_privacy.bronze_customer_profiles",
        "gold_customer_profiles": "m8_privacy.stg_customer_profiles; projection",
        "snap_customer_profiles": "m8_privacy.stg_customer_profiles; two versions",
    }
    table_manifest = [
        {
            "table": table,
            "layer": layer,
            "table_type": "BASE TABLE",
            "source": sources[table],
            "table_expiration_utc": _iso(expires),
            "predicted_rows": 6 if "snap" in table else 3,
            "target_rows": 2 if "snap" in table else 1,
            "control_rows": 2 if "snap" in table else 1,
        }
        for layer, table in M8_PRIVACY_TARGETS
    ]
    manifest = {
        "subphase": "M8.1+M8.2",
        "project_id": PROJECT,
        "location": LOCATION,
        "datasets": [
            {"dataset_id": "m8_privacy", "create_options": {"labels": dict(M8_PRIVACY_LABELS)}},
            {"dataset_id": "m8_restore", "create_options": {"labels": dict(M8_PRIVACY_LABELS)}},
        ],
        "table_manifest": table_manifest,
        "retention": {"partition_date_utc": now.date().isoformat(), "table_expiration_utc": _iso(expires)},
    }
    manifest_path = root / "private_freeze_manifest.json"
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
    sha = hashlib.sha256(manifest_path.read_bytes()).hexdigest()
    (root / "x1_preflight.json").write_text(
        json.dumps(
            {
                "checked_at_utc": _iso(now - timedelta(hours=2)),
                "manifest_sha256": sha,
                "m8_datasets_absent": True,
                "bq_phase_m8_resource_count": 0,
                "compute_phase_m8_resource_counts": {"instances": 0, "disks": 0, "firewall_rules": 0},
                "m8_dataset_not_found": {"m8_privacy": True, "m8_restore": True},
            }
        ),
        encoding="utf-8",
    )
    (root / "bytes_ledger.md").write_text(runner._LEDGER_HEADER, encoding="utf-8")
    before = {
        table: {
            "total_rows": 6 if "snap" in table else 3,
            "subject_rows": 2 if "snap" in table else 1,
            "control_rows": 2 if "snap" in table else 1,
        }
        for table in TABLES
    }
    checkpoint = {
        "checkpoint_version": 1,
        "manifest_sha256": sha,
        "phase": "ERASURE_FIRST_PASS",
        "prepared_before_first_delete": True,
        "subject_token_persisted": False,
        "hmac_key_persisted": False,
        "preflight_checked_at_utc": _iso(now - timedelta(hours=2)),
        "source_base_query_job_id": "dry",
        "pre_delete_timestamp_utc": _iso(marker),
        "table_created_at_utc": {table: _iso(created) for table in TABLES},
        "before_counts": before,
        "delete_jobs": [],
        "completed_layers": {},
        "created_at_utc": _iso(now),
    }
    runner._write_json(root / "erasure_attempts.json", checkpoint)
    return manifest_path, manifest, checkpoint, created, expires


@pytest.fixture(autouse=True)
def _fast_offline_runner(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fake clock for the settlement drain and no dependency on the wall-clock soak window."""
    clock = FakeClock()

    def wrap(function: Any) -> Any:
        def wrapped(*args: Any, **kwargs: Any) -> Any:
            kwargs.setdefault("drain_timeout_seconds", 3)
            kwargs.setdefault("poll_interval_seconds", 1)
            kwargs["sleep_fn"] = clock.sleep
            kwargs["monotonic_fn"] = clock.monotonic
            return function(*args, **kwargs)

        return wrapped

    monkeypatch.setattr(runner, "settle_m8_query", wrap(bigquery_jobs.settle_m8_query))
    monkeypatch.setattr(erasure, "settle_m8_query", wrap(bigquery_jobs.settle_m8_query))
    monkeypatch.setattr(runner, "reconcile_m8_job", wrap(bigquery_jobs.reconcile_m8_job))
    monkeypatch.setattr(runner, "assert_m8_job_window", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(runner, "datetime", FixedDatetime)


def _first_pass(
    manifest_path: Path,
    manifest: dict[str, Any],
    checkpoint: dict[str, Any],
    client: FakeBQ,
    *,
    stop_before: int | None = None,
) -> Any:
    """The drill's inline DELETE block; `stop_before` simulates a clean stop or process death."""
    ledger = runner._private_receipt_path(manifest_path, "bytes_ledger.md")
    targets = runner.m8_targets_from_manifest(manifest)
    recorder = runner._make_delete_job_recorder(manifest_path, checkpoint)
    calls = {"n": 0}

    def before_job() -> int:
        calls["n"] += 1
        if stop_before is not None and calls["n"] > stop_before:
            raise Crash("process died")
        total, _ = runner._read_ledger(ledger)
        return runner.M8_CUMULATIVE_BYTES_CAP - total

    return erasure.apply_m8_cloud_erasure(
        client,
        targets,
        SUBJECT,
        project_id=PROJECT,
        apply=True,
        before_job=before_job,
        job_labels=runner._job_labels("m8-erasure-delete"),
        on_job=recorder,
    )


def _tree_text(root: Path) -> str:
    return "\n".join(p.read_text(encoding="utf-8", errors="replace") for p in sorted(root.glob("*")) if p.is_file())


def _finish_first_pass(manifest_path: Path, checkpoint: dict[str, Any]) -> None:
    checkpoint["phase"] = "ERASURE_IDEMPOTENCY_PASS"
    runner._write_json(runner._erasure_checkpoint_path(manifest_path), checkpoint)


def _crash_stop_before_delete(index: int):
    def crash(manifest_path: Path, manifest: dict[str, Any], checkpoint: dict[str, Any], client: FakeBQ) -> None:
        _first_pass(manifest_path, manifest, checkpoint, client, stop_before=index)

    return crash


def _crash_in_result_of_delete(index: int):
    def crash(manifest_path: Path, manifest: dict[str, Any], checkpoint: dict[str, Any], client: FakeBQ) -> None:
        seen = {"n": 0}

        def hook(kind: str, job: Any) -> None:
            if kind == "result":
                if seen["n"] == index:
                    job.execute()  # the DML finished server-side
                    raise Crash("process died while waiting for the result")
                seen["n"] += 1

        client.hook = hook
        _first_pass(manifest_path, manifest, checkpoint, client)

    return crash


def _crash_in_idempotency_pass(after: int):
    def crash(manifest_path: Path, manifest: dict[str, Any], checkpoint: dict[str, Any], client: FakeBQ) -> None:
        _first_pass(manifest_path, manifest, checkpoint, client)
        _finish_first_pass(manifest_path, checkpoint)
        _first_pass(manifest_path, manifest, checkpoint, client, stop_before=after)

    return crash


def _crash_in_verifying(
    manifest_path: Path, manifest: dict[str, Any], checkpoint: dict[str, Any], client: FakeBQ
) -> None:
    _first_pass(manifest_path, manifest, checkpoint, client)
    _finish_first_pass(manifest_path, checkpoint)
    _first_pass(manifest_path, manifest, checkpoint, client)
    checkpoint["phase"] = "VERIFYING"
    runner._write_json(runner._erasure_checkpoint_path(manifest_path), checkpoint)
    raise Crash("process died before verification")


CRASH_POINTS = (
    [(f"first_pass_clean_stop_before_delete_{i}", _crash_stop_before_delete(i)) for i in range(5)]
    + [(f"first_pass_death_in_result_of_delete_{i}", _crash_in_result_of_delete(i)) for i in range(5)]
    + [(f"idempotency_pass_death_after_{k}", _crash_in_idempotency_pass(k)) for k in (0, 2, 4)]
    + [("verifying_phase_cold_start", _crash_in_verifying)]
)


def _start_and_crash(root: Path, crash: Any) -> tuple[Path, FakeBQ]:
    manifest_path, manifest, checkpoint, created, expires = _build_private_dir(root)
    client = FakeBQ(created, expires)
    try:
        crash(manifest_path, manifest, checkpoint, client)
    except Crash:
        pass
    client.hook = None  # a fresh process has no hooks; only disk and server state survive
    return manifest_path, client


@pytest.mark.parametrize("name,crash", CRASH_POINTS, ids=[name for name, _ in CRASH_POINTS])
def test_cold_resume_completes_after_every_crash_point(name: str, crash: Any, tmp_path: Path) -> None:
    manifest_path, client = _start_and_crash(tmp_path / name, crash)
    root = manifest_path.parent
    manifest = runner._read_manifest(manifest_path)

    receipt = runner._run_m8_1(client, manifest, manifest_path, resume=True)

    assert receipt["status"] == "LOGICAL_PURGE_CONFIRMED"
    for table in TABLES:
        control_rows = 2 if "snap" in table else 1
        assert receipt["after_counts"][table]["subject_rows"] == 0
        assert receipt["after_counts"][table]["control_rows"] == control_rows
        assert receipt["historical_subject_counts_at_fixed_timestamp"][table] == control_rows
        assert [row["customer_token"] for row in client.tables[table]].count(SUBJECT) == 0
    assert list(receipt["rerun_deleted_rows"]) == [0, 0, 0, 0, 0]
    checkpoint = json.loads((root / "erasure_attempts.json").read_text(encoding="utf-8"))
    assert checkpoint["phase"] == "COMPLETE"
    assert runner._pending_ledger_entries(root / "bytes_ledger.md") == []
    private_text = _tree_text(root)
    assert SUBJECT not in private_text and CONTROL not in private_text


def test_process_death_before_job_insert_stays_fail_closed(tmp_path: Path) -> None:
    """A death after the SUBMISSION_PENDING reservation but before jobs.insert cannot be proven terminal."""

    def crash(manifest_path: Path, manifest: dict[str, Any], checkpoint: dict[str, Any], client: FakeBQ) -> None:
        seen = {"n": 0}

        def hook(kind: str, payload: Any) -> None:
            if kind == "query" and payload.startswith("DELETE"):
                if seen["n"] == 2:
                    raise Crash("process died during jobs.insert")
                seen["n"] += 1

        client.hook = hook
        _first_pass(manifest_path, manifest, checkpoint, client)

    manifest_path, client = _start_and_crash(tmp_path / "death_before_insert", crash)
    root = manifest_path.parent
    deletes_before = client.deletes

    with pytest.raises(runner.M8CloudGuardError, match="terminal-unknown"):
        runner._run_m8_1(client, runner._read_manifest(manifest_path), manifest_path, resume=True)

    pending = runner._pending_ledger_entries(root / "bytes_ledger.md")
    assert len(pending) == 1 and pending[0]["reserved_bytes"] > 0
    assert client.deletes == deletes_before  # no new DELETE is submitted while a reservation is unresolved


def test_resume_refuses_a_checkpoint_bound_to_a_different_manifest(tmp_path: Path) -> None:
    manifest_path, client = _start_and_crash(tmp_path / "manifest_drift", _crash_stop_before_delete(2))
    manifest = runner._read_manifest(manifest_path)
    manifest["retention"]["partition_date_utc"] = "2099-01-01"
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")

    with pytest.raises(runner.M8CloudGuardError):
        runner._run_m8_1(client, runner._read_manifest(manifest_path), manifest_path, resume=True)
    assert client.deletes == 2


def test_fixture_clock_stays_inside_the_real_m3_m4_source_cap(tmp_path: Path) -> None:
    """The pinned fixture clock keeps expiry inside December 2026 and the 14-day policy."""
    assert erasure.M8_M3_M4_SOURCE_RETENTION_CAP_UTC == M3_M4_SOURCE_RETENTION_CAP_UTC
    assert FROZEN_NOW.date().isoformat() == "2026-12-18"
    _, manifest, checkpoint, created, expires = _build_private_dir(tmp_path / "clock_fixture")

    assert manifest["retention"]["partition_date_utc"] == FROZEN_NOW.date().isoformat()
    assert expires == FROZEN_NOW + timedelta(days=13)
    assert expires < erasure.M8_M3_M4_SOURCE_RETENTION_CAP_UTC
    assert created + timedelta(days=14) >= expires
    assert checkpoint["pre_delete_timestamp_utc"] == _iso(FROZEN_NOW - timedelta(hours=1))


def test_expiry_beyond_the_2027_01_02_source_cap_still_raises_erasure_drill_error(tmp_path: Path) -> None:
    """Exceeding the real 2027-01-02 source cap must stay rejected (previously masked by the drifting fixture)."""
    _, manifest, _, _, _ = _build_private_dir(tmp_path / "cap_guard")
    beyond_cap = _iso(erasure.M8_M3_M4_SOURCE_RETENTION_CAP_UTC + timedelta(days=1))
    assert beyond_cap == "2027-01-03T00:00:00Z"
    tampered = copy.deepcopy(manifest)
    for entry in tampered["table_manifest"]:
        entry["table_expiration_utc"] = beyond_cap
    tampered["retention"]["table_expiration_utc"] = beyond_cap

    with pytest.raises(erasure.ErasureDrillError, match="M3/M4 source retention cap"):
        runner.m8_targets_from_manifest(tampered)

    # The runner's pre-CREATE policy guard rejects the same manifest against a clock near the cap too.
    with pytest.raises(runner.M8CloudGuardError, match="source retention cap"):
        runner._validate_table_expiry_policy(
            {entry["table"]: entry for entry in tampered["table_manifest"]},
            now=erasure.M8_M3_M4_SOURCE_RETENTION_CAP_UTC - timedelta(days=5),
        )
