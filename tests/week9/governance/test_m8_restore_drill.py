"""Offline safety and SQL-shape tests for the M8.2 restore runner."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

from scripts.m8_restore_drill import (
    DESTINATION_TABLE,
    RESTORE_LABELS,
    RestoreDrillError,
    _assert_outside_p3,
    _labels,
    _parse_utc,
    _resolve_copy_job,
    _row_multiset_sql,
    _schema_signature,
    _table_ref,
    _table_storage_bytes,
)


def test_p3_guard_refuses_the_entire_ict_soak_window() -> None:
    with pytest.raises(RestoreDrillError, match="08:55-10:15"):
        _assert_outside_p3(datetime(2026, 12, 10, 2, 0, tzinfo=timezone.utc))

    timeout_ms = _assert_outside_p3(datetime(2026, 12, 10, 1, 54, tzinfo=timezone.utc))
    assert 0 < timeout_ms <= 600_000
    after_window_ms = _assert_outside_p3(datetime(2026, 12, 10, 3, 16, tzinfo=timezone.utc))
    assert after_window_ms == 600_000


def test_identifier_and_label_freeze_are_exact() -> None:
    project = "p" + "x" * 4 + "z"
    assert _table_ref(project, "m8_restore", DESTINATION_TABLE).endswith(
        f"m8_restore.{DESTINATION_TABLE}"
    )
    with pytest.raises(RestoreDrillError, match="identifier"):
        _table_ref("bad project", "m8_restore", DESTINATION_TABLE)
    with pytest.raises(RestoreDrillError, match="labels"):
        _labels({"labels": {**RESTORE_LABELS, "phase": "m5"}})
    assert _labels({"labels": RESTORE_LABELS}) == RESTORE_LABELS


def test_clone_comparison_sql_uses_explicit_duplicate_preserving_projection() -> None:
    schema = [
        SimpleNamespace(name="order_id", field_type="INTEGER", mode="REQUIRED", fields=[]),
        SimpleNamespace(name="amount", field_type="NUMERIC", mode="NULLABLE", fields=[]),
    ]
    project = "p" + "x" * 4 + "z"
    sql = _row_multiset_sql(
        f"{project}.m_soak_marts.mart_soak_commerce_weather_daily",
        schema,
        "2026-12-10T02:03:04.123456Z",
    )
    assert "STRUCT(`order_id` AS `order_id`, `amount` AS `amount`)" in sql
    assert "FOR SYSTEM_TIME AS OF TIMESTAMP '2026-12-10T02:03:04.123456Z'" in sql
    assert "STRING_AGG(row_hash, '' ORDER BY row_hash)" in sql
    assert "SELECT *" not in sql
    assert _schema_signature(schema)[0]["name"] == "order_id"


def test_frozen_timestamp_must_be_timezone_aware() -> None:
    with pytest.raises(RestoreDrillError, match="offset"):
        _parse_utc("2026-12-10T02:03:04")
    assert _parse_utc("2026-12-10T02:03:04Z").tzinfo == timezone.utc


def test_publication_job_lookup_accepts_bigquery_lowercase_copy_type() -> None:
    project = "p" + "x" * 4 + "z"
    ended = datetime(2026, 12, 10, 2, 3, tzinfo=timezone.utc)
    expected = SimpleNamespace(
        job_id="copy-job",
        job_type="copy",
        destination=SimpleNamespace(
            project=project,
            dataset_id="m_soak_marts",
            table_id="mart_soak_commerce_weather_daily",
        ),
        state="DONE",
        error_result=None,
        ended=ended,
    )

    class FakeClient:
        @staticmethod
        def get_job(job_id: str, *, location: str) -> SimpleNamespace:
            assert job_id == "copy-job"
            assert location == "us-central1"
            return expected

    row = {"job_ids_json": json.dumps(["copy-job"])}
    assert _resolve_copy_job(FakeClient(), "us-central1", row, project) is expected




def test_storage_byte_parser_keeps_physical_bytes_separate_when_available() -> None:
    table = SimpleNamespace(
        to_api_repr=lambda: {"numTotalLogicalBytes": "1083", "numTotalPhysicalBytes": "512"}
    )
    assert _table_storage_bytes(table) == (1083, 512)

    table_without_physical = SimpleNamespace(to_api_repr=lambda: {"numBytes": "1083"})
    assert _table_storage_bytes(table_without_physical) == (1083, None)


def test_shared_ledger_formats_and_unresolved_reservation(tmp_path, monkeypatch) -> None:
    from scripts import m8_restore_drill as runner
    ledger = tmp_path / "ledger.md"
    monkeypatch.setattr(runner, "LEDGER_PATH", ledger)
    monkeypatch.setattr(runner, "_assert_outside_p3", lambda: 600000)
    ledger.write_text("# ledger\n| job_id | purpose | estimated_bytes | billed_bytes | status | reserved_bytes |\n| --- | --- | ---: | ---: | --- | ---: |\n| old | m8-restore | 10 | 7 | DONE |\n| new | m8-restore | 20 | 12 | TERMINAL_SUCCESS | 0 |\n| pending | m8-restore | 50 | PENDING | TERMINAL_UNKNOWN | 50 |\n")
    assert runner._current_ledger_bytes() == 69
    with pytest.raises(Exception, match="unresolved"):
        runner._new_job_config(SimpleNamespace(), purpose="m8-restore", dry_run=False, query_parameters=[])
    ledger.write_text(ledger.read_text() + "| malformed | bad |\n")
    with pytest.raises(Exception, match="malformed"):
        runner._current_ledger_bytes()


def test_unknown_job_blocks_next_query_and_reconciles_without_resubmission(tmp_path, monkeypatch) -> None:
    from dataforge.privacy import bigquery_jobs
    from scripts import m8_restore_drill as runner
    ledger = tmp_path / "ledger.md"
    ledger.write_text("# ledger\n| job_id | purpose | estimated_bytes | billed_bytes | status | reserved_bytes |\n| --- | --- | ---: | ---: | --- | ---: |\n")
    monkeypatch.setattr(runner, "LEDGER_PATH", ledger)
    monkeypatch.setattr(runner, "RESTORE_RECEIPT_PATH", tmp_path / "receipt.json")
    monkeypatch.setattr(runner, "_assert_outside_p3", lambda: 600000)
    clock = SimpleNamespace(value=0.0)
    def sleep(seconds):
        clock.value += seconds
    original = bigquery_jobs.settle_m8_query
    monkeypatch.setattr(runner, "settle_m8_query", lambda *a, **kw: original(*a, **{**kw, "drain_timeout_seconds": 2, "sleep_fn": sleep, "monotonic_fn": lambda: clock.value}))
    job = SimpleNamespace(job_id="", state="RUNNING", labels={"team": "dataforge", "phase": "m8", "purpose": "m8-restore-verify"}, created=None, started=None, ended=None, total_bytes_billed=None, error_result=None, total_bytes_processed=0)
    def result(**kwargs):
        raise TimeoutError()
    job.result = result
    class Client:
        submissions = 0
        def query(self, sql, **kwargs):
            self.submissions += 1
            job.job_id = kwargs["job_id"]
            return job
        def get_job(self, job_id, **kwargs):
            assert job_id == job.job_id
            return job
        def cancel_job(self, *args, **kwargs):
            return True
    client = Client()
    config = SimpleNamespace(maximum_bytes_billed=500, job_timeout_ms=100000)
    with pytest.raises(runner.RestoreDrillError, match="not settled"):
        runner._submit_settled(client, sql="SELECT 1", config=config, purpose="m8-restore-verify", location="us-central1", estimated=10)
    assert client.submissions == 1 and runner._current_ledger_bytes() == 500
    with pytest.raises(Exception, match="unresolved"):
        runner._submit_settled(client, sql="SELECT 1", config=config, purpose="m8-restore-verify", location="us-central1", estimated=10)
    job.state = "DONE"
    job.total_bytes_billed = 3
    runner._reconcile_restore_jobs(client, "us-central1")
    assert client.submissions == 1 and runner._current_ledger_bytes() == 3


def test_lost_submission_response_recovers_exact_job_id(tmp_path, monkeypatch) -> None:
    from scripts import m8_restore_drill as runner
    ledger = tmp_path / "ledger.md"
    ledger.write_text("# ledger\n| job_id | purpose | estimated_bytes | billed_bytes | status | reserved_bytes |\n| --- | --- | ---: | ---: | --- | ---: |\n")
    monkeypatch.setattr(runner, "LEDGER_PATH", ledger)
    monkeypatch.setattr(runner, "RESTORE_RECEIPT_PATH", tmp_path / "receipt.json")
    monkeypatch.setattr(runner, "_assert_outside_p3", lambda: 600000)
    class Client:
        count = 0
        job = None
        def query(self, sql, **kwargs):
            self.count += 1
            self.job = SimpleNamespace(job_id=kwargs["job_id"], state="DONE", labels={"team": "dataforge", "phase": "m8", "purpose": "m8-restore-verify"}, created=None, started=None, ended=None, total_bytes_billed=20, total_bytes_processed=10, error_result=None, result=lambda **kw: [{"ok": True}])
            raise TimeoutError("response lost")
        def get_job(self, job_id, **kwargs):
            assert job_id == self.job.job_id
            return self.job
    client = Client()
    rows, job = runner._submit_settled(client, sql="SELECT 1", config=SimpleNamespace(maximum_bytes_billed=500, job_timeout_ms=100000), purpose="m8-restore-verify", location="us-central1", estimated=10)
    assert rows == [{"ok": True}] and job is client.job and client.count == 1
    assert runner._current_ledger_bytes() == 20


def test_exhausted_shared_six_column_ledger_refuses_admission(tmp_path, monkeypatch) -> None:
    from scripts import m8_restore_drill as runner
    ledger = tmp_path / "ledger.md"
    ledger.write_text(f"# ledger\n| job_id | purpose | estimated_bytes | billed_bytes | status | reserved_bytes |\n| --- | --- | ---: | ---: | --- | ---: |\n| old | m8-restore | 10 | {runner.CUMULATIVE_BYTES} | DONE | 0 |\n")
    monkeypatch.setattr(runner, "LEDGER_PATH", ledger)
    monkeypatch.setattr(runner, "_assert_outside_p3", lambda: 600000)
    with pytest.raises(runner.RestoreDrillError, match="exhausted"):
        runner._new_job_config(SimpleNamespace(), purpose="m8-restore", dry_run=False, query_parameters=[])


@pytest.mark.parametrize("cancel", [False, "raise"])
def test_failed_cancellation_keeps_reservation(tmp_path, monkeypatch, cancel) -> None:
    from dataforge.privacy import bigquery_jobs
    from scripts import m8_restore_drill as runner
    ledger = tmp_path / "ledger.md"
    ledger.write_text("# ledger\n| job_id | purpose | estimated_bytes | billed_bytes | status | reserved_bytes |\n| --- | --- | ---: | ---: | --- | ---: |\n")
    monkeypatch.setattr(runner, "LEDGER_PATH", ledger)
    monkeypatch.setattr(runner, "RESTORE_RECEIPT_PATH", tmp_path / "receipt.json")
    monkeypatch.setattr(runner, "_assert_outside_p3", lambda: 600000)
    clock = SimpleNamespace(value=0.0)
    def sleep(seconds):
        clock.value += seconds
    original = bigquery_jobs.settle_m8_query
    monkeypatch.setattr(runner, "settle_m8_query", lambda *a, **kw: original(*a, **{**kw, "drain_timeout_seconds": 2, "sleep_fn": sleep, "monotonic_fn": lambda: clock.value}))
    job = SimpleNamespace(job_id="", state="RUNNING", labels={}, created=None, started=None, ended=None, total_bytes_billed=None, error_result=None, total_bytes_processed=0)
    def result(**kwargs):
        raise TimeoutError()
    job.result = result
    class Client:
        def query(self, sql, **kwargs):
            job.job_id = kwargs["job_id"]
            return job
        def get_job(self, job_id, **kwargs):
            return job
        def cancel_job(self, job_id, **kwargs):
            if cancel == "raise":
                raise RuntimeError("cancel failed")
            return False
    with pytest.raises(runner.RestoreDrillError, match="not settled"):
        runner._submit_settled(Client(), sql="SELECT 1", config=SimpleNamespace(maximum_bytes_billed=500, job_timeout_ms=100000), purpose="m8-restore-verify", location="us-central1", estimated=10)
    assert runner._current_ledger_bytes() == 500


def test_cold_resume_running_and_delayed_billing_blocks_new_work(tmp_path, monkeypatch) -> None:
    from dataforge.privacy import bigquery_jobs
    from scripts import m8_restore_drill as runner
    ledger = tmp_path / "ledger.md"
    ledger.write_text("# ledger\n| job_id | purpose | estimated_bytes | billed_bytes | status | reserved_bytes |\n| --- | --- | ---: | ---: | --- | ---: |\n| exact | m8-restore | 10 | PENDING | TERMINAL_UNKNOWN | 500 |\n")
    monkeypatch.setattr(runner, "LEDGER_PATH", ledger)
    monkeypatch.setattr(runner, "RESTORE_RECEIPT_PATH", tmp_path / "receipt.json")
    monkeypatch.setattr(runner, "_assert_outside_p3", lambda: 600000)
    clock = SimpleNamespace(value=0.0)
    def sleep(seconds):
        clock.value += seconds
    original = bigquery_jobs.reconcile_m8_job
    monkeypatch.setattr(runner, "reconcile_m8_job", lambda *a, **kw: original(*a, **{**kw, "drain_timeout_seconds": 2, "sleep_fn": sleep, "monotonic_fn": lambda: clock.value}))
    job = SimpleNamespace(job_id="exact", state="RUNNING", labels={"team": "dataforge", "phase": "m8", "purpose": "m8-restore"}, created=None, started=None, ended=None, total_bytes_billed=None, total_bytes_processed=0, error_result=None)
    class Client:
        def get_job(self, job_id, **kwargs):
            assert job_id == "exact"
            return job
    client = Client()
    for state in ("RUNNING", "DONE"):
        job.state = state
        with pytest.raises(runner.RestoreDrillError, match="did not settle"):
            runner._reconcile_restore_jobs(client, "us-central1")
        assert runner._current_ledger_bytes() == 500
    job.total_bytes_billed = 12
    runner._reconcile_restore_jobs(client, "us-central1")
    assert runner._current_ledger_bytes() == 12


def test_terminal_validation_error_settles_zero_in_restore_entrypoint(tmp_path, monkeypatch) -> None:
    from scripts import m8_restore_drill as runner
    ledger = tmp_path / "ledger.md"
    ledger.write_text("# ledger\n| job_id | purpose | estimated_bytes | billed_bytes | status | reserved_bytes |\n| --- | --- | ---: | ---: | --- | ---: |\n")
    monkeypatch.setattr(runner, "LEDGER_PATH", ledger)
    monkeypatch.setattr(runner, "RESTORE_RECEIPT_PATH", tmp_path / "receipt.json")
    monkeypatch.setattr(runner, "_assert_outside_p3", lambda: 600000)
    job = SimpleNamespace(job_id="", state="DONE", labels={"team": "dataforge", "phase": "m8", "purpose": "m8-restore"}, created=None, started=None, ended=None, total_bytes_billed=None, total_bytes_processed=None, error_result={"reason": "invalidQuery"})
    def result(**kwargs):
        raise ValueError("invalid query")
    job.result = result
    class Client:
        def query(self, sql, **kwargs):
            job.job_id = kwargs["job_id"]
            return job
        def get_job(self, job_id, **kwargs):
            return job
    with pytest.raises(runner.RestoreDrillError, match="not settled"):
        runner._submit_settled(Client(), sql="bad sql", config=SimpleNamespace(maximum_bytes_billed=500, job_timeout_ms=100000), purpose="m8-restore", location="us-central1", estimated=10, clone=True)
    assert runner._current_ledger_bytes() == 0
    assert runner._ledger_entries(ledger)[0]["status"] == "TERMINAL_ERROR"
    assert runner._read_json(runner.RESTORE_RECEIPT_PATH)["clone_job_id"] == job.job_id


def test_clone_recovers_from_settled_ledger_without_receipt_job_record(tmp_path, monkeypatch) -> None:
    from scripts import m8_restore_drill as runner
    ledger = tmp_path / "ledger.md"
    ledger.write_text("# ledger\n| job_id | purpose | estimated_bytes | billed_bytes | status | reserved_bytes |\n| --- | --- | ---: | ---: | --- | ---: |\n| exact | m8-restore | 10 | 0 | TERMINAL_SUCCESS | 0 |\n")
    monkeypatch.setattr(runner, "LEDGER_PATH", ledger)
    job = SimpleNamespace(state="DONE", error_result=None, labels={"team": "dataforge", "phase": "m8", "purpose": "m8-restore"}, job_type="query", query="CREATE TABLE destination CLONE source FOR SYSTEM_TIME AS OF timestamp")
    class Client:
        def get_job(self, job_id, **kwargs):
            assert job_id == "exact"
            return job
    assert runner._recover_clone_job(Client(), "exact", "us-central1", "destination", "source", "timestamp") is job
    job.state = "RUNNING"
    with pytest.raises(runner.RestoreDrillError, match="does not prove"):
        runner._recover_clone_job(Client(), "exact", "us-central1", "destination", "source", "timestamp")


@pytest.fixture
def apply_crash_harness(tmp_path, monkeypatch):
    """Run the full restore path with a durable fake server and ledger, no cloud."""
    from google.api_core.exceptions import NotFound
    from google.cloud import bigquery

    from dataforge.privacy import bigquery_jobs
    from scripts import m8_restore_drill as runner

    class FixedDatetime(datetime):
        @classmethod
        def now(cls, tz=None):
            return cls(2026, 12, 10, 12, tzinfo=timezone.utc)

    def parse(value):
        return FixedDatetime.fromisoformat(value.replace("Z", "+00:00"))
    project = "p" + "x" * 4 + "z"
    source_ref = f"{project}.{runner.SOURCE_DATASET}.{runner.SOURCE_TABLE}"
    destination_ref = f"{project}.{runner.DESTINATION_DATASET}.{runner.DESTINATION_TABLE}"
    source_time = parse("2026-12-10T02:03:40.664Z")
    expiry = parse("2026-12-24T00:00:00Z")
    manifest = tmp_path / "manifest.json"
    manifest.write_text(json.dumps({"project_id": project, "location": runner.LOCATION, "m8_2_restore": {
        "status": "FROZEN_BEFORE_CLONE", "destination_absent_at_freeze": True,
        "destination_table": runner.DESTINATION_TABLE, "source_table": source_ref,
        "destination_expiration_utc": expiry.isoformat(), "source_timestamp_utc": source_time.isoformat(),
        "source_dataset_max_time_travel_hours": 168, "publication_copy_job_state": "DONE",
        "destination_labels": runner.RESTORE_LABELS,
    }}))
    ledger = tmp_path / "ledger.md"
    ledger.write_text("# ledger\n| job_id | purpose | estimated_bytes | billed_bytes | status | reserved_bytes |\n| --- | --- | ---: | ---: | --- | ---: |\n")
    receipt_path = tmp_path / "receipt.json"
    field = SimpleNamespace(name="x", field_type="INTEGER", mode="NULLABLE", fields=[])
    source = SimpleNamespace(schema=[field], created=parse("2026-12-07T11:57:34Z"), table_type="TABLE", num_bytes=1083)
    destination = SimpleNamespace(
        schema=[field], table_type="TABLE", labels=runner.RESTORE_LABELS, expires=expiry, num_bytes=1083,
        clone_definition=SimpleNamespace(base_table_reference=SimpleNamespace(
            project=project, dataset_id=runner.SOURCE_DATASET, table_id=runner.SOURCE_TABLE)),
        to_api_repr=lambda: {"numTotalLogicalBytes": "1083", "numTotalPhysicalBytes": "2766"},
    )
    class Client:
        job = None
        submissions = 0
        read_submissions = 0
        jobs = {}
        def get_table(self, name):
            if name == source_ref:
                return source
            if name == destination_ref and self.job is not None:
                return destination
            raise NotFound("not present")
        def query(self, sql, **kwargs):
            config = kwargs["job_config"]
            if config.dry_run:
                return SimpleNamespace(total_bytes_processed=1)
            is_clone = sql.startswith("CREATE TABLE")
            if is_clone:
                self.submissions += 1
                assert self.submissions == 1
            else:
                self.read_submissions += 1
                assert self.read_submissions <= 2
            job = SimpleNamespace(
                job_id=kwargs["job_id"], state="DONE", error_result=None,
                labels=dict(config.labels),
                job_type="query", query=sql, created=parse("2026-12-10T08:20:23.132Z"),
                started=parse("2026-12-10T08:20:23.421Z"),
                ended=parse("2026-12-10T08:20:24.194Z" if is_clone else "2026-12-10T08:20:28.626Z"),
                total_bytes_billed=0, total_bytes_processed=0,
                result=lambda **kw: [] if is_clone else [{"row_count": 24, "multiset_sha256": "fixture-hash"}],
            )
            self.jobs[job.job_id] = job
            if is_clone:
                self.job = job
            return job
        def get_job(self, job_id, **kwargs):
            return self.jobs[job_id]
    client = Client()
    monkeypatch.setattr(runner, "datetime", FixedDatetime)
    monkeypatch.setattr(runner, "M8_FREEZE_PATH", manifest)
    monkeypatch.setattr(runner, "LEDGER_PATH", ledger)
    monkeypatch.setattr(runner, "RESTORE_RECEIPT_PATH", receipt_path)
    monkeypatch.setattr(runner, "_assert_outside_p3", lambda: 600000)
    monkeypatch.setattr(bigquery, "Client", lambda **kw: client)
    clock = SimpleNamespace(value=0.0)
    def sleep(seconds):
        clock.value += seconds
    timing = {"drain_timeout_seconds": 2, "sleep_fn": sleep, "monotonic_fn": lambda: clock.value}
    monkeypatch.setattr(runner, "settle_m8_query", lambda *a, **kw:
                        bigquery_jobs.settle_m8_query(*a, **{**kw, **timing}))
    monkeypatch.setattr(runner, "reconcile_m8_job", lambda *a, **kw:
                        bigquery_jobs.reconcile_m8_job(*a, **{**kw, **timing}))
    return SimpleNamespace(runner=runner, client=client, receipt=receipt_path,
                           source=source_ref, destination=destination_ref, timestamp=source_time)


@pytest.mark.parametrize("write_boundary", range(1, 10))
def test_apply_resumes_after_each_receipt_write_boundary(apply_crash_harness, monkeypatch, write_boundary):
    h = apply_crash_harness
    original_write = h.runner._write_json
    writes = []
    class SimulatedDeath(BaseException):
        pass
    def crash_after_write(path, value):
        original_write(path, value)
        if path == h.receipt:
            writes.append(value.copy())
            if len(writes) == write_boundary:
                raise SimulatedDeath()
    monkeypatch.setattr(h.runner, "_write_json", crash_after_write)
    with pytest.raises(SimulatedDeath):
        h.runner._apply()
    monkeypatch.setattr(h.runner, "_write_json", original_write)
    if write_boundary == 1:
        # ID persisted but no submission occurred: conservatively refuse a second CREATE.
        with pytest.raises(RestoreDrillError, match="already recorded"):
            h.runner._apply()
        assert h.client.submissions == 0
        return
    h.runner._apply()
    receipt = h.runner._read_json(h.receipt)
    assert receipt["status"] == "RESTORED_AND_VERIFIED"
    assert h.client.submissions == 1
    assert h.client.read_submissions == 2
    assert receipt["submitted_at_utc"] == "2026-12-10T08:20:23.132000Z"
    assert receipt["clone_started_at_utc"] == "2026-12-10T08:20:23.421000Z"
    assert receipt["clone_ended_at_utc"] == "2026-12-10T08:20:24.194000Z"
    assert receipt["restore_rto_seconds"] == 5.494


@pytest.mark.parametrize("missing", [
    ("submitted_at_utc",), ("clone_started_at_utc",), ("clone_ended_at_utc",),
    ("submitted_at_utc", "clone_started_at_utc"), ("submitted_at_utc", "clone_ended_at_utc"),
    ("clone_started_at_utc", "clone_ended_at_utc"),
    ("submitted_at_utc", "clone_started_at_utc", "clone_ended_at_utc"),
])
def test_apply_recovers_each_missing_legacy_timestamp(apply_crash_harness, missing):
    h = apply_crash_harness
    h.runner._apply()
    receipt = h.runner._read_json(h.receipt)
    for key in missing:
        receipt.pop(key)
    h.runner._write_json(h.receipt, receipt)
    h.runner._apply()
    receipt = h.runner._read_json(h.receipt)
    assert receipt["status"] == "RESTORED_AND_VERIFIED"
    assert all(receipt.get(key) for key in ("submitted_at_utc", "clone_started_at_utc", "clone_ended_at_utc"))
    assert h.client.submissions == 1


@pytest.mark.parametrize("invalid", ["contradictory", "missing", "naive", "out_of_order"])
def test_apply_rejects_invalid_terminal_job_timestamps(apply_crash_harness, invalid):
    h = apply_crash_harness
    h.runner._apply()
    if invalid == "contradictory":
        receipt = h.runner._read_json(h.receipt)
        receipt["clone_started_at_utc"] = "2026-12-10T08:20:23Z"
        h.runner._write_json(h.receipt, receipt)
    elif invalid == "missing":
        h.client.job.started = None
    elif invalid == "naive":
        h.client.job.started = h.client.job.started.replace(tzinfo=None)
    else:
        h.client.job.started = h.client.job.ended.replace(year=2027)
        receipt = h.runner._read_json(h.receipt)
        receipt.pop("clone_started_at_utc")
        h.runner._write_json(h.receipt, receipt)
    with pytest.raises(RestoreDrillError):
        h.runner._apply()
    assert h.client.submissions == 1
