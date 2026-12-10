from __future__ import annotations

import json
import subprocess
import sys
from types import SimpleNamespace

import pytest

from labs.streaming_cdc import cli, pubsub_emulator
from labs.streaming_cdc.kafka_semantics import (
    _read_through_sentinel,
    _topic_name,
    _transaction_probe,
    _transactional_producer_options,
)
from labs.streaming_cdc.protobuf_lab import run_protobuf_compatibility
from labs.streaming_cdc.pubsub_emulator import _pull, kafka_pubsub_mapping


class _Response:
    def __init__(self, status_code: int, body: dict):
        self.status_code = status_code
        self._body = body
        self.text = json.dumps(body)

    def json(self):
        return self._body


class _SchemaRegistrySession:
    def __init__(self):
        self.calls = []
        self.responses = [
            _Response(200, {"compatibility": "BACKWARD"}),
            _Response(200, {"id": 17}),
            _Response(200, {"id": 18}),
            _Response(409, {"error_code": 409, "message": "schema is incompatible"}),
        ]

    def request(self, method, url, **kwargs):
        self.calls.append((method, url, kwargs))
        return self.responses.pop(0)


def test_kafka_topic_names_are_per_run_and_reject_unsafe_ids():
    assert _topic_name("run-1", "ordering") == "m7-semantics-run-1-ordering"
    with pytest.raises(ValueError, match="run ID"):
        _topic_name("run/unsafe", "ordering")


def test_idempotent_transaction_producer_uses_supported_in_flight_limit():
    options = _transactional_producer_options("", "m7-transaction-test")

    assert options == {
        "bootstrap_servers": [""],
        "transactional_id": "m7-transaction-test",
        "enable_idempotence": True,
        "acks": "all",
        "max_in_flight_requests_per_connection": 1,
    }


def test_protobuf_lab_requests_backward_compatibility_and_409(tmp_path):
    session = _SchemaRegistrySession()
    receipt_path = tmp_path / "protobuf-emulator.json"
    receipt = run_protobuf_compatibility(
        registry_url="http://localhost:18081",
        subject="emulator-protobuf-test-value",
        receipt_path=receipt_path,
        session=session,
    )

    assert receipt["environment_label"] == "Schema Registry local emulator"
    assert receipt["compatibility"] == "BACKWARD"
    assert receipt["compatible_change_accepted"] is True
    assert receipt["incompatible_change_status"] == 409
    assert len(receipt["steps"]) == 4
    assert session.calls[0][2]["json"] == {"compatibility": "BACKWARD"}
    assert session.calls[-1][2]["json"]["schemaType"] == "PROTOBUF"
    assert json.loads(receipt_path.read_text(encoding="utf-8")) == receipt
    assert "localhost" not in receipt_path.read_text(encoding="utf-8")


def test_kafka_pubsub_mapping_labels_every_row_as_emulator():
    rows = kafka_pubsub_mapping()
    assert len(rows) >= 4
    assert all(row["environment_label"] == "Pub/Sub emulator" for row in rows)
    assert any("acknowledgment" in row["mapping_note"] for row in rows)


def test_pubsub_pull_uses_bounded_custom_timeout():
    class _Subscriber:
        timeout = None

        def pull(self, *, request, timeout):
            self.timeout = timeout
            return SimpleNamespace(received_messages=[])

    subscriber = _Subscriber()

    assert _pull(subscriber, "", max_messages=1, timeout_seconds=1) == []
    assert subscriber.timeout == 1


def test_laptop_receipt_records_ram_shortfall_without_starting_compose(tmp_path, monkeypatch):
    evidence = tmp_path / "evidence"
    state = tmp_path / "state"
    monkeypatch.setattr(cli, "EVIDENCE_DIR", evidence)
    monkeypatch.setattr(cli, "STATE_DIR", state)
    monkeypatch.setattr(cli, "available_memory_mib", lambda: 6143)
    monkeypatch.setattr(cli, "docker_memory_mib", lambda: 16384)
    monkeypatch.setattr(
        cli,
        "start_stack",
        lambda: (_ for _ in ()).throw(AssertionError("stack must not start below threshold")),
    )

    assert cli.laptop_receipt() == 2
    receipt_path = next(evidence.glob("laptop_receipt_*.json"))
    receipt = json.loads(receipt_path.read_text(encoding="utf-8"))
    assert receipt["minimum_free_ram_mib"] == 6144
    assert receipt["host_free_ram_mib"] == 6143
    assert receipt["preflight_passed"] is False
    assert receipt["stack_started"] is False
    assert "requires 6144 MiB" in receipt["reason"]


def test_laptop_receipt_runs_required_tests_and_tears_down(tmp_path, monkeypatch):
    evidence = tmp_path / "evidence"
    state = tmp_path / "state"
    state.mkdir()
    calls = {"start": 0, "teardown": []}
    monkeypatch.setattr(cli, "EVIDENCE_DIR", evidence)
    monkeypatch.setattr(cli, "STATE_DIR", state)
    monkeypatch.setattr(cli, "available_memory_mib", lambda: 6144)
    monkeypatch.setattr(cli, "docker_memory_mib", lambda: 16384)
    monkeypatch.setattr(cli, "_check_shared_docker_lock", lambda: None)
    monkeypatch.setattr(cli, "assert_stack_memory_budget", lambda: (6144, 16384))
    monkeypatch.setattr(cli, "start_stack", lambda: calls.__setitem__("start", 1))
    monkeypatch.setattr(
        cli,
        "stop_stack",
        lambda *, remove_volumes=False: calls["teardown"].append(remove_volumes),
    )

    def fake_run(command, **kwargs):
        if command[:3] == [sys.executable, "-m", "pytest"]:
            junit_arg = next(arg for arg in command if arg.startswith("--junitxml="))
            junit_path = junit_arg.split("=", 1)[1]
            with open(junit_path, "w", encoding="utf-8") as report:
                report.write(
                    '<testsuite tests="2"><testcase name="t1"/><testcase name="t4"/></testsuite>'
                )
            return subprocess.CompletedProcess(command, 0, "2 passed", "")
        return subprocess.CompletedProcess(command, 0, "", "")

    monkeypatch.setattr(cli.subprocess, "run", fake_run)
    assert cli.laptop_receipt() == 0
    receipt_path = next(evidence.glob("laptop_receipt_*.json"))
    receipt = json.loads(receipt_path.read_text(encoding="utf-8"))
    assert calls == {"start": 1, "teardown": [True]}
    assert receipt["status"] == "PASS"
    assert receipt["preflight_passed"] is True
    assert receipt["tests"] == {"tests": 2, "passed": 2, "failed": 0, "skipped": 0}
    assert receipt["teardown_succeeded"] is True


def test_pubsub_runner_sets_emulator_endpoint_and_tears_down(tmp_path, monkeypatch):
    calls = []
    monkeypatch.setenv("PUBSUB_EMULATOR_HOST", "prior-local-emulator")
    monkeypatch.delenv("PUBSUB_PROJECT_ID", raising=False)

    def fake_compose(*args, **kwargs):
        calls.append((args, kwargs))
        return object()

    def fake_scenarios(project_id):
        assert pubsub_emulator.os.environ["PUBSUB_EMULATOR_HOST"] == "localhost:18085"
        assert pubsub_emulator.os.environ["PUBSUB_PROJECT_ID"] == project_id
        return {"environment_label": "Pub/Sub emulator", "ordering": {"in_publish_order": True}}

    monkeypatch.setattr(pubsub_emulator.subprocess, "run", fake_compose)
    monkeypatch.setattr(pubsub_emulator, "_run_scenarios", fake_scenarios)
    receipt_path = tmp_path / "pubsub-emulator.json"
    receipt = pubsub_emulator.run_pubsub_emulator_lab(receipt_path=receipt_path)

    assert [call[0][0][6] for call in calls] == ["up", "down"]
    assert pubsub_emulator.os.environ["PUBSUB_EMULATOR_HOST"] == "prior-local-emulator"
    assert "PUBSUB_PROJECT_ID" not in pubsub_emulator.os.environ
    assert receipt["environment_label"] == "Pub/Sub emulator"
    assert all(
        row["environment_label"] == "Pub/Sub emulator" for row in receipt["kafka_to_pubsub_mapping"]
    )
    assert json.loads(receipt_path.read_text(encoding="utf-8")) == receipt


# --- Kafka transaction isolation proof: offline negative controls -------------------------


class _FakeLog:
    """A single-partition log with transaction markers, like a Kafka partition."""

    def __init__(self):
        self.entries = []  # {"offset", "value", "state"}; state: pending/committed/aborted/marker

    def append(self, value, state):
        self.entries.append({"offset": len(self.entries), "value": value, "state": state})

    @property
    def end_offset(self):
        return len(self.entries)


class _FakeProducer:
    def __init__(self, log):
        self.log = log
        self.pending = []

    def init_transactions(self):
        pass

    def begin_transaction(self):
        self.pending = []

    def send(self, topic, *, key, value):
        self.log.append(value.decode("utf-8"), "pending")
        self.pending.append(self.log.entries[-1])
        return SimpleNamespace(get=lambda timeout: None)

    def commit_transaction(self):
        self._finish("committed")

    def abort_transaction(self):
        self._finish("aborted")

    def _finish(self, state):
        for entry in self.pending:
            entry["state"] = state
        self.log.append(f"<{state} marker>", "marker")

    def close(self, timeout=None):
        pass


class _FakeConsumer:
    """Returns every record of the log at once; `honors_isolation=False` models a leaky client."""

    def __init__(self, log, level, *, honors_isolation=True, deliver_sentinel=True):
        self.log = log
        self.level = level
        self.honors_isolation = honors_isolation
        self.deliver_sentinel = deliver_sentinel
        self.position_offset = 0
        self.closed = False

    def assign(self, partitions):
        pass

    def seek_to_beginning(self, *partitions):
        self.position_offset = 0

    def poll(self, timeout_ms=0, max_records=None):
        records = []
        for entry in self.log.entries:
            if entry["state"] in {"marker", "pending"}:
                continue
            if (
                entry["state"] == "aborted"
                and self.level == "read_committed"
                and self.honors_isolation
            ):
                continue
            if entry["value"] == "committed-sentinel" and not self.deliver_sentinel:
                continue
            records.append(
                SimpleNamespace(offset=entry["offset"], value=entry["value"].encode("utf-8"))
            )
        self.position_offset = self.log.end_offset if records else 0
        return {"tp": records} if records else {}

    def position(self, partition):
        return self.position_offset

    def end_offsets(self, partitions):
        return {partition: self.log.end_offset for partition in partitions}

    def close(self, autocommit=False):
        self.closed = True


def _run_transaction_probe(**consumer_options):
    log = _FakeLog()
    consumers = []

    def consumer_factory(level):
        consumer = _FakeConsumer(log, level, **consumer_options)
        consumers.append(consumer)
        return consumer

    receipt = _transaction_probe(
        "",
        "topic",
        "run-1",
        producer_factory=lambda options: _FakeProducer(log),
        consumer_factory=consumer_factory,
        partition=object(),
        read_timeout_seconds=0.3,
    )
    return receipt, log, consumers


def test_transaction_probe_proves_isolation_through_the_committed_sentinel():
    receipt, log, consumers = _run_transaction_probe()

    committed = receipt["read_committed"]
    uncommitted = receipt["read_uncommitted"]
    assert [r["value"] for r in committed["records"]] == ["committed-record", "committed-sentinel"]
    assert [r["value"] for r in uncommitted["records"]] == [
        "committed-record",
        "aborted-record",
        "committed-sentinel",
    ]
    # Data at offsets 0, 2, 4 with a transaction marker after each transaction.
    assert [r["offset"] for r in committed["records"]] == [0, 4]
    assert [r["offset"] for r in uncommitted["records"]] == [0, 2, 4]
    assert committed["stop_offset"] == uncommitted["stop_offset"] == log.end_offset == 6
    assert committed["end_offset"] == uncommitted["end_offset"] == 6
    assert receipt["aborted_record_visible_only_to_read_uncommitted"] is True
    assert all(consumer.closed for consumer in consumers)


def test_transaction_probe_fails_for_a_client_that_ignores_isolation():
    """Negative control: a client exposing aborted data in both modes must not pass.

    The previous proof stopped read_committed after one record and could not see
    this failure; reading through the sentinel in both modes makes it visible.
    """
    with pytest.raises(AssertionError, match=r"read_committed observed .*aborted-record"):
        _run_transaction_probe(honors_isolation=False)


def test_transaction_probe_fails_when_the_boundary_is_never_reached():
    with pytest.raises(TimeoutError, match="committed sentinel"):
        _run_transaction_probe(deliver_sentinel=False)


def test_read_through_sentinel_does_not_stop_on_a_mode_dependent_count():
    log = _FakeLog()
    producer = _FakeProducer(log)
    for value, finish in (
        ("a", "commit"),
        ("aborted-record", "abort"),
        ("committed-sentinel", "commit"),
    ):
        producer.begin_transaction()
        producer.send("topic", key=b"k", value=value.encode())
        if finish == "commit":
            producer.commit_transaction()
        else:
            producer.abort_transaction()
    leaky = _FakeConsumer(log, "read_committed", honors_isolation=False)

    observation = _read_through_sentinel(
        leaky, object(), sentinel="committed-sentinel", timeout_seconds=0.3
    )

    assert [r["value"] for r in observation["records"]] == [
        "a",
        "aborted-record",
        "committed-sentinel",
    ]


# --- Pub/Sub emulator: cleanup after a partial startup -----------------------------------


def _compose_verb(call):
    return call[0][0][6]


@pytest.mark.parametrize(
    "startup_error",
    [
        subprocess.TimeoutExpired(cmd="docker compose up", timeout=300),
        subprocess.CalledProcessError(1, "docker compose up"),
    ],
    ids=["timeout", "nonzero-exit"],
)
def test_pubsub_runner_tears_down_after_a_partial_startup(tmp_path, monkeypatch, startup_error):
    calls = []
    monkeypatch.setenv("PUBSUB_EMULATOR_HOST", "prior-local-emulator")
    monkeypatch.delenv("PUBSUB_PROJECT_ID", raising=False)

    def fake_compose(*args, **kwargs):
        calls.append((args, kwargs))
        if _compose_verb(calls[-1]) == "up":
            raise startup_error
        return object()

    monkeypatch.setattr(pubsub_emulator.subprocess, "run", fake_compose)
    monkeypatch.setattr(
        pubsub_emulator,
        "_run_scenarios",
        lambda project_id: (_ for _ in ()).throw(AssertionError("scenarios must not run")),
    )

    with pytest.raises(type(startup_error)) as raised:
        pubsub_emulator.run_pubsub_emulator_lab(receipt_path=tmp_path / "receipt.json")

    assert raised.value is startup_error
    assert [_compose_verb(call) for call in calls] == ["up", "down"]
    down = calls[1]
    assert down[0][0][3] == pubsub_emulator.COMPOSE_PROJECT
    assert "--remove-orphans" in down[0][0]
    assert down[1]["timeout"] == 90
    assert pubsub_emulator.os.environ["PUBSUB_EMULATOR_HOST"] == "prior-local-emulator"
    assert "PUBSUB_PROJECT_ID" not in pubsub_emulator.os.environ
    assert not (tmp_path / "receipt.json").exists()


def test_pubsub_runner_reports_cleanup_failure_without_hiding_the_startup_failure(
    tmp_path, monkeypatch
):
    startup_error = subprocess.CalledProcessError(1, "docker compose up")
    calls = []

    def fake_compose(*args, **kwargs):
        calls.append(args[0][6])
        if args[0][6] == "up":
            raise startup_error
        raise subprocess.TimeoutExpired(cmd="docker compose down", timeout=90)

    monkeypatch.setattr(pubsub_emulator.subprocess, "run", fake_compose)

    with pytest.raises(subprocess.CalledProcessError) as raised:
        pubsub_emulator.run_pubsub_emulator_lab(receipt_path=tmp_path / "receipt.json")

    assert raised.value is startup_error
    assert calls == ["up", "down"]
    assert any("teardown also failed" in note for note in raised.value.__notes__)


def test_pubsub_runner_fails_when_teardown_fails_after_a_successful_run(tmp_path, monkeypatch):
    def fake_compose(*args, **kwargs):
        if args[0][6] == "down":
            raise subprocess.CalledProcessError(1, "docker compose down")
        return object()

    monkeypatch.setattr(pubsub_emulator.subprocess, "run", fake_compose)
    monkeypatch.setattr(
        pubsub_emulator,
        "_run_scenarios",
        lambda project_id: {"environment_label": "Pub/Sub emulator"},
    )

    with pytest.raises(RuntimeError, match="teardown failed"):
        pubsub_emulator.run_pubsub_emulator_lab(receipt_path=tmp_path / "receipt.json")
