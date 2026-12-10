from __future__ import annotations

import json
import subprocess
import sys
from types import SimpleNamespace

import pytest

from labs.streaming_cdc import cli, pubsub_emulator
from labs.streaming_cdc.kafka_semantics import _topic_name, _transactional_producer_options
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
