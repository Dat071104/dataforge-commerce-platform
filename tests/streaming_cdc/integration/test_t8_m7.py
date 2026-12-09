from __future__ import annotations

import csv
import hashlib
import json
import os
import subprocess
import time
import uuid
from collections import Counter, defaultdict
from datetime import datetime
from pathlib import Path

import pytest

from labs.streaming_cdc.dlq import CUSTOMERS_DLQ_TOPIC, CUSTOMERS_TOPIC

if os.environ.get("RUN_DATAFORGE_W8_INTEGRATION") != "1":
    pytest.skip("Week 8 Compose integration suite is opt-in", allow_module_level=True)

requests = pytest.importorskip("requests", reason="Week 8 integration dependencies are required")
kafka = pytest.importorskip("kafka", reason="Week 8 Kafka probe dependency is required")
KafkaConsumer = kafka.KafkaConsumer
KafkaProducer = kafka.KafkaProducer

REPO_ROOT = Path(__file__).resolve().parents[3]
COMPOSE_FILE = REPO_ROOT / "labs" / "streaming_cdc" / "compose.yaml"
PROJECT = "dataforge-w8"
FIXTURE_DIR = REPO_ROOT / "tests" / "streaming_cdc" / "fixtures" / "scd2"
EVIDENCE_DIR = REPO_ROOT / "docs" / "week8" / "evidence"
RUN_ID = uuid.uuid4().hex[:8]
_STATUS_URL: str | None = None
_BOOTSTRAP_SERVERS: str | None = None


def _compose(*args: str, timeout: int = 120) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [
            "docker",
            "compose",
            "--project-name",
            PROJECT,
            "--file",
            str(COMPOSE_FILE),
            *args,
        ],
        cwd=REPO_ROOT,
        check=True,
        capture_output=True,
        text=True,
        timeout=timeout,
    )


def _status_url() -> str:
    global _STATUS_URL
    if _STATUS_URL is None:
        _STATUS_URL = f"http://{_compose('port', 'spark', '7079', timeout=30).stdout.strip()}"
    return _STATUS_URL


def _get_json(route: str, *, timeout: int = 10):
    response = requests.get(f"{_status_url()}{route}", timeout=timeout)
    response.raise_for_status()
    return response.json()


def _write_evidence(filename: str, payload: dict) -> None:
    EVIDENCE_DIR.mkdir(parents=True, exist_ok=True)
    (EVIDENCE_DIR / filename).write_text(
        json.dumps(payload, sort_keys=True, indent=2),
        encoding="utf-8",
    )


def _wait_until(predicate, label: str, *, timeout: int = 60, interval: float = 0.5):
    deadline = time.monotonic() + timeout
    last_error = None
    while time.monotonic() < deadline:
        try:
            result = predicate()
            if result:
                return result
        except (requests.RequestException, FileNotFoundError, json.JSONDecodeError) as exc:
            last_error = exc
        time.sleep(interval)
    raise AssertionError(f"timed out waiting for {label}; last error={last_error}")


def _load_fixture() -> tuple[list[dict], list[dict]]:
    with (FIXTURE_DIR / "scd2_changeset.jsonl").open(encoding="utf-8") as handle:
        records = [json.loads(line) for line in handle if line.strip()]
    grouped: dict[int, list[dict]] = defaultdict(list)
    for record in records:
        grouped[int(record["batch"])].append(record)
    return records, [grouped[batch_id] for batch_id in sorted(grouped)]


def _bootstrap_servers() -> str:
    global _BOOTSTRAP_SERVERS
    if _BOOTSTRAP_SERVERS is None:
        _BOOTSTRAP_SERVERS = _compose("port", "kafka", "19093", timeout=30).stdout.strip()
    return _BOOTSTRAP_SERVERS


def _send_customer_record(producer, *, key, value):
    key_bytes = None if key is None else json.dumps(key, sort_keys=True).encode("utf-8")
    value_bytes = None if value is None else json.dumps(value, sort_keys=True).encode("utf-8")
    return producer.send(
        CUSTOMERS_TOPIC,
        key=key_bytes,
        value=value_bytes,
        partition=0,
    ).get(timeout=30)


def _wait_for_customer_end(end_offset: int):
    def advanced():
        progress = _get_json("/progress/customers")
        for source in progress.get("sources", []):
            offsets = (source.get("endOffset") or {}).get(CUSTOMERS_TOPIC, {})
            if int(offsets.get("0", -1)) >= end_offset:
                return progress
        return None

    return _wait_until(
        advanced,
        f"customer SCD2 stream to consume offset range ending at {end_offset}",
        timeout=120,
    )


def _expected_contract() -> list[dict]:
    columns = [
        "customer_id",
        "segment",
        "province_id",
        "signup_date",
        "valid_from",
        "valid_to",
        "is_current",
        "is_deleted",
    ]
    rows = []
    with (FIXTURE_DIR / "scd2_expected.csv").open(encoding="utf-8", newline="") as handle:
        for raw in csv.DictReader(handle):
            normalized = {column: raw[column] for column in columns}
            normalized["valid_from"] = _timestamp_ms(raw["valid_from"])
            normalized["valid_to"] = None if not raw["valid_to"] else _timestamp_ms(raw["valid_to"])
            normalized["is_current"] = raw["is_current"] == "true"
            normalized["is_deleted"] = raw["is_deleted"] == "true"
            rows.append(normalized)
    return rows


def _timestamp_ms(value: str) -> int:
    return int(datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp() * 1000)


def _project_scd2(rows: list[dict]) -> list[dict]:
    columns = (
        "customer_id",
        "segment",
        "province_id",
        "signup_date",
        "valid_from",
        "valid_to",
        "is_current",
        "is_deleted",
    )
    return sorted(
        [{column: row[column] for column in columns} for row in rows],
        key=lambda row: (row["customer_id"], row["valid_from"], row["is_deleted"]),
    )


@pytest.fixture(scope="module")
def m7_customer_records():
    _, batches = _load_fixture()
    producer = KafkaProducer(bootstrap_servers=[_bootstrap_servers()])
    try:
        final_offset = -1
        for batch in batches:
            for record in sorted(batch, key=lambda item: item["seq"]):
                metadata = _send_customer_record(
                    producer,
                    key=record["key"],
                    value=record["value"],
                )
                final_offset = metadata.offset
            producer.flush(timeout=30)
            _wait_for_customer_end(final_offset + 1)

        invalid_messages = [
            (
                {"customer_id": "C900"},
                b"{not-json",
            ),
            (
                {"customer_id": "C901"},
                json.dumps({"op": "x"}).encode("utf-8"),
            ),
            (
                None,
                json.dumps(
                    {
                        "op": "c",
                        "before": None,
                        "after": {
                            "customer_id": "C902",
                            "segment": "retail",
                            "province_id": "P13",
                            "signup_date": "2025-09-18",
                        },
                        "source": {"lsn": 5000, "ts_ms": 1767230600000},
                        "transaction": {"total_order": 1},
                    }
                ).encode("utf-8"),
            ),
        ]
        for key, raw_value in invalid_messages:
            key_bytes = None if key is None else json.dumps(key).encode("utf-8")
            final_offset = (
                producer.send(
                    CUSTOMERS_TOPIC,
                    key=key_bytes,
                    value=raw_value,
                    partition=0,
                )
                .get(timeout=30)
                .offset
            )
        producer.flush(timeout=30)
        _wait_for_customer_end(final_offset + 1)
    finally:
        producer.close(timeout=30)

    def has_scd2_history():
        rows = _get_json("/tables/customer-scd2")
        return rows if len(rows) == 16 else None

    def has_quarantine_rows():
        rows = _get_json("/tables/customer-quarantine")
        return rows if len(rows) == 3 else None

    table = _wait_until(
        has_scd2_history,
        "16 customer SCD2 history rows",
        timeout=120,
    )
    quarantine = _wait_until(
        has_quarantine_rows,
        "three customer quarantine rows",
        timeout=120,
    )
    return {"table": table, "quarantine": quarantine, "last_offset": final_offset}


def test_t8_scd2_matches_the_shared_dbt_parity_fixture(m7_customer_records):
    actual = _project_scd2(m7_customer_records["table"])
    expected = _expected_contract()
    assert actual == expected
    digest = hashlib.sha256(
        json.dumps(actual, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()
    _write_evidence(
        "m7_scd2_parity.json",
        {"parity": True, "rows": len(actual), "contract_sha256": digest},
    )


def test_t9_replaying_the_same_offset_ranges_keeps_all_row_hashes(m7_customer_records):
    before = _get_json("/tables/customer-scd2")
    response = requests.post(f"{_status_url()}/admin/replay/customers", json={}, timeout=240)
    response.raise_for_status()
    receipt = response.json()
    after = _get_json("/tables/customer-scd2")
    assert receipt["unchanged"] is True
    assert receipt["before_row_sha256"] == receipt["after_row_sha256"]
    assert len(receipt["offset_batches"]) >= 4
    assert len(after) == len(before) == 16
    evidence = EVIDENCE_DIR / "m7_scd2_replay.json"
    assert evidence.exists()
    assert json.loads(evidence.read_text(encoding="utf-8")) == receipt


def test_t10_invalid_records_reach_the_dlq_and_quarantine_with_a_metric(m7_customer_records):
    quarantine = _get_json("/tables/customer-quarantine")
    classes = Counter(row["error_class"] for row in quarantine)
    assert classes == {
        "DeserializationError": 1,
        "NullKeyError": 1,
        "SchemaIncompatibleError": 1,
    }
    assert all(row["raw_value_b64"] for row in quarantine)
    assert all(row["timestamp"] for row in quarantine)
    metric = _get_json("/metrics/customer-dlq")
    assert metric["alert_threshold"] == 0.01
    assert metric["quarantined_records"] == 3
    assert metric["threshold_exceeded"] is True
    _write_evidence(
        "m7_customer_dlq.json",
        {
            "error_class_counts": dict(classes),
            "metric": metric,
            "quarantined_records": [
                {
                    key: row[key]
                    for key in (
                        "message_id",
                        "error_class",
                        "raw_key_b64",
                        "raw_value_b64",
                        "topic",
                        "partition",
                        "offset",
                        "timestamp",
                    )
                }
                for row in quarantine
            ],
        },
    )

    consumer = KafkaConsumer(
        CUSTOMERS_DLQ_TOPIC,
        bootstrap_servers=[_bootstrap_servers()],
        group_id=f"m7-dlq-check-{RUN_ID}",
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        consumer_timeout_ms=10_000,
    )
    try:
        records = list(consumer)
    finally:
        consumer.close(autocommit=False)
    assert len(records) == 3
    assert {json.loads(record.value)["error_class"] for record in records} == set(classes)


def test_t11_dlq_replay_is_idempotent_after_the_record_is_corrected(m7_customer_records):
    quarantine = _get_json("/tables/customer-quarantine")
    target = next(row for row in quarantine if row["error_class"] == "SchemaIncompatibleError")
    correction = {
        "message_id": target["message_id"],
        "key": {"customer_id": "C901"},
        "value": {
            "op": "c",
            "before": None,
            "after": {
                "customer_id": "C901",
                "segment": "retail",
                "province_id": "P14",
                "signup_date": "2025-10-19",
            },
            "source": {"lsn": 6000, "ts_ms": 1767231600000},
            "transaction": {"total_order": 1},
        },
    }
    first = requests.post(
        f"{_status_url()}/admin/replay/dlq",
        json={"corrections": [correction]},
        timeout=120,
    )
    first.raise_for_status()
    assert first.json()["results"][0]["applied"] is True

    second = requests.post(
        f"{_status_url()}/admin/replay/dlq",
        json={"corrections": [correction]},
        timeout=120,
    )
    second.raise_for_status()
    assert second.json()["results"][0]["applied"] is False
    customer_rows = [
        row for row in _get_json("/tables/customer-scd2") if row["customer_id"] == "C901"
    ]
    assert len(customer_rows) == 1
    assert customer_rows[0]["is_current"] is True
    assert customer_rows[0]["is_deleted"] is False
    replayed = next(
        row
        for row in _get_json("/tables/customer-quarantine")
        if row["message_id"] == target["message_id"]
    )
    assert replayed["replayed_at"] is not None
    assert replayed["replay_applied"] is True
    _write_evidence(
        "m7_dlq_replay.json",
        {
            "first_replay": first.json()["results"][0],
            "second_replay": second.json()["results"][0],
            "customer_rows": customer_rows,
        },
    )
