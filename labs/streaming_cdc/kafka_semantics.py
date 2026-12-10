"""Reproducible Kafka ordering, rebalance, commit, and transaction lab."""

from __future__ import annotations

import argparse
import json
import re
import time
from pathlib import Path
from typing import Any
from uuid import uuid4

_SAFE_ID = re.compile(r"^[a-zA-Z0-9_-]{1,40}$")


def _topic_name(run_id: str, suffix: str) -> str:
    if not _SAFE_ID.fullmatch(run_id):
        raise ValueError("run ID may contain only letters, digits, hyphens, and underscores")
    return f"m7-semantics-{run_id}-{suffix}"


def _create_topic(admin: Any, topic: str, partitions: int) -> None:
    from kafka.admin import NewTopic
    from kafka.errors import TopicAlreadyExistsError

    try:
        admin.create_topics([NewTopic(topic, num_partitions=partitions, replication_factor=1)])
    except TopicAlreadyExistsError as exc:
        raise RuntimeError(f"ephemeral lab topic unexpectedly exists: {topic}") from exc


def _consumer_records(consumer: Any, *, expected: int, timeout_seconds: float) -> list[Any]:
    deadline = time.monotonic() + timeout_seconds
    records = []
    while len(records) < expected and time.monotonic() < deadline:
        batches = consumer.poll(timeout_ms=250, max_records=max(1, expected - len(records)))
        for batch in batches.values():
            records.extend(batch)
    return records


def _wait_for_assignment(consumers: list[Any], *, timeout_seconds: float = 20) -> list[list[int]]:
    deadline = time.monotonic() + timeout_seconds
    assignments: list[list[int]] = [[] for _ in consumers]
    while time.monotonic() < deadline:
        for index, consumer in enumerate(consumers):
            consumer.poll(timeout_ms=250)
            assignments[index] = sorted(
                int(partition.partition) for partition in consumer.assignment()
            )
        if any(assignments):
            return assignments
    raise TimeoutError("Kafka consumer group did not receive a partition assignment")


def _key_order_probe(brokers: str, topic: str) -> dict[str, Any]:
    from kafka import KafkaConsumer, KafkaProducer, TopicPartition

    producer = KafkaProducer(
        bootstrap_servers=[brokers],
        acks="all",
        retries=3,
        key_serializer=lambda value: value.encode("utf-8"),
        value_serializer=lambda value: value.encode("utf-8"),
    )
    futures = [
        producer.send(topic, key="customer-1", value=f"sequence-{index:02d}") for index in range(8)
    ]
    metadata = [future.get(timeout=20) for future in futures]
    producer.flush(timeout=20)
    partitions = sorted({int(item.partition) for item in metadata})
    consumer = KafkaConsumer(
        bootstrap_servers=[brokers],
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        request_timeout_ms=15000,
        api_version_auto_timeout_ms=10000,
    )
    topic_partitions = [TopicPartition(topic, index) for index in range(3)]
    try:
        consumer.assign(topic_partitions)
        consumer.seek_to_beginning(*topic_partitions)
        messages = _consumer_records(consumer, expected=8, timeout_seconds=30)
    finally:
        consumer.close(autocommit=False)
        producer.close(timeout=20)
    keyed = sorted(
        (message.offset, message.value.decode("utf-8"))
        for message in messages
        if message.key == b"customer-1"
    )
    values = [value for _, value in keyed]
    if len(partitions) != 1 or values != [f"sequence-{index:02d}" for index in range(8)]:
        raise AssertionError("messages sharing one key did not stay ordered on a single partition")
    return {
        "environment_label": "Kafka local Compose",
        "key_label": "customer-1 synthetic key",
        "partition_ids": partitions,
        "values_in_offset_order": values,
        "ordered": True,
    }


def _rebalance_probe(brokers: str, topic: str, run_id: str) -> dict[str, Any]:
    from kafka import KafkaConsumer

    group = f"m7-rebalance-{run_id}"
    first = KafkaConsumer(
        bootstrap_servers=[brokers],
        group_id=group,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        session_timeout_ms=10000,
        heartbeat_interval_ms=3000,
        max_poll_interval_ms=60000,
        request_timeout_ms=15000,
        api_version_auto_timeout_ms=10000,
    )
    second = None
    try:
        first.subscribe([topic])
        initial = _wait_for_assignment([first])[0]
        second = KafkaConsumer(
            bootstrap_servers=[brokers],
            group_id=group,
            enable_auto_commit=False,
            auto_offset_reset="earliest",
            session_timeout_ms=10000,
            heartbeat_interval_ms=3000,
            max_poll_interval_ms=60000,
            request_timeout_ms=15000,
            api_version_auto_timeout_ms=10000,
        )
        second.subscribe([topic])
        deadline = time.monotonic() + 20
        joined = [[], []]
        while time.monotonic() < deadline:
            first.poll(timeout_ms=250)
            second.poll(timeout_ms=250)
            joined = [
                sorted(int(partition.partition) for partition in consumer.assignment())
                for consumer in (first, second)
            ]
            if joined[1] and len(set(joined[0] + joined[1])) == 3 and joined[0] != initial:
                break
        changed_on_join = joined[0] != initial and bool(joined[1])
        second.close(autocommit=False)
        second = None
        deadline = time.monotonic() + 20
        after_leave = []
        while time.monotonic() < deadline:
            first.poll(timeout_ms=250)
            after_leave = sorted(int(partition.partition) for partition in first.assignment())
            if len(after_leave) == 3:
                break
        changed_on_leave = len(after_leave) == 3 and after_leave != joined[0]
        if not changed_on_join or not changed_on_leave:
            raise AssertionError(
                "consumer join/leave did not change the observed partition assignment"
            )
        return {
            "environment_label": "Kafka local Compose",
            "initial_first_consumer_partitions": initial,
            "after_join_first_consumer_partitions": joined[0],
            "after_join_second_consumer_partitions": joined[1],
            "after_leave_first_consumer_partitions": after_leave,
            "assignment_changed_on_join": changed_on_join,
            "assignment_changed_on_leave": changed_on_leave,
        }
    finally:
        if second is not None:
            second.close(autocommit=False)
        first.close(autocommit=False)


def _commit_probe(brokers: str, topic: str, run_id: str) -> dict[str, Any]:
    from kafka import KafkaConsumer, KafkaProducer

    producer = KafkaProducer(bootstrap_servers=[brokers], acks="all")
    values = [f"commit-window-{run_id}-{index}".encode() for index in range(3)]
    for value in values:
        producer.send(topic, key=b"commit-lab", value=value).get(timeout=20)
    producer.flush(timeout=20)
    producer.close(timeout=20)

    auto_group = f"m7-auto-commit-{run_id}"
    automatic = KafkaConsumer(
        topic,
        bootstrap_servers=[brokers],
        group_id=auto_group,
        enable_auto_commit=True,
        auto_commit_interval_ms=1000,
        auto_offset_reset="earliest",
        request_timeout_ms=15000,
        api_version_auto_timeout_ms=10000,
    )
    auto_first = _consumer_records(automatic, expected=1, timeout_seconds=15)
    if not auto_first:
        automatic.close()
        raise TimeoutError("auto-commit probe did not receive its first record")
    automatic.poll(timeout_ms=1500)
    auto_first_id = auto_first[0].value.decode("utf-8")
    automatic.close()
    auto_restart = KafkaConsumer(
        topic,
        bootstrap_servers=[brokers],
        group_id=auto_group,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        request_timeout_ms=15000,
        api_version_auto_timeout_ms=10000,
    )
    try:
        auto_after_restart = _consumer_records(auto_restart, expected=2, timeout_seconds=15)
    finally:
        auto_restart.close(autocommit=False)
    auto_values_after_restart = [record.value.decode("utf-8") for record in auto_after_restart]
    auto_loss = auto_first_id not in auto_values_after_restart

    manual_group = f"m7-manual-commit-{run_id}"
    manual_first = KafkaConsumer(
        topic,
        bootstrap_servers=[brokers],
        group_id=manual_group,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        request_timeout_ms=15000,
        api_version_auto_timeout_ms=10000,
    )
    manual_records = _consumer_records(manual_first, expected=1, timeout_seconds=15)
    if not manual_records:
        manual_first.close(autocommit=False)
        raise TimeoutError("manual-commit probe did not receive its first record")
    manual_value = manual_records[0].value.decode("utf-8")
    manual_first.close(autocommit=False)  # Simulated crash after work and before commit.
    manual_restart = KafkaConsumer(
        topic,
        bootstrap_servers=[brokers],
        group_id=manual_group,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        request_timeout_ms=15000,
        api_version_auto_timeout_ms=10000,
    )
    try:
        manual_after_restart = _consumer_records(manual_restart, expected=1, timeout_seconds=15)
    finally:
        manual_restart.close(autocommit=False)
    manual_duplicate = (
        bool(manual_after_restart) and manual_after_restart[0].value.decode("utf-8") == manual_value
    )
    if not auto_loss or not manual_duplicate:
        raise AssertionError("auto-commit loss/manual-commit duplicate windows were not observed")
    return {
        "environment_label": "Kafka local Compose",
        "auto_commit": {
            "first_delivered_before_processing": auto_first_id,
            "redelivered_after_restart": auto_first_id in auto_values_after_restart,
            "loss_window_observed": auto_loss,
        },
        "manual_commit": {
            "processed_before_crash": manual_value,
            "redelivered_after_restart": manual_duplicate,
            "duplicate_window_observed": manual_duplicate,
        },
    }


def _transaction_probe(brokers: str, topic: str, run_id: str) -> dict[str, Any]:
    from kafka import KafkaConsumer, KafkaProducer, TopicPartition

    transactional_id = f"m7-transaction-{run_id}"
    producer = KafkaProducer(**_transactional_producer_options(brokers, transactional_id))
    producer.init_transactions()
    producer.begin_transaction()
    producer.send(topic, key=b"transaction", value=b"committed-record").get(timeout=20)
    producer.commit_transaction()
    producer.begin_transaction()
    producer.send(topic, key=b"transaction", value=b"aborted-record").get(timeout=20)
    producer.abort_transaction()
    producer.close(timeout=20)

    def read_isolation(level: str) -> list[str]:
        consumer = KafkaConsumer(
            bootstrap_servers=[brokers],
            enable_auto_commit=False,
            auto_offset_reset="earliest",
            isolation_level=level,
            request_timeout_ms=15000,
            api_version_auto_timeout_ms=10000,
        )
        partition = TopicPartition(topic, 0)
        try:
            consumer.assign([partition])
            consumer.seek_to_beginning(partition)
            expected_count = 1 if level == "read_committed" else 2
            records = _consumer_records(consumer, expected=expected_count, timeout_seconds=15)
            return [record.value.decode("utf-8") for record in records]
        finally:
            consumer.close(autocommit=False)

    committed = read_isolation("read_committed")
    uncommitted = read_isolation("read_uncommitted")
    if committed != ["committed-record"] or set(uncommitted) != {
        "committed-record",
        "aborted-record",
    }:
        raise AssertionError("Kafka isolation levels did not distinguish the aborted transaction")
    return {
        "environment_label": "Kafka local Compose",
        "idempotent_producer_enabled": True,
        "read_committed": committed,
        "read_uncommitted": uncommitted,
        "aborted_record_visible_only_to_read_uncommitted": "aborted-record" not in committed
        and "aborted-record" in uncommitted,
    }


def _transactional_producer_options(brokers: str, transactional_id: str) -> dict[str, Any]:
    """Return Kafka-Python settings compatible with idempotent transactions."""
    return {
        "bootstrap_servers": [brokers],
        "transactional_id": transactional_id,
        "enable_idempotence": True,
        "acks": "all",
        "max_in_flight_requests_per_connection": 1,
    }


def run_kafka_semantics(
    *, brokers: str, run_id: str | None = None, receipt_path: Path | None = None
) -> dict[str, Any]:
    """Run the Kafka lab against the existing local Week 8 broker."""
    run_id = run_id or uuid4().hex[:12]
    if not _SAFE_ID.fullmatch(run_id):
        raise ValueError("run ID may contain only letters, digits, hyphens, and underscores")
    from kafka.admin import KafkaAdminClient

    admin = KafkaAdminClient(bootstrap_servers=[brokers], request_timeout_ms=15000)
    topics = {
        "ordering": _topic_name(run_id, "ordering"),
        "rebalance": _topic_name(run_id, "rebalance"),
        "commit": _topic_name(run_id, "commit"),
        "transactions": _topic_name(run_id, "transactions"),
    }
    try:
        for name, topic in topics.items():
            _create_topic(admin, topic, 1 if name == "transactions" else 3)
    finally:
        admin.close()

    receipt = {
        "schema_version": 1,
        "run_id": run_id,
        "environment_label": "Kafka local Compose lab",
        "topic_partition_count": 3,
        "ordering": _key_order_probe(brokers, topics["ordering"]),
        "rebalance": _rebalance_probe(brokers, topics["rebalance"], run_id),
        "commit_modes": _commit_probe(brokers, topics["commit"], run_id),
        "transactions": _transaction_probe(brokers, topics["transactions"], run_id),
    }
    if receipt_path is not None:
        receipt_path.parent.mkdir(parents=True, exist_ok=True)
        receipt_path.write_text(
            json.dumps(receipt, sort_keys=True, indent=2) + "\n", encoding="utf-8"
        )
    return receipt


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--brokers", default="localhost:19093")
    parser.add_argument("--run-id")
    parser.add_argument("--receipt", type=Path, required=True)
    args = parser.parse_args(argv)
    receipt = run_kafka_semantics(
        brokers=args.brokers,
        run_id=args.run_id,
        receipt_path=args.receipt,
    )
    print(json.dumps(receipt, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
