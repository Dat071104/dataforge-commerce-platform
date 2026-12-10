"""Ordering, ack-deadline/redelivery, and dead-letter lab for Pub/Sub emulator."""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import time
from pathlib import Path
from typing import Any
from uuid import uuid4

_SAFE_ID = re.compile(r"^[a-zA-Z0-9_-]{1,32}$")
REPO_ROOT = Path(__file__).resolve().parents[2]
COMPOSE_FILE = Path(__file__).with_name("pubsub-emulator.compose.yaml")
COMPOSE_PROJECT = "dataforge-m7-pubsub-emulator"
EMULATOR_LABEL = "Pub/Sub emulator"
HOST_PORT = "localhost:18085"


def kafka_pubsub_mapping() -> list[dict[str, str]]:
    return [
        {
            "environment_label": EMULATOR_LABEL,
            "Kafka concept": "Topic",
            "Pub/Sub emulator concept": "Topic",
            "mapping_note": "Both are named publish destinations.",
        },
        {
            "environment_label": EMULATOR_LABEL,
            "Kafka concept": "Partition key",
            "Pub/Sub emulator concept": "Ordering key",
            "mapping_note": "Kafka maps a key to one partition; Pub/Sub emulator orders messages that share an ordering key when ordering is enabled.",
        },
        {
            "environment_label": EMULATOR_LABEL,
            "Kafka concept": "Consumer group and committed offset",
            "Pub/Sub emulator concept": "Subscription and acknowledgment",
            "mapping_note": "Kafka stores a group offset; Pub/Sub emulator tracks acknowledgment state per subscription message.",
        },
        {
            "environment_label": EMULATOR_LABEL,
            "Kafka concept": "Offset replay",
            "Pub/Sub emulator concept": "Nack, expired ack deadline, or seek/replay",
            "mapping_note": "Both can redeliver; the client must tolerate duplicates.",
        },
        {
            "environment_label": EMULATOR_LABEL,
            "Kafka concept": "Dead-letter topic and consumer group",
            "Pub/Sub emulator concept": "Dead-letter topic and subscription policy",
            "mapping_note": "Pub/Sub emulator forwarding attempts are best-effort and its IAM behavior is not emulated.",
        },
    ]


def _compose_command(*args: str) -> list[str]:
    return [
        "docker",
        "compose",
        "--project-name",
        COMPOSE_PROJECT,
        "--file",
        str(COMPOSE_FILE),
        *args,
    ]


def _pubsub_clients(project_id: str):
    from google.cloud import pubsub_v1
    from google.cloud.pubsub_v1.types import PublisherOptions

    publisher = pubsub_v1.PublisherClient(
        publisher_options=PublisherOptions(enable_message_ordering=True)
    )
    subscriber = pubsub_v1.SubscriberClient()
    return publisher, subscriber


def _pull(
    subscriber: Any,
    subscription_path: str,
    *,
    max_messages: int = 10,
    timeout_seconds: float = 10,
) -> list[Any]:
    response = subscriber.pull(
        request={"subscription": subscription_path, "max_messages": max_messages},
        timeout=timeout_seconds,
    )
    return list(response.received_messages)


def _run_scenarios(project_id: str, *, ack_deadline_seconds: int = 10) -> dict[str, Any]:
    from google.pubsub_v1.types import DeadLetterPolicy

    publisher, subscriber = _pubsub_clients(project_id)
    ordered_topic = publisher.topic_path(project_id, f"emulator-ordered-{uuid4().hex[:8]}")
    ack_topic = publisher.topic_path(project_id, f"emulator-ack-{uuid4().hex[:8]}")
    poison_topic = publisher.topic_path(project_id, f"emulator-poison-{uuid4().hex[:8]}")
    dlq_topic = publisher.topic_path(project_id, f"emulator-dlq-{uuid4().hex[:8]}")
    ordered_subscription = subscriber.subscription_path(
        project_id, f"emulator-ordered-sub-{uuid4().hex[:8]}"
    )
    ack_subscription = subscriber.subscription_path(
        project_id, f"emulator-ack-sub-{uuid4().hex[:8]}"
    )
    dlq_subscription = subscriber.subscription_path(
        project_id, f"emulator-dlq-sub-{uuid4().hex[:8]}"
    )
    poison_subscription = subscriber.subscription_path(
        project_id, f"emulator-poison-sub-{uuid4().hex[:8]}"
    )

    publisher.create_topic(request={"name": ordered_topic})
    publisher.create_topic(request={"name": ack_topic})
    publisher.create_topic(request={"name": poison_topic})
    publisher.create_topic(request={"name": dlq_topic})
    subscriber.create_subscription(
        request={
            "name": ordered_subscription,
            "topic": ordered_topic,
            "ack_deadline_seconds": ack_deadline_seconds,
            "enable_message_ordering": True,
        }
    )
    subscriber.create_subscription(
        request={
            "name": ack_subscription,
            "topic": ack_topic,
            "ack_deadline_seconds": ack_deadline_seconds,
        }
    )
    subscriber.create_subscription(request={"name": dlq_subscription, "topic": dlq_topic})
    subscriber.create_subscription(
        request={
            "name": poison_subscription,
            "topic": poison_topic,
            "ack_deadline_seconds": ack_deadline_seconds,
            "dead_letter_policy": DeadLetterPolicy(
                dead_letter_topic=dlq_topic,
                max_delivery_attempts=5,
            ),
        }
    )

    ordered_futures = [
        publisher.publish(
            ordered_topic,
            f"ordered-{index}".encode("utf-8"),
            ordering_key="customer-key-1",
            lab="Pub/Sub emulator",
        )
        for index in range(5)
    ]
    for future in ordered_futures:
        future.result(timeout=20)
    ordered_messages = _pull(subscriber, ordered_subscription, max_messages=5)
    ordered_values = [message.message.data.decode("utf-8") for message in ordered_messages]
    if ordered_values != [f"ordered-{index}" for index in range(5)]:
        raise AssertionError(
            "Pub/Sub emulator did not return the same ordering key in publish order"
        )
    subscriber.acknowledge(
        request={
            "subscription": ordered_subscription,
            "ack_ids": [item.ack_id for item in ordered_messages],
        }
    )

    publisher.publish(ack_topic, b"ack-deadline-probe", lab="Pub/Sub emulator").result(timeout=20)
    first_delivery = _pull(subscriber, ack_subscription, max_messages=1)
    if not first_delivery:
        raise TimeoutError("Pub/Sub emulator did not deliver the ack-deadline probe")
    time.sleep(ack_deadline_seconds + 2)
    redelivery = _pull(subscriber, ack_subscription, max_messages=1)
    redelivered = bool(redelivery) and redelivery[0].message.data == first_delivery[0].message.data
    if not redelivered:
        raise AssertionError("Pub/Sub emulator did not redeliver after the ack deadline expired")
    subscriber.acknowledge(
        request={"subscription": ack_subscription, "ack_ids": [redelivery[0].ack_id]}
    )

    publisher.publish(poison_topic, b"dead-letter-probe", lab="Pub/Sub emulator").result(timeout=20)
    attempts = 0
    deadline = time.monotonic() + 90
    dead_lettered = False
    while time.monotonic() < deadline and attempts < 12:
        messages = _pull(subscriber, poison_subscription, max_messages=1)
        if messages:
            attempts += 1
            received = messages[0]
            subscriber.modify_ack_deadline(
                request={
                    "subscription": poison_subscription,
                    "ack_ids": [received.ack_id],
                    "ack_deadline_seconds": 0,
                }
            )
        dead_letters = _pull(subscriber, dlq_subscription, max_messages=1, timeout_seconds=1)
        if dead_letters:
            dead_lettered = (
                dead_letters[0].message.data == b"dead-letter-probe"
                or "CloudPubSubDeadLetterSourceSubscription" in dead_letters[0].message.attributes
            )
            subscriber.acknowledge(
                request={"subscription": dlq_subscription, "ack_ids": [dead_letters[0].ack_id]}
            )
            if dead_lettered:
                break
        if not messages:
            time.sleep(0.25)
    if not dead_lettered:
        raise AssertionError(
            "Pub/Sub emulator did not forward the poison message to its dead-letter topic"
        )

    publisher.stop()
    subscriber.close()
    return {
        "environment_label": EMULATOR_LABEL,
        "ordering": {
            "ordering_key_label": "customer-key-1 synthetic emulator key",
            "message_values": ordered_values,
            "in_publish_order": True,
        },
        "ack_deadline": {
            "seconds": ack_deadline_seconds,
            "redelivery_observed": redelivered,
            "payload_label": "ack-deadline-probe",
        },
        "dead_letter": {
            "max_delivery_attempts_configured": 5,
            "pull_attempts_observed": attempts,
            "forwarding_observed": dead_lettered,
            "payload_label": "dead-letter-probe",
        },
    }


def run_pubsub_emulator_lab(*, receipt_path: Path, project_id: str | None = None) -> dict[str, Any]:
    """Start only the isolated emulator container, exercise it, and stop it."""
    project_id = project_id or f"emulator-{uuid4().hex[:10]}"
    if not _SAFE_ID.fullmatch(project_id):
        raise ValueError("emulator project label contains unsafe characters")
    environment = os.environ.copy()
    environment["DATAFORGE_M7_EMULATOR_PROJECT"] = project_id
    environment["PUBSUB_EMULATOR_HOST"] = HOST_PORT
    environment["PUBSUB_PROJECT_ID"] = project_id
    prior_environment = {
        key: os.environ.get(key) for key in ("PUBSUB_EMULATOR_HOST", "PUBSUB_PROJECT_ID")
    }
    os.environ["PUBSUB_EMULATOR_HOST"] = HOST_PORT
    os.environ["PUBSUB_PROJECT_ID"] = project_id
    up_attempted = False
    primary: BaseException | None = None
    try:
        # Mark the attempt first: `compose up --detach` can create the container and
        # network and still time out or exit non-zero, so cleanup must not depend on
        # `up` having succeeded.
        up_attempted = True
        subprocess.run(
            _compose_command("up", "--detach", "pubsub-emulator"),
            cwd=REPO_ROOT,
            env=environment,
            check=True,
            timeout=300,
            capture_output=True,
            text=True,
        )
        receipt = _run_scenarios(project_id)
        receipt["emulator_container_label"] = "Google Cloud CLI Pub/Sub emulator"
        receipt["kafka_to_pubsub_mapping"] = kafka_pubsub_mapping()
        receipt_path.parent.mkdir(parents=True, exist_ok=True)
        receipt_path.write_text(
            json.dumps(receipt, sort_keys=True, indent=2) + "\n", encoding="utf-8"
        )
        return receipt
    except BaseException as exc:
        primary = exc
        raise
    finally:
        cleanup_error: Exception | None = None
        try:
            if up_attempted:
                _teardown_emulator(environment)
        except Exception as exc:  # reported below; never replaces the original failure
            cleanup_error = exc
        finally:
            for key, value in prior_environment.items():
                if value is None:
                    os.environ.pop(key, None)
                else:
                    os.environ[key] = value
        if cleanup_error is not None:
            if primary is not None:
                primary.add_note(f"Pub/Sub emulator teardown also failed: {cleanup_error!r}")
            else:
                raise RuntimeError("Pub/Sub emulator teardown failed") from cleanup_error


def _teardown_emulator(environment: dict[str, str]) -> None:
    """Bounded cleanup of only the owned emulator Compose project."""
    subprocess.run(
        _compose_command("down", "--remove-orphans"),
        cwd=REPO_ROOT,
        env=environment,
        check=True,
        timeout=90,
        capture_output=True,
        text=True,
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--receipt", type=Path, required=True)
    args = parser.parse_args(argv)
    receipt = run_pubsub_emulator_lab(receipt_path=args.receipt)
    print(json.dumps(receipt, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
