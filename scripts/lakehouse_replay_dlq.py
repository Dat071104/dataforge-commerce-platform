#!/usr/bin/env python3
"""DLQ injection, quarantine verification, and idempotent operator replay harness."""

from __future__ import annotations

import argparse
import dataclasses
import hashlib
import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT / "src") not in sys.path:
    sys.path.insert(0, str(REPO_ROOT / "src"))

from dataforge.lakehouse.config import LakehouseConfig, LakehouseConfigError  # noqa: E402
from dataforge.lakehouse.dlq import (  # noqa: E402
    CUSTOMERS_DLQ_TOPIC,
    CUSTOMERS_TOPIC,
    replay_quarantined_record,
)

DEFAULT_STATE_DIR = REPO_ROOT / "deploy" / "lakehouse" / "_lakehouse_state"


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _message_id(topic: str, partition: int, offset: int) -> str:
    return hashlib.sha256(f"{topic}:{partition}:{offset}".encode("utf-8")).hexdigest()


def _canonical_scd2_hash(spark: Any, customer_table_path: str) -> dict[str, Any]:
    from delta.tables import DeltaTable

    if not DeltaTable.isDeltaTable(spark, customer_table_path):
        return {"row_count": 0, "canonical_sha256": hashlib.sha256(b"").hexdigest()}
    hashes: list[str] = []
    rows = spark.read.format("delta").load(customer_table_path).collect()
    for row in rows:
        canonical = json.dumps(
            row.asDict(recursive=True), sort_keys=True, separators=(",", ":"), default=str
        )
        hashes.append(hashlib.sha256(canonical.encode("utf-8")).hexdigest())
    ordered = sorted(hashes)
    return {
        "row_count": len(ordered),
        "canonical_sha256": hashlib.sha256("\n".join(ordered).encode("utf-8")).hexdigest(),
    }


def _load_config(args: argparse.Namespace) -> LakehouseConfig:
    config = LakehouseConfig.from_env()
    overrides: dict[str, Any] = {}
    if getattr(args, "bucket", None):
        overrides["bucket"] = args.bucket.strip()
    if getattr(args, "state_dir", None):
        overrides["state_dir"] = args.state_dir
    if overrides:
        config = dataclasses.replace(config, **overrides)
    return config


def _cmd_inject_bad(args: argparse.Namespace) -> dict[str, Any]:
    from kafka import KafkaProducer

    now_ms = int(time.time() * 1000)
    fresh_lsn = now_ms * 10
    topic = args.topic

    schema_bad_key = json.dumps(
        {"customer_id": args.customer_id}, sort_keys=True, separators=(",", ":")
    ).encode("utf-8")
    schema_bad_value = json.dumps(
        {
            "op": "c",
            "before": None,
            "after": {
                "customer_id": args.customer_id,
                "segment": None,
                "province_id": "province-01",
                "signup_date": "2025-01-10",
            },
            "source": {"lsn": fresh_lsn, "ts_ms": now_ms},
            "transaction": {"total_order": 1},
        },
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")

    payloads: list[tuple[str, bytes, bytes]] = [
        ("SchemaIncompatibleError", schema_bad_key, schema_bad_value)
    ]
    if not args.no_garbage:
        garbage_key = json.dumps(
            {"customer_id": f"{args.customer_id}-garbage"},
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
        payloads.append(("DeserializationError", garbage_key, b"{invalid-json"))

    producer = KafkaProducer(bootstrap_servers=[args.brokers], request_timeout_ms=15000)
    injected: list[dict[str, Any]] = []
    try:
        for expected_error, key_bytes, value_bytes in payloads:
            metadata = producer.send(topic, key=key_bytes, value=value_bytes).get(timeout=15)
            msg_id = _message_id(metadata.topic, int(metadata.partition), int(metadata.offset))
            injected.append(
                {
                    "topic": metadata.topic,
                    "partition": int(metadata.partition),
                    "offset": int(metadata.offset),
                    "message_id": msg_id,
                    "expected_error_class": expected_error,
                }
            )
        producer.flush(timeout=15)
    finally:
        producer.close()

    correction_ts_ms = now_ms + 1000
    suggested_corrections = [
        {
            "message_id": injected[0]["message_id"],
            "key": {"customer_id": args.customer_id},
            "value": {
                "op": "u",
                "before": None,
                "after": {
                    "customer_id": args.customer_id,
                    "segment": "Regular",
                    "province_id": "province-01",
                    "signup_date": "2025-01-10",
                },
                "source": {"lsn": fresh_lsn + 100, "ts_ms": correction_ts_ms},
                "transaction": {"total_order": 2},
            },
        }
    ]
    if args.corrections_out is not None:
        args.corrections_out.parent.mkdir(parents=True, exist_ok=True)
        args.corrections_out.write_text(
            json.dumps({"corrections": suggested_corrections}, sort_keys=True, indent=2) + "\n",
            encoding="utf-8",
        )

    return {
        "command": "inject-bad",
        "generated_at_utc": _utc_now_iso(),
        "brokers": args.brokers,
        "topic": topic,
        "injected_records": injected,
        "suggested_corrections": suggested_corrections,
        "passed": len(injected) == len(payloads),
    }


def _cmd_verify_quarantine(args: argparse.Namespace) -> dict[str, Any]:
    from delta.tables import DeltaTable
    from kafka import KafkaConsumer
    from pyspark.sql import functions as F

    from dataforge.lakehouse.stream import build_spark

    expected: dict[str, str | None] = {}
    if args.injection_receipt is not None:
        inj = json.loads(args.injection_receipt.read_text(encoding="utf-8"))
        for record in inj.get("injected_records", []):
            expected[str(record["message_id"])] = record.get("expected_error_class")
    for msg_id in args.message_id:
        expected.setdefault(str(msg_id), None)
    if not expected:
        raise ValueError("Provide --injection-receipt or at least one --message-id")

    config = _load_config(args)
    spark = build_spark(config)
    quarantine_found: dict[str, dict[str, Any]] = {}
    try:
        if not DeltaTable.isDeltaTable(spark, config.quarantine_path):
            raise RuntimeError(f"Quarantine Delta table does not exist: {config.quarantine_path}")
        rows = (
            spark.read.format("delta")
            .load(config.quarantine_path)
            .filter(F.col("message_id").isin(list(expected.keys())))
            .collect()
        )
        for row in rows:
            as_dict = row.asDict(recursive=True)
            quarantine_found[str(as_dict["message_id"])] = as_dict
    finally:
        spark.stop()

    brokers = args.brokers or config.brokers
    consumer = KafkaConsumer(
        args.dlq_topic,
        bootstrap_servers=[brokers],
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        consumer_timeout_ms=5000,
    )
    dlq_topic_keys: set[str] = set()
    try:
        for message in consumer:
            if message.key is not None:
                dlq_topic_keys.add(message.key.decode("utf-8", errors="replace"))
    finally:
        consumer.close()

    metrics_path = Path(config.dlq_metrics_path)
    metrics_payload = (
        json.loads(metrics_path.read_text(encoding="utf-8")) if metrics_path.is_file() else None
    )

    per_message_checks: dict[str, dict[str, bool]] = {}
    for msg_id, expected_error in expected.items():
        row = quarantine_found.get(msg_id)
        per_message_checks[msg_id] = {
            "in_quarantine_delta": row is not None,
            "error_class_matches": (
                row is not None
                and (expected_error is None or row.get("error_class") == expected_error)
            ),
            "replay_applied_false": row is not None and row.get("replay_applied") is False,
            "in_dlq_topic": msg_id in dlq_topic_keys,
        }

    all_messages_ok = all(all(flags.values()) for flags in per_message_checks.values())
    threshold_flipped = bool(metrics_payload and metrics_payload.get("threshold_exceeded") is True)
    checks = {
        "all_messages_quarantined_and_published": all_messages_ok,
        "dlq_metrics_recorded": metrics_payload is not None,
        "threshold_exceeded_during_injection": threshold_flipped,
    }
    return {
        "command": "verify-quarantine",
        "generated_at_utc": _utc_now_iso(),
        "quarantine_path": config.quarantine_path,
        "dlq_topic": args.dlq_topic,
        "per_message_checks": per_message_checks,
        "dlq_metrics": metrics_payload,
        "checks": checks,
        "passed": all(checks.values()),
    }


def _cmd_replay(args: argparse.Namespace) -> dict[str, Any]:
    from pyspark.sql import functions as F

    from dataforge.lakehouse.stream import build_spark

    payload = json.loads(args.corrections.read_text(encoding="utf-8"))
    corrections = payload.get("corrections")
    if not isinstance(corrections, list) or not corrections:
        raise ValueError("Corrections JSON must contain a non-empty 'corrections' list")

    config = _load_config(args)
    spark = build_spark(config)
    try:
        first_results: list[dict[str, Any]] = []
        for correction in corrections:
            first_results.append(
                replay_quarantined_record(
                    spark,
                    config.quarantine_path,
                    config.customer_scd2_path,
                    correction,
                )
            )
        after_first_hash = _canonical_scd2_hash(spark, config.customer_scd2_path)

        scd2_df = spark.read.format("delta").load(config.customer_scd2_path)
        open_versions_verified = True
        verified_customers: list[dict[str, Any]] = []
        for correction in corrections:
            after_image = (correction.get("value") or {}).get("after") or {}
            customer_id = str(
                (correction.get("key") or {}).get("customer_id")
                or after_image.get("customer_id")
                or ""
            )
            expected_segment = after_image.get("segment")
            rows = (
                scd2_df.filter(
                    (F.col("customer_id") == F.lit(customer_id)) & F.col("is_current")
                )
                .collect()
            )
            matched = bool(
                len(rows) == 1
                and rows[0]["is_deleted"] is False
                and (expected_segment is None or rows[0]["segment"] == expected_segment)
            )
            if not matched:
                open_versions_verified = False
            verified_customers.append(
                {
                    "customer_id": customer_id,
                    "expected_segment": expected_segment,
                    "open_row_count": len(rows),
                    "matched": matched,
                }
            )

        second_results: list[dict[str, Any]] = []
        after_second_hash = after_first_hash
        idempotency_verified = True
        if not args.no_verify_idempotency:
            for correction in corrections:
                second_results.append(
                    replay_quarantined_record(
                        spark,
                        config.quarantine_path,
                        config.customer_scd2_path,
                        correction,
                    )
                )
            after_second_hash = _canonical_scd2_hash(spark, config.customer_scd2_path)
            idempotency_verified = (
                all(
                    item.get("applied") is False and item.get("reason") == "already_replayed"
                    for item in second_results
                )
                and after_second_hash == after_first_hash
            )
    finally:
        spark.stop()

    checks = {
        "first_pass_applied": all(item.get("applied") is True for item in first_results),
        "scd2_open_versions_verified": open_versions_verified,
        "second_pass_idempotent_noop": idempotency_verified,
    }
    return {
        "command": "replay",
        "generated_at_utc": _utc_now_iso(),
        "quarantine_path": config.quarantine_path,
        "customer_scd2_path": config.customer_scd2_path,
        "first_pass_results": first_results,
        "second_pass_results": second_results,
        "verified_customers": verified_customers,
        "silver_hash_after_first": after_first_hash,
        "silver_hash_after_second": after_second_hash,
        "checks": checks,
        "passed": all(checks.values()),
    }


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="command", required=True)

    inject = subparsers.add_parser("inject-bad", help="inject contract-violating customer events")
    inject.add_argument("--brokers", default="127.0.0.1:19093")
    inject.add_argument("--topic", default=CUSTOMERS_TOPIC)
    inject.add_argument("--customer-id", default="lakehouse-bad-001")
    inject.add_argument("--no-garbage", action="store_true")
    inject.add_argument("--corrections-out", type=Path, default=None)
    inject.add_argument("--receipt", type=Path, default=None)

    verify = subparsers.add_parser("verify-quarantine", help="verify Delta quarantine + DLQ topic")
    verify.add_argument("--bucket", default=None)
    verify.add_argument("--state-dir", type=Path, default=DEFAULT_STATE_DIR)
    verify.add_argument("--brokers", default=None)
    verify.add_argument("--dlq-topic", default=CUSTOMERS_DLQ_TOPIC)
    verify.add_argument("--injection-receipt", type=Path, default=None)
    verify.add_argument("--message-id", action="append", default=[])
    verify.add_argument("--receipt", type=Path, default=None)

    replay = subparsers.add_parser("replay", help="replay corrected quarantined records once")
    replay.add_argument("--bucket", default=None)
    replay.add_argument("--state-dir", type=Path, default=DEFAULT_STATE_DIR)
    replay.add_argument("--corrections", type=Path, required=True)
    replay.add_argument("--no-verify-idempotency", action="store_true")
    replay.add_argument("--receipt", type=Path, default=None)

    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    try:
        if args.command == "inject-bad":
            receipt = _cmd_inject_bad(args)
        elif args.command == "verify-quarantine":
            receipt = _cmd_verify_quarantine(args)
        else:
            receipt = _cmd_replay(args)
    except (LakehouseConfigError, ValueError) as exc:
        print(f"configuration error: {exc}", file=sys.stderr)
        return 2

    if args.receipt is not None:
        args.receipt.parent.mkdir(parents=True, exist_ok=True)
        args.receipt.write_text(
            json.dumps(receipt, sort_keys=True, indent=2) + "\n",
            encoding="utf-8",
        )
    print(json.dumps(receipt, sort_keys=True))
    return 0 if receipt["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
