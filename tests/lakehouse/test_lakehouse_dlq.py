"""Unit tests for customer CDC validation, quarantine, and DLQ rate metrics."""

from __future__ import annotations

import base64
import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from dataforge.lakehouse.dlq import _write_dlq_metric, decode_customer_record
from dataforge.lakehouse.operations import OP_TOMBSTONE, OP_UPSERT


def _envelope(*, operation: str = "c", customer_id: str = "C001") -> dict[str, Any]:
    image = {
        "customer_id": customer_id,
        "segment": "retail",
        "province_id": "P01",
        "signup_date": "2025-01-10",
    }
    return {
        "before": image if operation == "d" else None,
        "after": None if operation == "d" else image,
        "op": operation,
        "source": {"lsn": 1000, "ts_ms": 1767226600000},
        "transaction": {"total_order": 1},
    }


def _decode(
    key: bytes | None, value: bytes | None, *, offset: int = 4
) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
    return decode_customer_record(
        key,
        value,
        topic="customer-cdc",
        partition=0,
        offset=offset,
        record_timestamp=datetime(2026, 1, 1, tzinfo=UTC),
    )


def test_customer_cdc_valid_envelope_maps_to_the_scd2_change_vocabulary() -> None:
    change, quarantine = _decode(
        b'{"customer_id":"C001"}',
        json.dumps(_envelope()).encode("utf-8"),
    )

    assert quarantine is None
    assert change == {
        "customer_id": "C001",
        "segment": "retail",
        "province_id": "P01",
        "signup_date": "2025-01-10",
        "op": OP_UPSERT,
        "source_lsn": 1000,
        "transaction_order": 1,
        "source_ts_ms": 1767226600000,
    }


def test_bad_serialization_schema_and_null_keys_are_quarantined_with_source_identity() -> None:
    malformed = b"{invalid-json"
    _, deserialization = _decode(b'{"customer_id":"C001"}', malformed)
    _, incompatible = _decode(
        b'{"customer_id":"C002"}',
        json.dumps({"op": "x"}).encode("utf-8"),
        offset=5,
    )
    _, null_key = _decode(
        None,
        json.dumps(_envelope(customer_id="C003")).encode("utf-8"),
        offset=6,
    )

    assert deserialization is not None
    assert incompatible is not None
    assert null_key is not None
    assert deserialization["error_class"] == "DeserializationError"
    assert deserialization["raw_value_b64"] == base64.b64encode(malformed).decode("ascii")
    assert incompatible["error_class"] == "SchemaIncompatibleError"
    assert null_key["error_class"] == "NullKeyError"
    assert len({row["message_id"] for row in (deserialization, incompatible, null_key)}) == 3
    assert all(row["topic"] == "customer-cdc" for row in (deserialization, incompatible, null_key))
    assert all(
        row["timestamp"] == "2026-01-01T00:00:00+00:00"
        for row in (deserialization, incompatible, null_key)
    )


def test_kafka_tombstone_is_ignored_without_quarantine() -> None:
    change, quarantine = _decode(b'{"customer_id":"C001"}', None)

    assert quarantine is None
    assert change is not None
    assert change["customer_id"] == "C001"
    assert change["op"] == OP_TOMBSTONE


def test_dlq_metric_is_cumulative_and_same_batch_retry_is_idempotent(tmp_path: Path) -> None:
    path = tmp_path / "customer_dlq_rate.json"
    _write_dlq_metric(path, batch_id=0, input_count=10, quarantined_count=1)
    _write_dlq_metric(path, batch_id=1, input_count=10, quarantined_count=0)
    _write_dlq_metric(path, batch_id=1, input_count=10, quarantined_count=0)
    metric = json.loads(path.read_text(encoding="utf-8"))

    assert metric["input_records"] == 20
    assert metric["quarantined_records"] == 1
    assert metric["rate"] == 0.05
    assert metric["threshold_exceeded"] is True


def test_dlq_metric_rejects_out_of_order_batches(tmp_path: Path) -> None:
    path = tmp_path / "customer_dlq_rate.json"
    _write_dlq_metric(path, batch_id=2, input_count=10, quarantined_count=1)

    with pytest.raises(ValueError, match="out-of-order"):
        _write_dlq_metric(path, batch_id=1, input_count=10, quarantined_count=0)
