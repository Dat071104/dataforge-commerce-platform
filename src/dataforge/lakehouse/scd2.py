"""SCD2 state transitions for customer CDC, with an optional Delta MERGE sink."""

from __future__ import annotations

import hashlib
import json
from collections import defaultdict
from collections.abc import Mapping, Sequence
from datetime import date, datetime
from typing import Any

from dataforge.lakehouse.operations import OP_DELETE, OP_TOMBSTONE, OP_UPSERT

CUSTOMER_KEY = "customer_id"
TRACKED_COLUMNS = ("segment", "province_id", "signup_date")
CONTRACT_COLUMNS = (
    CUSTOMER_KEY,
    *TRACKED_COLUMNS,
    "valid_from",
    "valid_to",
    "is_current",
    "is_deleted",
)
_EVENT_HASHES_COLUMN = "__source_event_hashes"
_VERSION_COLUMNS = ("source_lsn", "transaction_order")


def _timestamp_ms(value: Any, field: str) -> int:
    if isinstance(value, bool):
        raise ValueError(f"{field} must be epoch milliseconds or a timezone-aware timestamp")
    if isinstance(value, int):
        return value
    if isinstance(value, datetime):
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError(f"{field} must be timezone-aware")
        return int(value.timestamp() * 1000)
    if isinstance(value, str):
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError as exc:
            raise ValueError(f"{field} must be ISO-8601") from exc
        if parsed.tzinfo is None or parsed.utcoffset() is None:
            raise ValueError(f"{field} must be timezone-aware")
        return int(parsed.timestamp() * 1000)
    raise ValueError(f"{field} must be epoch milliseconds or a timezone-aware timestamp")


def _source_version(row: Mapping[str, Any]) -> tuple[int, int]:
    values: list[int] = []
    for column in _VERSION_COLUMNS:
        value = row.get(column)
        if isinstance(value, bool) or not isinstance(value, int) or value < 0:
            raise ValueError(f"{column} must be a non-negative integer")
        values.append(value)
    return values[0], values[1]


def _signup_date(value: Any) -> str:
    if isinstance(value, datetime):
        raise ValueError("signup_date must be a date or YYYY-MM-DD string")
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, str):
        try:
            return date.fromisoformat(value).isoformat()
        except ValueError as exc:
            raise ValueError("signup_date must be a date or YYYY-MM-DD string") from exc
    raise ValueError("signup_date must be a date or YYYY-MM-DD string")


def _identity_key(lsn: int, transaction_order: int) -> str:
    return json.dumps([lsn, transaction_order], separators=(",", ":"))


def _canonical_payload(row: Mapping[str, Any]) -> str:
    payload: dict[str, Any] = {CUSTOMER_KEY: row.get(CUSTOMER_KEY)}
    payload.update({column: row.get(column) for column in TRACKED_COLUMNS})
    payload.update(
        {
            "op": row.get("op"),
            "source_lsn": row.get("source_lsn"),
            "transaction_order": row.get("transaction_order"),
            "source_ts_ms": row.get("source_ts_ms"),
        }
    )
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _event_hashes(row: Mapping[str, Any]) -> dict[str, str]:
    stored = row.get(_EVENT_HASHES_COLUMN)
    if stored is None:
        return {}
    if isinstance(stored, str):
        try:
            stored = json.loads(stored)
        except json.JSONDecodeError as exc:
            raise ValueError("stored source event hashes are invalid JSON") from exc
    if not isinstance(stored, Mapping):
        raise ValueError("stored source event hashes must be a mapping or JSON object")
    result: dict[str, str] = {}
    for identity, digest in stored.items():
        if not isinstance(identity, str) or not isinstance(digest, str):
            raise ValueError("stored source event hashes must contain string pairs")
        result[identity] = digest
    return result


def _serialize_event_hashes(values: Mapping[str, str]) -> str:
    return json.dumps(dict(sorted(values.items())), sort_keys=True, separators=(",", ":"))


def _normalize_change(row: Mapping[str, Any]) -> dict[str, Any] | None:
    if not isinstance(row, Mapping):
        raise ValueError("each CDC change must be a mapping")
    key = row.get(CUSTOMER_KEY)
    if key is None or not str(key).strip():
        raise ValueError("customer_id must be non-empty")
    key = str(key)
    operation = row.get("op")
    if operation == OP_TOMBSTONE:
        return None
    if operation not in {OP_UPSERT, OP_DELETE}:
        raise ValueError(f"unsupported customer CDC operation: {operation!r}")
    missing = [column for column in TRACKED_COLUMNS if column not in row]
    if missing:
        raise ValueError(f"customer CDC change is missing tracked columns: {missing}")
    signup_date = _signup_date(row["signup_date"])

    lsn, transaction_order = _source_version(row)
    event_time = _timestamp_ms(row.get("source_ts_ms"), "source_ts_ms")
    normalized: dict[str, Any] = {
        CUSTOMER_KEY: key,
        "segment": row["segment"],
        "province_id": row["province_id"],
        "signup_date": signup_date,
        "op": operation,
        "source_lsn": lsn,
        "transaction_order": transaction_order,
        "source_ts_ms": event_time,
    }
    if any(normalized[column] is None for column in TRACKED_COLUMNS):
        raise ValueError("customer tracked attributes cannot be null")
    normalized["__identity"] = _identity_key(lsn, transaction_order)
    normalized["__payload_hash"] = _canonical_payload(normalized)
    return normalized


def _normalize_existing(rows: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    output: list[dict[str, Any]] = []
    open_by_key: dict[str, int] = defaultdict(int)
    rows_by_key: dict[str, int] = defaultdict(int)
    for row in rows:
        if not isinstance(row, Mapping):
            raise ValueError("each existing SCD2 row must be a mapping")
        missing = [column for column in CONTRACT_COLUMNS if column not in row]
        if missing:
            raise ValueError(f"existing SCD2 row is missing columns: {missing}")
        key = row.get(CUSTOMER_KEY)
        if key is None or not str(key).strip():
            raise ValueError("existing SCD2 customer_id must be non-empty")
        current = row["is_current"]
        deleted = row["is_deleted"]
        if type(current) is not bool or type(deleted) is not bool:
            raise ValueError("existing SCD2 flags must be booleans")
        valid_from = _timestamp_ms(row["valid_from"], "valid_from")
        valid_to = None if row["valid_to"] is None else _timestamp_ms(row["valid_to"], "valid_to")
        if current != (valid_to is None):
            raise ValueError("is_current must be true exactly when valid_to is null")
        if valid_to is not None and valid_from >= valid_to:
            raise ValueError("SCD2 intervals must satisfy valid_from < valid_to")
        normalized = dict(row)
        normalized[CUSTOMER_KEY] = str(key)
        if row["segment"] is None or row["province_id"] is None:
            raise ValueError("existing SCD2 tracked attributes cannot be null")
        normalized["signup_date"] = _signup_date(row["signup_date"])
        normalized["valid_from"] = valid_from
        normalized["valid_to"] = valid_to
        for column in _VERSION_COLUMNS:
            value = row.get(column, -1)
            value = -1 if value is None else value
            if isinstance(value, bool) or not isinstance(value, int) or value < -1:
                raise ValueError(f"existing SCD2 {column} must be an integer >= -1")
            normalized[column] = value
        source_ts_ms = row.get("source_ts_ms", valid_from)
        normalized["source_ts_ms"] = _timestamp_ms(
            valid_from if source_ts_ms is None else source_ts_ms,
            "source_ts_ms",
        )
        rows_by_key[str(key)] += 1
        if current:
            open_by_key[str(key)] += 1
        output.append(normalized)
    duplicates = [key for key, count in open_by_key.items() if count > 1]
    if duplicates:
        raise ValueError(f"multiple open SCD2 rows for customer keys: {sorted(duplicates)}")
    missing_open = [key for key in rows_by_key if open_by_key[key] == 0]
    if missing_open:
        raise ValueError(f"customer keys lack an open SCD2 row: {sorted(missing_open)}")
    return output


def _latest_by_key(
    batch: Sequence[Mapping[str, Any]],
) -> tuple[dict[str, dict[str, Any]], dict[str, dict[str, str]]]:
    events_by_key: dict[str, list[dict[str, Any]]] = defaultdict(list)
    seen_identities: dict[tuple[str, str], str] = {}
    hashes_by_key: dict[str, dict[str, str]] = defaultdict(dict)
    for raw in batch:
        event = _normalize_change(raw)
        if event is None:
            continue
        key = event[CUSTOMER_KEY]
        identity = event["__identity"]
        fingerprint = event["__payload_hash"]
        identity_pair = (key, identity)
        prior = seen_identities.get(identity_pair)
        if prior is not None and prior != fingerprint:
            raise ValueError(f"conflicting payload for {key} at source identity {identity}")
        seen_identities[identity_pair] = fingerprint
        hashes_by_key[key][identity] = fingerprint
        events_by_key[key].append(event)
    winners = {
        key: max(events, key=lambda event: (event["source_lsn"], event["transaction_order"]))
        for key, events in events_by_key.items()
    }
    return winners, hashes_by_key


def _append_version(
    *,
    base: Mapping[str, Any] | None,
    event: Mapping[str, Any],
    event_hashes: Mapping[str, str],
    is_deleted: bool,
) -> dict[str, Any]:
    version = dict(base or {})
    for column in (CUSTOMER_KEY, *TRACKED_COLUMNS):
        version[column] = event[column]
    version.update(
        {
            "valid_from": event["source_ts_ms"],
            "valid_to": None,
            "is_current": True,
            "is_deleted": is_deleted,
            "source_lsn": event["source_lsn"],
            "transaction_order": event["transaction_order"],
            "source_ts_ms": event["source_ts_ms"],
            _EVENT_HASHES_COLUMN: _serialize_event_hashes(event_hashes),
        }
    )
    return version


def _require_later_start(key: str, event_time: int, prior: Mapping[str, Any]) -> None:
    """Reject any transition that would close the current version at its own start.

    Closing a version at `event_time` is only representable when the interval
    `[valid_from, event_time)` is non-empty. An upsert that changes attributes, a
    delete, and a re-insert after a delete all open a new version, so they share
    this one timestamp-tie policy: the transition is refused (fail closed) before
    any row is built, so no zero-length interval or duplicate `(key, valid_from)`
    MERGE key can reach the sink.
    """
    if event_time <= prior["valid_from"]:
        raise ValueError(f"new SCD2 version for {key} must start after the current version")


def apply_changes(
    rows: Sequence[Mapping[str, Any]],
    batches: Sequence[Sequence[Mapping[str, Any]]],
) -> list[dict[str, Any]]:
    """Apply ordered CDC micro-batches as deterministic, replay-safe SCD2 changes.

    The input rows are copied. Each micro-batch contributes at most its newest
    `(source_lsn, transaction_order)` event per key. Event fingerprints stored
    on the current row reject a reused source identity with a different payload.
    Ignored events (stale versions, or a DELETE for a key the sink never saw)
    leave the stored rows untouched, so replaying a recorded range is a no-op
    for every stored column. Identities of ignored events are therefore not
    retained, and a conflicting payload at such an identity is not detected.
    """
    state = _normalize_existing(rows)
    for raw_batch in batches:
        winners, batch_hashes = _latest_by_key(raw_batch)
        current_by_key = {
            row[CUSTOMER_KEY]: index for index, row in enumerate(state) if row["is_current"]
        }
        for key in sorted(
            winners,
            key=lambda value: (
                winners[value]["source_lsn"],
                winners[value]["transaction_order"],
                value,
            ),
        ):
            event = winners[key]
            current_index = current_by_key.get(key)
            stored_hashes: dict[str, str] = {}
            if current_index is not None:
                for row in state:
                    if row[CUSTOMER_KEY] == key:
                        stored_hashes.update(_event_hashes(row))
            for identity, fingerprint in batch_hashes.get(key, {}).items():
                previous_hash = stored_hashes.get(identity)
                if previous_hash is not None and previous_hash != fingerprint:
                    raise ValueError(f"conflicting payload for {key} at source identity {identity}")
                stored_hashes[identity] = fingerprint

            if current_index is None:
                if event["op"] == OP_DELETE:
                    continue
                state.append(
                    _append_version(
                        base=None,
                        event=event,
                        event_hashes=stored_hashes,
                        is_deleted=False,
                    )
                )
                continue

            prior = state[current_index]
            prior_version = (
                prior.get("source_lsn", -1),
                prior.get("transaction_order", -1),
            )
            if any(
                isinstance(value, bool) or not isinstance(value, int) for value in prior_version
            ):
                raise ValueError(f"existing current row for {key} has an invalid source version")
            event_version = (event["source_lsn"], event["transaction_order"])
            current_hashes = _event_hashes(prior)
            identity = event["__identity"]
            if event_version <= prior_version:
                if (
                    identity in current_hashes
                    and current_hashes[identity] != event["__payload_hash"]
                ):
                    raise ValueError(f"conflicting payload for {key} at source identity {identity}")
                # A stale event is ignored without touching the stored rows. Its identity is
                # never added to the ledger here: a replay of the same range must leave every
                # stored column, including the ledger, exactly as the first pass left it.
                continue

            prior_event_time = prior.get("source_ts_ms", prior["valid_from"])
            prior_event_time = _timestamp_ms(prior_event_time, "source_ts_ms")
            if event["source_ts_ms"] < prior_event_time:
                raise ValueError(f"source timestamp moved backward for {key}")

            if event["op"] == OP_DELETE:
                if prior["is_deleted"]:
                    updated = dict(prior)
                    updated.update(
                        {
                            "source_lsn": event["source_lsn"],
                            "transaction_order": event["transaction_order"],
                            "source_ts_ms": event["source_ts_ms"],
                            _EVENT_HASHES_COLUMN: _serialize_event_hashes(stored_hashes),
                        }
                    )
                    state[current_index] = updated
                    continue
                _require_later_start(key, event["source_ts_ms"], prior)
                deleted = dict(prior)
                deleted["valid_to"] = event["source_ts_ms"]
                deleted["is_current"] = False
                state[current_index] = deleted
                state.append(
                    _append_version(
                        base=prior,
                        event=event,
                        event_hashes=stored_hashes,
                        is_deleted=True,
                    )
                )
                continue

            changed = prior["is_deleted"] or any(
                prior[column] != event[column] for column in TRACKED_COLUMNS
            )
            if not changed:
                updated = dict(prior)
                updated.update(
                    {
                        "source_lsn": event["source_lsn"],
                        "transaction_order": event["transaction_order"],
                        "source_ts_ms": event["source_ts_ms"],
                        _EVENT_HASHES_COLUMN: _serialize_event_hashes(stored_hashes),
                    }
                )
                state[current_index] = updated
                continue

            event_time = event["source_ts_ms"]
            _require_later_start(key, event_time, prior)
            closed = dict(prior)
            closed["valid_to"] = event_time
            closed["is_current"] = False
            state[current_index] = closed
            state.append(
                _append_version(
                    base=prior,
                    event=event,
                    event_hashes=stored_hashes,
                    is_deleted=False,
                )
            )

    return sorted(
        state,
        key=lambda row: (row[CUSTOMER_KEY], row["valid_from"], row["is_deleted"]),
    )


def _delta_schema() -> Any:
    from pyspark.sql.types import (
        BooleanType,
        DateType,
        LongType,
        StringType,
        StructField,
        StructType,
    )

    return StructType(
        [
            StructField(CUSTOMER_KEY, StringType(), False),
            StructField("segment", StringType(), False),
            StructField("province_id", StringType(), False),
            StructField("signup_date", DateType(), False),
            StructField("valid_from", LongType(), False),
            StructField("valid_to", LongType(), True),
            StructField("is_current", BooleanType(), False),
            StructField("is_deleted", BooleanType(), False),
            StructField("source_lsn", LongType(), False),
            StructField("transaction_order", LongType(), False),
            StructField("source_ts_ms", LongType(), False),
            StructField(_EVENT_HASHES_COLUMN, StringType(), False),
        ]
    )


def _spark_rows(rows: Sequence[Mapping[str, Any]]) -> list[tuple[Any, ...]]:
    from datetime import date as date_type

    records: list[tuple[Any, ...]] = []
    for row in rows:
        signup_date = row["signup_date"]
        if isinstance(signup_date, str):
            signup_date = date_type.fromisoformat(signup_date)
        records.append(
            (
                row[CUSTOMER_KEY],
                row["segment"],
                row["province_id"],
                signup_date,
                row["valid_from"],
                row["valid_to"],
                row["is_current"],
                row["is_deleted"],
                row["source_lsn"],
                row["transaction_order"],
                row["source_ts_ms"],
                row[_EVENT_HASHES_COLUMN],
            )
        )
    return records


def apply_changes_spark(
    spark: Any,
    target_path: str,
    batches: Sequence[Sequence[Mapping[str, Any]]],
) -> list[dict[str, Any]]:
    """Apply each customer micro-batch through an idempotent Delta MERGE.

    The same pure transition function decides which versions to close, open,
    or leave alone. The target Delta table is read through the driver before
    each batch to keep deterministic parity with the pure state machine.
    """
    from delta.tables import DeltaTable

    path = str(target_path)
    schema = _delta_schema()
    if not DeltaTable.isDeltaTable(spark, path):
        spark.createDataFrame([], schema).write.format("delta").mode("errorifexists").save(path)

    for batch in batches:
        old_rows = [
            row.asDict(recursive=True) for row in spark.read.format("delta").load(path).collect()
        ]
        new_rows = apply_changes(old_rows, [batch])
        # Compare against the normalized stored rows (dates as ISO strings), so an
        # untouched row is not rewritten and a replay commits nothing to the table.
        old_by_identity = {
            (row[CUSTOMER_KEY], row["valid_from"]): row for row in _normalize_existing(old_rows)
        }
        changed_rows = [
            row
            for row in new_rows
            if old_by_identity.get((row[CUSTOMER_KEY], row["valid_from"])) != row
        ]
        if not changed_rows:
            continue
        source = spark.createDataFrame(_spark_rows(changed_rows), schema)
        (
            DeltaTable.forPath(spark, path)
            .alias("target")
            .merge(
                source.alias("source"),
                "target.customer_id = source.customer_id AND target.valid_from = source.valid_from",
            )
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )

    return [
        row.asDict(recursive=True)
        for row in spark.read.format("delta")
        .load(path)
        .orderBy(CUSTOMER_KEY, "valid_from")
        .collect()
    ]
