"""SCD2-from-CDC parity tests against the dbt snapshot contract."""

from __future__ import annotations

import copy
import csv
import hashlib
import importlib
import json
import os
import random
from collections import Counter, defaultdict
from collections.abc import Mapping, Sequence
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import pytest

from dataforge.lakehouse.envelopes import decode_debezium_envelope
from dataforge.lakehouse.operations import OP_DELETE, OP_TOMBSTONE

FIXTURE_DIR = Path(__file__).resolve().parent / "fixtures" / "scd2"
CHANGESET_PATH = FIXTURE_DIR / "scd2_changeset.jsonl"
EXPECTED_PATH = FIXTURE_DIR / "scd2_expected.csv"

ADAPTER_MODULE = "dataforge.lakehouse.scd2"
PK = "customer_id"
ATTRIBUTES = ("segment", "province_id", "signup_date")
CONTRACT_COLUMNS = (PK, *ATTRIBUTES, "valid_from", "valid_to", "is_current", "is_deleted")
CHANGE_ROW_KEYS = {PK, *ATTRIBUTES, "op", "source_lsn", "transaction_order", "source_ts_ms"}


def _to_change_row(record: Mapping[str, Any]) -> dict[str, Any]:
    change = decode_debezium_envelope(record["value"], key=record["key"])
    if change.operation == OP_TOMBSTONE:
        return {
            PK: record["key"][PK],
            "op": OP_TOMBSTONE,
            "source_lsn": None,
            "transaction_order": None,
            "source_ts_ms": None,
        }
    image = change.before if change.operation == OP_DELETE else change.after
    assert image is not None
    return {
        **{column: image[column] for column in (PK, *ATTRIBUTES)},
        "op": change.operation,
        "source_lsn": change.source_lsn,
        "transaction_order": change.transaction_order,
        "source_ts_ms": change.source_ts_ms,
    }


def _load_records() -> list[dict[str, Any]]:
    with CHANGESET_PATH.open(encoding="utf-8") as handle:
        records = [json.loads(line) for line in handle if line.strip()]
    assert [record["seq"] for record in records] == list(range(1, len(records) + 1))
    return records


def _load_batches() -> list[list[dict[str, Any]]]:
    grouped: dict[int, list[dict[str, Any]]] = defaultdict(list)
    for record in _load_records():
        grouped[int(record["batch"])].append(_to_change_row(record))
    assert sorted(grouped) == list(range(1, len(grouped) + 1)), "batch ids must be 1..N"
    return [grouped[batch_id] for batch_id in sorted(grouped)]


def _parse_ts_ms(value: str) -> int:
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    assert parsed.tzinfo is not None
    return int(parsed.timestamp() * 1000)


def _load_expected() -> list[dict[str, Any]]:
    with EXPECTED_PATH.open(encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        assert tuple(reader.fieldnames or ()) == CONTRACT_COLUMNS
        rows = []
        for raw in reader:
            rows.append(
                {
                    PK: raw[PK],
                    "segment": raw["segment"],
                    "province_id": raw["province_id"],
                    "signup_date": raw["signup_date"],
                    "valid_from": _parse_ts_ms(raw["valid_from"]),
                    "valid_to": _parse_ts_ms(raw["valid_to"]) if raw["valid_to"] else None,
                    "is_current": {"true": True, "false": False}[raw["is_current"]],
                    "is_deleted": {"true": True, "false": False}[raw["is_deleted"]],
                }
            )
    return _sorted(rows)


def _norm_ts(value: Any, column: str) -> int | None:
    if value is None:
        return None
    if isinstance(value, bool):
        raise AssertionError(f"{column} must be a timestamp, got bool")
    if isinstance(value, int):
        return value
    if isinstance(value, datetime):
        if value.tzinfo is None:
            raise AssertionError(
                f"{column} is a naive datetime; return epoch ms or a tz-aware UTC datetime"
            )
        return int(value.timestamp() * 1000)
    if isinstance(value, str):
        return _parse_ts_ms(value)
    raise AssertionError(f"{column} has unsupported type {type(value).__name__}")


def _norm_date(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        raise AssertionError("signup_date must be a date or YYYY-MM-DD string, not a datetime")
    if isinstance(value, date):
        return value.isoformat()
    return str(value)


def _norm_bool(value: Any, column: str) -> bool:
    if type(value).__name__ not in {"bool", "bool_"}:
        raise AssertionError(f"{column} must be a boolean, got {value!r}")
    return bool(value)


def _project(row: Mapping[str, Any]) -> dict[str, Any]:
    missing = [column for column in CONTRACT_COLUMNS if column not in row]
    assert not missing, f"adapter row is missing contract columns {missing}: {row!r}"
    return {
        PK: str(row[PK]),
        "segment": row["segment"],
        "province_id": row["province_id"],
        "signup_date": _norm_date(row["signup_date"]),
        "valid_from": _norm_ts(row["valid_from"], "valid_from"),
        "valid_to": _norm_ts(row["valid_to"], "valid_to"),
        "is_current": _norm_bool(row["is_current"], "is_current"),
        "is_deleted": _norm_bool(row["is_deleted"], "is_deleted"),
    }


def _sorted(rows: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    return sorted(
        (dict(row) for row in rows),
        key=lambda row: (row[PK], row["valid_from"], row["is_deleted"]),
    )


def _contract_table(rows: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    return _sorted([_project(row) for row in rows])


def _row_hash(row: Mapping[str, Any]) -> str:
    canonical = json.dumps(row, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _contract_hashes(rows: Sequence[Mapping[str, Any]]) -> Counter[str]:
    return Counter(_row_hash(row) for row in _contract_table(rows))


def _full_hashes(rows: Sequence[Mapping[str, Any]]) -> Counter[str]:
    return Counter(_row_hash(dict(row)) for row in rows)


def _adapter() -> Any:
    module = importlib.import_module(ADAPTER_MODULE)
    apply_changes = getattr(module, "apply_changes", None)
    assert callable(apply_changes), f"{ADAPTER_MODULE}.apply_changes is required"
    return apply_changes


def _apply(
    rows: Sequence[Mapping[str, Any]], batches: Sequence[Sequence[Mapping[str, Any]]]
) -> list[dict[str, Any]]:
    apply_changes = _adapter()
    rows_in = copy.deepcopy(list(rows))
    batches_in = copy.deepcopy([list(batch) for batch in batches])
    result = apply_changes(rows_in, batches_in)
    assert isinstance(result, list), "apply_changes must return a list of dict rows"
    assert all(isinstance(row, dict) for row in result)
    return result


def test_fixture_covers_the_required_cases() -> None:
    records = _load_records()
    batches = _load_batches()
    rows = [row for batch in batches for row in batch]

    assert len(batches) >= 2
    assert all(set(row) <= CHANGE_ROW_KEYS for row in rows)
    ops = Counter(row["op"] for row in rows)
    assert ops[OP_DELETE] >= 2 and ops[OP_TOMBSTONE] >= 2

    lsn_keys = [(row[PK], row["source_lsn"]) for row in rows if row["op"] != OP_TOMBSTONE]
    assert any(count > 1 for count in Counter(lsn_keys).values()), "needs exact duplicates"

    out_of_order = False
    for batch in batches:
        last_lsn: dict[str, int] = {}
        for row in batch:
            if row["op"] == OP_TOMBSTONE:
                continue
            if row["source_lsn"] < last_lsn.get(row[PK], -1):
                out_of_order = True
            last_lsn[row[PK]] = max(last_lsn.get(row[PK], -1), row["source_lsn"])
    assert out_of_order, "needs out-of-order arrival by LSN inside a batch"

    batches_per_key: dict[str, set[int]] = defaultdict(set)
    for record in records:
        batches_per_key[record["key"][PK]].add(record["batch"])
    assert any(len(seen) >= 3 for seen in batches_per_key.values())


def test_scd2_from_cdc_matches_dbt_snapshot_semantics() -> None:
    result = _apply([], _load_batches())
    assert _contract_table(result) == _load_expected()


def test_expected_table_satisfies_scd2_integrity_rules() -> None:
    table = _contract_table(_apply([], _load_batches()))
    by_key: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in table:
        by_key[row[PK]].append(row)
    for key, versions in by_key.items():
        assert sum(row["valid_to"] is None for row in versions) == 1, key
        for row in versions:
            assert row["is_current"] == (row["valid_to"] is None), (key, row)
            if row["valid_to"] is not None:
                assert row["valid_from"] < row["valid_to"], (key, row)
        for prior, following in zip(versions, versions[1:], strict=False):
            assert prior["valid_to"] == following["valid_from"], (key, prior, following)
        assert not versions[-1]["is_deleted"] or versions[-1]["is_current"], key


def test_batch_by_batch_equals_single_call() -> None:
    batches = _load_batches()
    state: list[dict[str, Any]] = []
    for batch in batches:
        state = _apply(state, [batch])
    assert _contract_table(state) == _load_expected()
    assert _full_hashes(state) == _full_hashes(_apply([], batches))


@pytest.mark.parametrize("seed", [7, 11, 2026])
def test_arrival_order_inside_a_batch_does_not_matter(seed: int) -> None:
    rng = random.Random(seed)
    shuffled = []
    for batch in _load_batches():
        batch_copy = list(batch)
        rng.shuffle(batch_copy)
        shuffled.append(batch_copy)
    assert _contract_table(_apply([], shuffled)) == _load_expected()


def test_replaying_the_whole_change_set_is_a_no_op() -> None:
    batches = _load_batches()
    first = _apply([], batches)
    second = _apply(first, batches)
    assert _contract_table(second) == _contract_table(first) == _load_expected()
    assert _contract_hashes(second) == _contract_hashes(first)
    assert _full_hashes(second) == _full_hashes(first)


def test_every_batch_delivered_twice_is_a_no_op() -> None:
    batches = _load_batches()
    doubled = [batch for batch in batches for _ in range(2)]
    once = _apply([], batches)
    twice = _apply([], doubled)
    assert _contract_table(twice) == _load_expected()
    assert _full_hashes(twice) == _full_hashes(once)


@pytest.mark.parametrize("rewind_to", [1, 2, 3])
def test_rewinding_offsets_after_the_last_batch_is_a_no_op(rewind_to: int) -> None:
    batches = _load_batches()
    final = _apply([], batches)
    replayed = _apply(final, batches[rewind_to - 1 :])
    assert _contract_table(replayed) == _load_expected()
    assert _full_hashes(replayed) == _full_hashes(final)


def test_conflicting_payload_for_the_same_key_and_lsn_fails_closed() -> None:
    batches = _load_batches()
    conflicting = dict(batches[0][0])
    assert conflicting["op"] != OP_TOMBSTONE
    conflicting["segment"] = "conflict"
    with pytest.raises(ValueError):
        _apply([], [[*batches[0], conflicting]])


def test_spark_delta_sink_parity_integration(request: pytest.FixtureRequest, tmp_path: Path) -> None:
    pytest.importorskip("pyspark", reason="Spark parity requires pyspark")
    pytest.importorskip("delta", reason="Spark parity requires delta-spark")
    module = importlib.import_module(ADAPTER_MODULE)
    apply_changes_spark = getattr(module, "apply_changes_spark", None)
    if not callable(apply_changes_spark):
        if os.environ.get("REQUIRE_SCD2_SPARK_PARITY") == "1":
            pytest.fail(
                f"{ADAPTER_MODULE}.apply_changes_spark(spark, target_path, batches) is required"
            )
        pytest.skip(f"{ADAPTER_MODULE}.apply_changes_spark is not provided")

    spark = request.getfixturevalue("spark")
    batches = _load_batches()
    target = str(tmp_path / "dim_customer_scd2")
    first = apply_changes_spark(spark, target, copy.deepcopy(batches))
    assert _contract_table(first) == _load_expected()
    second = apply_changes_spark(spark, target, copy.deepcopy(batches))
    assert _contract_table(second) == _load_expected()
    assert _contract_hashes(second) == _contract_hashes(first)


def test_utc_helper_round_trip() -> None:
    moment = datetime(2026, 1, 1, 0, 16, 40, tzinfo=UTC)
    assert _norm_ts(moment, "valid_from") == _parse_ts_ms("2026-01-01T00:16:40.000Z")
    assert _norm_ts("2026-01-01T00:16:40Z", "valid_from") == 1767226600000
    with pytest.raises(AssertionError):
        _norm_ts(datetime(2026, 1, 1), "valid_from")
