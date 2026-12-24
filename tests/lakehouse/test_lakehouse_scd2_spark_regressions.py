"""Spark/Delta regressions for the SCD2 sink: timestamp ties and ignored-event replay."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

pytest.importorskip("pyspark", reason="Spark regressions require pyspark")
pytest.importorskip("delta", reason="Spark regressions require delta-spark")

from dataforge.lakehouse.dlq import _delta_row_hashes  # noqa: E402
from dataforge.lakehouse.operations import OP_DELETE, OP_UPSERT  # noqa: E402
from dataforge.lakehouse.scd2 import apply_changes_spark  # noqa: E402


def _event(*, op: str, lsn: int, ts: int, segment: str = "retail") -> dict[str, Any]:
    return {
        "customer_id": "C-spark",
        "segment": segment,
        "province_id": "P01",
        "signup_date": "2025-01-10",
        "op": op,
        "source_lsn": lsn,
        "transaction_order": 1,
        "source_ts_ms": ts,
    }


def _stored(spark: Any, path: str) -> list[dict[str, Any]]:
    rows = spark.read.format("delta").load(path).collect()
    return sorted(
        (row.asDict(recursive=True) for row in rows), key=lambda row: (row["valid_from"],)
    )


def _commit_count(spark: Any, path: str) -> int:
    from delta.tables import DeltaTable

    return int(DeltaTable.forPath(spark, path).history().count())


def _assert_unique_merge_keys(rows: list[dict[str, Any]]) -> None:
    keys = [(row["customer_id"], row["valid_from"]) for row in rows]
    assert len(keys) == len(set(keys))
    for row in rows:
        if row["valid_to"] is not None:
            assert row["valid_from"] < row["valid_to"]


def test_same_millisecond_delete_is_rejected_and_leaves_the_table_unchanged(
    spark: Any, tmp_path: Path
) -> None:
    target = str(tmp_path / "tie_delete")
    apply_changes_spark(spark, target, [[_event(op=OP_UPSERT, lsn=1, ts=1000)]])
    before = _stored(spark, target)
    hashes_before = _delta_row_hashes(spark, target)

    with pytest.raises(ValueError, match="must start after the current version"):
        apply_changes_spark(spark, target, [[_event(op=OP_DELETE, lsn=2, ts=1000)]])

    assert _stored(spark, target) == before
    assert _delta_row_hashes(spark, target) == hashes_before
    _assert_unique_merge_keys(before)


def test_same_millisecond_changed_update_is_rejected_without_partial_writes(
    spark: Any, tmp_path: Path
) -> None:
    target = str(tmp_path / "tie_update")
    apply_changes_spark(spark, target, [[_event(op=OP_UPSERT, lsn=1, ts=1000)]])
    before = _stored(spark, target)
    hashes_before = _delta_row_hashes(spark, target)
    commits_before = _commit_count(spark, target)

    with pytest.raises(ValueError, match="must start after the current version"):
        apply_changes_spark(
            spark, target, [[_event(op=OP_UPSERT, lsn=2, ts=1000, segment="smb")]]
        )

    assert _stored(spark, target) == before
    assert _delta_row_hashes(spark, target) == hashes_before
    assert _commit_count(spark, target) == commits_before


def test_same_millisecond_reinsert_is_rejected_without_partial_writes(
    spark: Any, tmp_path: Path
) -> None:
    target = str(tmp_path / "tie_reinsert")
    apply_changes_spark(
        spark,
        target,
        [
            [_event(op=OP_UPSERT, lsn=1, ts=1000)],
            [_event(op=OP_DELETE, lsn=2, ts=2000)],
        ],
    )
    before = _stored(spark, target)
    _assert_unique_merge_keys(before)

    with pytest.raises(ValueError, match="must start after the current version"):
        apply_changes_spark(spark, target, [[_event(op=OP_UPSERT, lsn=3, ts=2000)]])
    assert _stored(spark, target) == before

    apply_changes_spark(spark, target, [[_event(op=OP_UPSERT, lsn=3, ts=2001)]])
    after = _stored(spark, target)
    _assert_unique_merge_keys(after)
    assert [(row["valid_from"], row["is_deleted"]) for row in after] == [
        (1000, False),
        (2000, True),
        (2001, False),
    ]


def test_unknown_key_delete_then_insert_replays_to_identical_full_rows(
    spark: Any, tmp_path: Path
) -> None:
    target = str(tmp_path / "unknown_delete")
    batches = [
        [_event(op=OP_DELETE, lsn=1, ts=1000)],
        [_event(op=OP_UPSERT, lsn=2, ts=2000)],
    ]
    apply_changes_spark(spark, target, batches)
    first_rows = _stored(spark, target)
    first_hashes = _delta_row_hashes(spark, target)
    commits_before = _commit_count(spark, target)
    assert len(first_rows) == 1

    for batch in batches:
        apply_changes_spark(spark, target, [batch])

    assert _stored(spark, target) == first_rows
    assert _delta_row_hashes(spark, target) == first_hashes
    assert _commit_count(spark, target) == commits_before


def test_conflicting_identity_after_the_replay_still_fails_closed(
    spark: Any, tmp_path: Path
) -> None:
    target = str(tmp_path / "conflict")
    batches = [
        [_event(op=OP_DELETE, lsn=1, ts=1000)],
        [_event(op=OP_UPSERT, lsn=2, ts=2000)],
    ]
    apply_changes_spark(spark, target, batches)
    for batch in batches:
        apply_changes_spark(spark, target, [batch])
    before = _stored(spark, target)

    with pytest.raises(ValueError, match="conflicting payload"):
        apply_changes_spark(
            spark, target, [[_event(op=OP_UPSERT, lsn=2, ts=2000, segment="enterprise")]]
        )
    assert _stored(spark, target) == before
