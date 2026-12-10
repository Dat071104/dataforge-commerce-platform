from __future__ import annotations

import copy
import hashlib
import json

import pytest

from labs.streaming_cdc.operations import OP_DELETE, OP_UPSERT
from labs.streaming_cdc.scd2 import apply_changes


def _change(
    *, lsn: int, event_time: int, segment: str, op: str = OP_UPSERT, key: str = "C001"
) -> dict:
    return {
        "customer_id": key,
        "segment": segment,
        "province_id": "P01",
        "signup_date": "2025-01-10",
        "op": op,
        "source_lsn": lsn,
        "transaction_order": 1,
        "source_ts_ms": event_time,
    }


def _delete(*, lsn: int, event_time: int, segment: str = "retail", key: str = "C001") -> dict:
    return _change(lsn=lsn, event_time=event_time, segment=segment, op=OP_DELETE, key=key)


def _assert_valid_history(rows: list[dict]) -> None:
    merge_keys = [(row["customer_id"], row["valid_from"]) for row in rows]
    assert len(merge_keys) == len(set(merge_keys)), "duplicate MERGE keys"
    for row in rows:
        assert row["is_current"] == (row["valid_to"] is None)
        if row["valid_to"] is not None:
            assert row["valid_from"] < row["valid_to"]


def test_apply_changes_does_not_mutate_the_input_rows_or_batches():
    rows = []
    batches = [[_change(lsn=1000, event_time=1767226600000, segment="retail")]]
    original_rows = copy.deepcopy(rows)
    original_batches = copy.deepcopy(batches)

    apply_changes(rows, batches)

    assert rows == original_rows
    assert batches == original_batches


def test_conflicting_identity_after_a_later_version_fails_closed():
    first = _change(lsn=1000, event_time=1767226600000, segment="retail")
    update = _change(lsn=2000, event_time=1767227600000, segment="smb")
    state = apply_changes([], [[first], [update]])
    conflict = {**first, "segment": "enterprise"}

    with pytest.raises(ValueError, match="conflicting payload"):
        apply_changes(state, [[conflict]])


def test_newer_source_version_with_backward_event_time_is_rejected():
    initial = _change(lsn=1000, event_time=1767226600000, segment="retail")
    no_op = _change(lsn=2000, event_time=1767227600000, segment="retail")
    state = apply_changes([], [[initial], [no_op]])
    backward = _change(lsn=3000, event_time=1767227000000, segment="smb")

    with pytest.raises(ValueError, match="source timestamp moved backward"):
        apply_changes(state, [[backward]])


def test_contract_only_seed_rows_can_be_advanced_by_the_first_cdc_event():
    seed = {
        "customer_id": "C001",
        "segment": "retail",
        "province_id": "P01",
        "signup_date": "2025-01-10",
        "valid_from": 1767226600000,
        "valid_to": None,
        "is_current": True,
        "is_deleted": False,
    }

    result = apply_changes(
        [seed],
        [[_change(lsn=1000, event_time=1767227600000, segment="smb")]],
    )

    assert len(result) == 2
    assert result[0]["valid_to"] == 1767227600000
    assert result[1]["segment"] == "smb"


# --- F1: one timestamp-tie policy for every transition that opens a new version ---


def test_delete_in_the_same_millisecond_as_the_current_version_is_rejected():
    state = apply_changes([], [[_change(lsn=1, event_time=1000, segment="retail")]])
    before = copy.deepcopy(state)

    with pytest.raises(ValueError, match="must start after the current version"):
        apply_changes(state, [[_delete(lsn=2, event_time=1000)]])

    assert state == before
    _assert_valid_history(state)


def test_changed_update_in_the_same_millisecond_is_rejected():
    state = apply_changes([], [[_change(lsn=1, event_time=1000, segment="retail")]])

    with pytest.raises(ValueError, match="must start after the current version"):
        apply_changes(state, [[_change(lsn=2, event_time=1000, segment="smb")]])


def test_reinsert_in_the_same_millisecond_as_the_delete_is_rejected():
    state = apply_changes(
        [],
        [
            [_change(lsn=1, event_time=1000, segment="retail")],
            [_delete(lsn=2, event_time=2000)],
        ],
    )
    _assert_valid_history(state)

    with pytest.raises(ValueError, match="must start after the current version"):
        apply_changes(state, [[_change(lsn=3, event_time=2000, segment="retail")]])


def test_tie_policy_applies_inside_a_single_apply_call():
    with pytest.raises(ValueError, match="must start after the current version"):
        apply_changes(
            [],
            [
                [_change(lsn=1, event_time=1000, segment="retail")],
                [_delete(lsn=2, event_time=1000)],
            ],
        )


def test_unchanged_update_and_repeated_delete_at_a_tie_do_not_open_a_version():
    state = apply_changes([], [[_change(lsn=1, event_time=1000, segment="retail")]])
    same_values = apply_changes(state, [[_change(lsn=2, event_time=1000, segment="retail")]])
    assert len(same_values) == 1
    assert same_values[0]["source_lsn"] == 2
    _assert_valid_history(same_values)

    deleted = apply_changes(same_values, [[_delete(lsn=3, event_time=2000)]])
    repeated = apply_changes(deleted, [[_delete(lsn=4, event_time=2000)]])
    assert len(repeated) == len(deleted) == 2
    assert repeated[-1]["is_deleted"] and repeated[-1]["source_lsn"] == 4
    _assert_valid_history(repeated)


def test_delete_one_millisecond_later_yields_a_valid_history_that_round_trips():
    state = apply_changes([], [[_change(lsn=1, event_time=1000, segment="retail")]])
    deleted = apply_changes(state, [[_delete(lsn=2, event_time=1001)]])

    assert [(row["valid_from"], row["valid_to"], row["is_deleted"]) for row in deleted] == [
        (1000, 1001, False),
        (1001, None, True),
    ]
    _assert_valid_history(deleted)
    assert apply_changes(deleted, []) == deleted
    reinserted = apply_changes(deleted, [[_change(lsn=3, event_time=1002, segment="retail")]])
    _assert_valid_history(reinserted)
    assert [row["is_deleted"] for row in reinserted] == [False, True, False]


# --- F2: ignored events must not change stored rows on replay ---


def _unknown_key_delete_then_insert() -> list[list[dict]]:
    return [
        [_delete(lsn=1, event_time=1000)],
        [_change(lsn=2, event_time=2000, segment="retail")],
    ]


def test_unknown_key_delete_then_insert_replays_to_identical_rows():
    batches = _unknown_key_delete_then_insert()
    first = apply_changes([], batches)

    assert [row["customer_id"] for row in first] == ["C001"]
    assert set(json.loads(first[0]["__source_event_hashes"])) == {"[2,1]"}

    replayed = apply_changes(first, batches)

    assert replayed == first
    assert _canonical_hashes(replayed) == _canonical_hashes(first)


def test_every_replay_boundary_after_an_ignored_delete_is_a_no_op():
    scenarios = {
        "delete_then_insert": _unknown_key_delete_then_insert(),
        "insert_delete_in_one_batch_then_insert": [
            [
                _change(lsn=1, event_time=1000, segment="retail"),
                _delete(lsn=2, event_time=1500),
            ],
            [_change(lsn=3, event_time=2000, segment="smb")],
        ],
        "stale_after_advance": [
            [_change(lsn=5, event_time=2000, segment="retail")],
            [_change(lsn=3, event_time=1500, segment="smb")],
            [_delete(lsn=4, event_time=1800)],
        ],
    }
    for name, batches in scenarios.items():
        final = apply_changes([], batches)
        for start in range(len(batches)):
            for stop in range(start + 1, len(batches) + 1):
                replayed = apply_changes(final, batches[start:stop])
                assert replayed == final, (name, start, stop)
                assert _canonical_hashes(replayed) == _canonical_hashes(final), (name, start, stop)


def test_stale_event_leaves_the_stored_rows_untouched():
    state = apply_changes([], [[_change(lsn=5, event_time=2000, segment="retail")]])
    after_stale = apply_changes(state, [[_change(lsn=3, event_time=1500, segment="smb")]])

    assert after_stale == state


def test_conflicting_identity_is_detected_only_for_recorded_events():
    batches = _unknown_key_delete_then_insert()
    state = apply_changes([], batches)
    state = apply_changes(state, batches)

    # [2,1] was applied and recorded: a different payload at that identity fails closed.
    conflict = _change(lsn=2, event_time=2000, segment="enterprise")
    with pytest.raises(ValueError, match="conflicting payload"):
        apply_changes(state, [[conflict]])

    # [1,1] was ignored and never recorded, so a different payload at that identity is
    # ignored too (it is older than the current version) and changes nothing.
    stale_other_payload = _delete(lsn=1, event_time=1000, segment="smb")
    assert apply_changes(state, [[stale_other_payload]]) == state


def _canonical_hashes(rows: list[dict]) -> list[str]:
    return sorted(
        hashlib.sha256(
            json.dumps(row, sort_keys=True, separators=(",", ":"), default=str).encode("utf-8")
        ).hexdigest()
        for row in rows
    )
