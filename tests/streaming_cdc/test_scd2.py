from __future__ import annotations

import copy

import pytest

from labs.streaming_cdc.operations import OP_UPSERT
from labs.streaming_cdc.scd2 import apply_changes


def _change(*, lsn: int, event_time: int, segment: str) -> dict:
    return {
        "customer_id": "C001",
        "segment": segment,
        "province_id": "P01",
        "signup_date": "2025-01-10",
        "op": OP_UPSERT,
        "source_lsn": lsn,
        "transaction_order": 1,
        "source_ts_ms": event_time,
    }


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
