from __future__ import annotations

import random

import pytest
from hypothesis import given
from hypothesis import strategies as st

from dataforge.cdc_reference import CdcDedupeError, dedupe_cdc_events

_IDENTIFIERS = st.text(alphabet="abcdefghijklmnopqrstuvwxyz0123456789", min_size=1, max_size=5)
_LSN = st.one_of(st.none(), st.integers(min_value=0, max_value=100))
_TRANSACTION_ORDER = st.one_of(st.none(), st.integers(min_value=0, max_value=20))


@given(
    keys=st.lists(st.tuples(_IDENTIFIERS, _LSN, _TRANSACTION_ORDER), min_size=1, max_size=25),
    shuffle_seed=st.integers(min_value=0, max_value=100_000),
)
def test_cdc_dedupe_is_shuffle_invariant_idempotent_and_unique(
    keys: list[tuple[str, int | None, int | None]],
    shuffle_seed: int,
) -> None:
    events = [
        {
            "order_id": order_id,
            "source_lsn": source_lsn,
            "transaction_order": transaction_order,
            "payload": f"{order_id}:{source_lsn}:{transaction_order}",
        }
        for order_id, source_lsn, transaction_order in keys
    ]
    events.append(dict(events[0]))
    shuffled = list(events)
    random.Random(shuffle_seed).shuffle(shuffled)

    expected = dedupe_cdc_events(events)
    actual = dedupe_cdc_events(shuffled)
    replayed = dedupe_cdc_events(actual)
    output_keys = [
        (row["order_id"], row["source_lsn"], row["transaction_order"])
        for row in actual
    ]

    assert actual == expected
    assert replayed == actual
    assert len(output_keys) == len(set(output_keys))


@given(
    order_id=_IDENTIFIERS,
    source_lsn=_LSN,
    transaction_order=_TRANSACTION_ORDER,
)
def test_cdc_dedupe_accepts_nullable_key_components(
    order_id: str,
    source_lsn: int | None,
    transaction_order: int | None,
) -> None:
    event = {
        "order_id": order_id,
        "source_lsn": source_lsn,
        "transaction_order": transaction_order,
        "payload": "kept",
    }

    assert dedupe_cdc_events([event]) == [event]


def test_cdc_dedupe_rejects_conflicting_rows_for_the_same_key() -> None:
    first = {
        "order_id": "order-1",
        "source_lsn": None,
        "transaction_order": 1,
        "payload": "original",
    }
    conflicting = {**first, "payload": "different"}

    with pytest.raises(CdcDedupeError, match="conflicting payload"):
        dedupe_cdc_events([first, conflicting])
