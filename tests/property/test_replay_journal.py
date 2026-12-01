from __future__ import annotations

import pytest
from hypothesis import given
from hypothesis import strategies as st

from dataforge.incremental import oracle
from tests.incremental.test_source_oracle import _journal_events

_VALID_JOURNAL = tuple(_journal_events())


@given(st.permutations(_VALID_JOURNAL))
def test_replay_is_permutation_invariant_and_idempotent(
    events: tuple[dict[str, object], ...],
) -> None:
    expected = oracle.replay_journal(list(_VALID_JOURNAL))

    first = oracle.replay_journal(list(events))
    second = oracle.replay_journal(list(events))

    assert first == expected
    assert second == first


@given(st.integers(min_value=0, max_value=len(_VALID_JOURNAL) - 1))
def test_duplicate_change_sequence_is_rejected(index: int) -> None:
    events = _journal_events()
    events.append(dict(events[index]))

    with pytest.raises(oracle.OracleContractError, match="duplicate change_seq"):
        oracle.replay_journal(events)
