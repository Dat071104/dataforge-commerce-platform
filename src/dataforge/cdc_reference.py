"""Pure-Python reference for the streaming CDC replay-deduplication key."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import TypeAlias

CDCEvent: TypeAlias = Mapping[str, object]
CDCKey: TypeAlias = tuple[str, int | None, int | None]

_KEY_FIELDS = frozenset({"order_id", "source_lsn", "transaction_order"})


class CdcDedupeError(ValueError):
    """An event cannot be deduplicated under the CDC reference contract."""


def _sort_key(key: CDCKey) -> tuple[str, int, int, int, int]:
    order_id, source_lsn, transaction_order = key
    return (
        order_id,
        0 if source_lsn is None else 1,
        -1 if source_lsn is None else source_lsn,
        0 if transaction_order is None else 1,
        -1 if transaction_order is None else transaction_order,
    )


def _event_key(event: CDCEvent) -> CDCKey:
    missing = sorted(_KEY_FIELDS.difference(event))
    if missing:
        raise CdcDedupeError(f"CDC event is missing key fields: {missing}")

    order_id = event["order_id"]
    source_lsn = event["source_lsn"]
    transaction_order = event["transaction_order"]
    if not isinstance(order_id, str) or not order_id.strip():
        raise CdcDedupeError("CDC order_id must be a non-empty string")
    if source_lsn is not None and (
        not isinstance(source_lsn, int) or isinstance(source_lsn, bool)
    ):
        raise CdcDedupeError("CDC source_lsn must be an integer or None")
    if transaction_order is not None and (
        not isinstance(transaction_order, int) or isinstance(transaction_order, bool)
    ):
        raise CdcDedupeError("CDC transaction_order must be an integer or None")
    return order_id, source_lsn, transaction_order


def dedupe_cdc_events(events: Iterable[CDCEvent]) -> list[dict[str, object]]:
    """Deduplicate exact CDC replays by order, LSN, and transaction order.

    Exact repeated rows are absorbed. A duplicate key with conflicting payload
    fails closed because the Spark window key cannot choose a stable winner.
    Results are sorted by key so identical input sets have identical outputs.
    Nullable LSN/order components sort before their integer values.
    """
    selected: dict[CDCKey, dict[str, object]] = {}
    for event in events:
        key = _event_key(event)
        row = dict(event)
        previous = selected.get(key)
        if previous is None:
            selected[key] = row
        elif previous != row:
            raise CdcDedupeError("duplicate CDC key has conflicting payload")
    return [selected[key] for key in sorted(selected, key=_sort_key)]
