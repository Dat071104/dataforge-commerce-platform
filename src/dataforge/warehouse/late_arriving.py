"""Deterministic late-arriving fact engine for order cancellations/refunds.

Mirrors the BigQuery ``insert_overwrite`` semantics of the dbt model
``fct_order_lifecycle_daily`` (see ``docs/modeling/late_arriving_facts.md``
and ADR-0041): a late event reopens only the historical ``order_date``
partition it belongs to, events inside the bounded lookback window
(default 14 days) reconcile in-place idempotently, and events arriving
after the window are routed to an explicit dead-letter list instead of
being silently dropped or silently corrupting a closed partition.
``net_revenue`` uses the post-discount ``net_order_amount`` basis minus
completed refunds (clamped at 0; cancelled orders net 0 while recording
their actual refund). With ``as_of_date`` the window is run-date based:
the inclusive reopen window of ``lookback_days`` calendar partitions with
``lookback_days = 14`` is ``[as_of_date - 13 days, as_of_date]``;
post-order changes for partitions before
``as_of_date - (lookback_days - 1)`` dead-letter, and events with
``lag >= lookback_days`` are out-of-window even without ``as_of_date``.

Pure standard library; no cloud, database, or filesystem access.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field, replace
from datetime import date, datetime, timedelta
from decimal import Decimal
from typing import Iterable, Optional

DEFAULT_LOOKBACK_DAYS = 14

_CANCELLATION_STATUSES = frozenset({"cancelled", "canceled"})


def _net_revenue(
    order_status: str, net_order_amount: Decimal, refund_amount: Decimal
) -> Decimal:
    """Post-discount revenue: cancelled orders net 0, otherwise the
    post-discount basis minus completed refunds, clamped at 0. Mirrors the
    SQL ``greatest(net_order_amount - completed_refund_amount, 0)``."""
    if order_status.strip().lower() in _CANCELLATION_STATUSES:
        return Decimal("0")
    return max(net_order_amount - refund_amount, Decimal("0"))


@dataclass(frozen=True)
class OrderFactRow:
    """One order-line fact stored in exactly one ``order_date`` partition.

    ``gross_amount`` is the pre-discount amount (``gross_item_value``);
    ``net_order_amount`` is the coherent post-discount basis
    (``net_order_value``) that refunds are measured against, so a fully
    refunded discounted order nets 0. When ``net_order_amount`` is omitted
    it defaults to ``gross_amount`` (no-discount backwards compatibility
    for callers that predate the gross/net split).
    """

    order_id: str
    order_line_id: str
    order_date: date
    order_status: str
    gross_amount: Decimal
    refund_amount: Decimal
    last_event_ts: datetime
    last_source_lsn: int
    net_order_amount: Optional[Decimal] = None
    is_late_adjusted: bool = False
    arrival_lag_days: Optional[int] = None

    def __post_init__(self) -> None:
        if self.net_order_amount is None:
            object.__setattr__(self, "net_order_amount", self.gross_amount)

    @property
    def key(self) -> tuple[str, str]:
        return (self.order_id, self.order_line_id)

    @property
    def effective_net_order_amount(self) -> Decimal:
        return (
            self.net_order_amount
            if self.net_order_amount is not None
            else self.gross_amount
        )

    @property
    def net_revenue(self) -> Decimal:
        return _net_revenue(
            self.order_status, self.effective_net_order_amount, self.refund_amount
        )

    def as_dict(self) -> dict:
        return {
            "order_id": self.order_id,
            "order_line_id": self.order_line_id,
            "order_date": self.order_date.isoformat(),
            "order_status": self.order_status,
            "gross_amount": str(self.gross_amount),
            "net_order_amount": str(self.effective_net_order_amount),
            "refund_amount": str(self.refund_amount),
            "net_revenue": str(self.net_revenue),
            "is_late_adjusted": self.is_late_adjusted,
            "arrival_lag_days": self.arrival_lag_days,
            "last_event_ts": self.last_event_ts.isoformat(),
            "last_source_lsn": self.last_source_lsn,
        }


@dataclass(frozen=True)
class LateEvent:
    """A cancellation/refund postimage for an existing order line.

    ``refund_amount`` is the cumulative postimage refund (not a delta), so
    replaying the same event is a no-op. Partial-refund postimages must be
    non-regressing relative to the stored cumulative refund. A cancellation
    without an explicit ``refund_amount`` keeps the actual completed
    refunds already recorded (default 0 for a fresh row) while forcing
    ``net_revenue`` to 0; an explicit amount is recorded as-is (subject to
    the refund bounds enforced at apply time). ``order_status=None``
    defaults by ``event_kind``: cancellation -> ``cancelled``, full refund
    -> ``refunded``, partial refund -> keep the stored status.
    """

    order_id: str
    order_line_id: str
    event_ts: datetime
    source_lsn: int
    event_kind: str
    refund_amount: Optional[Decimal] = None
    order_status: Optional[str] = None

    def __post_init__(self) -> None:
        if self.event_kind not in ("cancellation", "partial_refund", "full_refund"):
            raise ValueError(f"unknown event_kind: {self.event_kind!r}")

    @property
    def key(self) -> tuple[str, str]:
        return (self.order_id, self.order_line_id)


@dataclass(frozen=True)
class LateArrivalException:
    """Dead-letter record for an out-of-window (``lag >= lookback``) event.

    Never raised for control flow; collected on the engine so an operator
    can run an explicit backfill of ``recommended_backfill_partition``.
    """

    order_id: str
    order_line_id: str
    order_date: date
    arrival_lag_days: int
    event_ts: datetime
    source_lsn: int
    event_kind: str
    recommended_backfill_partition: date
    reason: str = "arrival_lag_exceeds_lookback_window"

    @property
    def key(self) -> tuple[str, str]:
        return (self.order_id, self.order_line_id)


@dataclass(frozen=True)
class RunReceipt:
    """Exact accounting of one incremental (or backfill) run."""

    partitions_touched: frozenset[date]
    rows_applied: int
    rows_skipped_stale: int
    exceptions_emitted: int
    mode: str


@dataclass
class LateArrivingEngine:
    """Partitioned ``insert_overwrite`` simulator with bounded reopen."""

    lookback_days: int = DEFAULT_LOOKBACK_DAYS
    _partitions: dict[date, dict[tuple[str, str], OrderFactRow]] = field(default_factory=dict)
    _key_index: dict[tuple[str, str], date] = field(default_factory=dict)
    dead_letter: list[LateArrivalException] = field(default_factory=list)

    def __post_init__(self) -> None:
        if isinstance(self.lookback_days, bool):
            raise TypeError("lookback_days must be an int, not bool")
        if not isinstance(self.lookback_days, int) or self.lookback_days < 1:
            raise ValueError("lookback_days must be a positive integer")

    @staticmethod
    def _validate_no_conflicting_duplicates(events: list[LateEvent]) -> None:
        """Reject same ``(key, event_ts, source_lsn)`` with conflicting payloads.

        Real CDC ``change_seq`` is unique per order, so a duplicate version
        with a different ``event_kind``/refund/status is malformed input;
        resolving it by input order would be nondeterministic. Identical
        duplicates are allowed and remain idempotent replays.
        """
        seen: dict[tuple, tuple] = {}
        for event in events:
            signature = (event.key, event.event_ts, event.source_lsn)
            payload = (event.event_kind, event.refund_amount, event.order_status)
            if signature in seen and seen[signature] != payload:
                raise ValueError(
                    "conflicting events for same (key, event_ts, source_lsn): "
                    f"{signature}"
                )
            seen[signature] = payload

    def _append_dead_letter(self, exception: LateArrivalException) -> bool:
        """Append unless an entry with the same identity already exists."""
        identity = (
            exception.key,
            exception.event_ts,
            exception.source_lsn,
            exception.event_kind,
        )
        for existing in self.dead_letter:
            if (
                existing.key,
                existing.event_ts,
                existing.source_lsn,
                existing.event_kind,
            ) == identity:
                return False
        self.dead_letter.append(exception)
        return True

    # -- loading ---------------------------------------------------------
    def load_initial(self, rows: Iterable[OrderFactRow]) -> RunReceipt:
        """Load Day-D rows; rejects duplicate keys instead of overwriting."""
        touched: set[date] = set()
        loaded = 0
        for row in rows:
            if row.key in self._key_index:
                raise ValueError(f"duplicate order line key: {row.key}")
            self._partitions.setdefault(row.order_date, {})[row.key] = row
            self._key_index[row.key] = row.order_date
            touched.add(row.order_date)
            loaded += 1
        return RunReceipt(frozenset(touched), loaded, 0, 0, "initial_load")

    # -- event application -------------------------------------------------
    @staticmethod
    def _apply_to_row(row: OrderFactRow, event: LateEvent, lag: int) -> OrderFactRow:
        if event.order_status is not None:
            status = event.order_status
        elif event.event_kind == "cancellation":
            status = "cancelled"
        elif event.event_kind == "full_refund":
            status = "refunded"
        else:
            status = row.order_status
        net_amount = row.effective_net_order_amount
        if event.refund_amount is not None:
            refund = event.refund_amount
        elif event.event_kind == "full_refund":
            # Full refund of the post-discount basis (e.g. gross 100 with a
            # 10% discount refunds 90, not 100), so net revenue reaches 0.
            refund = net_amount
        else:
            # Cancellation / partial without an explicit amount keeps the
            # actual cumulative completed refunds (0 on a fresh row);
            # cancelling alone never invents a refund, mirroring SQL where
            # refund_amount is sum(completed_refund_amount) from returns.
            refund = row.refund_amount
        if refund < Decimal("0") or refund > net_amount:
            raise ValueError(
                "refund_amount must satisfy 0 <= refund_amount <= "
                f"net_order_amount ({net_amount}); got {refund}"
            )
        if event.event_kind == "partial_refund" and refund < row.refund_amount:
            raise ValueError(
                "partial_refund refund_amount is a cumulative postimage and "
                "must not regress: "
                f"stored {row.refund_amount}, event {refund}"
            )
        return replace(
            row,
            order_status=status,
            refund_amount=refund,
            last_event_ts=event.event_ts,
            last_source_lsn=event.source_lsn,
            is_late_adjusted=lag > 0,
            arrival_lag_days=lag,
        )

    def apply_events(
        self,
        events: Iterable[LateEvent],
        *,
        backfill_partitions: Optional[Iterable[date]] = None,
        as_of_date: Optional[date] = None,
    ) -> RunReceipt:
        """Apply a batch in deterministic ``(event_ts, source_lsn)`` order.

        Negative lag (``event_ts.date() < order_date``) raises ``ValueError``
        before the stale check. In-window events (``0 <= lag <
        lookback_days``) reopen only their own ``order_date`` partition.
        Out-of-window events (``lag >= lookback_days``, or a post-order
        change whose ``order_date < as_of_date - (lookback_days - 1)
        days``) go to ``dead_letter`` unless their partition is listed in
        ``backfill_partitions`` (explicit backfill mode), in which case they
        apply and every dead-letter entry for the key superseded by the
        applied ``(event_ts, source_lsn)`` is cleared. Dead-letter appends
        are deduplicated by ``(key, event_ts, source_lsn, event_kind)`` so
        replays are idempotent.

        When ``as_of_date`` (the run date) is supplied, the reopen window is
        the inclusive ``lookback_days`` calendar partitions
        ``[as_of_date - (lookback_days - 1), as_of_date]``; an event is also
        out-of-window when it is a post-order change (``lag > 0``) whose
        ``order_date < as_of_date - (lookback_days - 1)`` — the same
        predicate as ``fct_late_arrival_exceptions`` — so e.g. a lag-14
        event seen by a run at ``as_of = order_date + 21`` dead-letters
        instead of being silently dropped outside the reopen window.
        Events whose ``(event_ts, source_lsn)`` is not newer than the
        stored row are stale replays and never regress state.
        """
        if isinstance(as_of_date, datetime):
            as_of_date = as_of_date.date()
        elif as_of_date is not None and not isinstance(as_of_date, date):
            raise TypeError("as_of_date must be a date or None")
        backfill = frozenset(backfill_partitions or ())
        mode = "backfill" if backfill else "incremental"
        touched: set[date] = set()
        applied = 0
        skipped = 0
        emitted = 0
        ordered = sorted(events, key=lambda e: (e.event_ts, e.source_lsn))
        self._validate_no_conflicting_duplicates(ordered)
        for event in ordered:
            partition_date = self._key_index.get(event.key)
            if partition_date is None:
                raise KeyError(f"late event for unknown order line: {event.key}")
            lag = (event.event_ts.date() - partition_date).days
            if lag < 0:
                raise ValueError(
                    f"late event timestamp {event.event_ts!r} precedes "
                    f"order_date {partition_date} for {event.key} (lag {lag})"
                )
            out_of_window = lag >= self.lookback_days or (
                as_of_date is not None
                and lag > 0
                and partition_date
                < as_of_date - timedelta(days=self.lookback_days - 1)
            )
            if out_of_window and partition_date not in backfill:
                if self._append_dead_letter(LateArrivalException(
                    order_id=event.order_id,
                    order_line_id=event.order_line_id,
                    order_date=partition_date,
                    arrival_lag_days=lag,
                    event_ts=event.event_ts,
                    source_lsn=event.source_lsn,
                    event_kind=event.event_kind,
                    recommended_backfill_partition=partition_date,
                )):
                    emitted += 1
                continue
            partition = self._partitions[partition_date]
            current = partition[event.key]
            if (event.event_ts, event.source_lsn) <= (current.last_event_ts, current.last_source_lsn):
                skipped += 1
                continue
            updated = self._apply_to_row(current, event, lag)
            if updated == current:
                skipped += 1
                continue
            # insert_overwrite of exactly this one partition.
            rewritten = dict(partition)
            rewritten[event.key] = updated
            self._partitions[partition_date] = rewritten
            touched.add(partition_date)
            applied += 1
            if partition_date in backfill:
                self.dead_letter = [
                    item for item in self.dead_letter
                    if not (
                        item.key == event.key
                        and (item.event_ts, item.source_lsn)
                        <= (event.event_ts, event.source_lsn)
                    )
                ]
        return RunReceipt(frozenset(touched), applied, skipped, emitted, mode)

    def backfill(self, partitions: Iterable[date], events: Iterable[LateEvent]) -> RunReceipt:
        """Explicit backfill: re-submit dead-lettered events for given partitions.

        Applying a backfill event clears every dead-letter entry for the
        same key whose ``(event_ts, source_lsn)`` is <= the applied
        event's, so a superseding newer event resolves stale older
        dead-letters, not only its exact replay.
        """
        return self.apply_events(events, backfill_partitions=partitions)

    # -- inspection --------------------------------------------------------
    def partition(self, partition_date: date) -> tuple[OrderFactRow, ...]:
        rows = self._partitions.get(partition_date, {})
        return tuple(rows[key] for key in sorted(rows))

    def partitions(self) -> dict[date, tuple[OrderFactRow, ...]]:
        return {day: self.partition(day) for day in sorted(self._partitions)}

    def row(self, order_id: str, order_line_id: str) -> OrderFactRow:
        return self._partitions[self._key_index[(order_id, order_line_id)]][(order_id, order_line_id)]

    def canonical_bytes(self) -> bytes:
        """Deterministic serialization for byte-for-byte replay comparisons."""
        payload = {
            day.isoformat(): [row.as_dict() for row in rows]
            for day, rows in self.partitions().items()
        }
        return json.dumps(payload, sort_keys=True).encode("utf-8")

    # -- full-refresh oracle ----------------------------------------------
    @classmethod
    def full_refresh_oracle(
        cls,
        initial_rows: Iterable[OrderFactRow],
        all_events: Iterable[LateEvent],
    ) -> dict[date, tuple[OrderFactRow, ...]]:
        """Recompute final state from scratch, ignoring the lookback window.

        Events are applied in ``(event_ts, source_lsn)`` order with the
        same conflict rule, so an incremental/backfilled engine must
        reconcile exactly against this oracle. Negative lag raises
        ``ValueError`` before the stale check, exactly as in
        ``apply_events``.
        """
        index: dict[tuple[str, str], OrderFactRow] = {}
        for row in initial_rows:
            if row.key in index:
                raise ValueError(f"duplicate order line key: {row.key}")
            index[row.key] = row
        ordered = sorted(all_events, key=lambda e: (e.event_ts, e.source_lsn))
        cls._validate_no_conflicting_duplicates(ordered)
        for event in ordered:
            current = index.get(event.key)
            if current is None:
                raise KeyError(f"late event for unknown order line: {event.key}")
            lag = (event.event_ts.date() - current.order_date).days
            if lag < 0:
                raise ValueError(
                    f"late event timestamp {event.event_ts!r} precedes "
                    f"order_date {current.order_date} for {event.key} (lag {lag})"
                )
            if (event.event_ts, event.source_lsn) <= (current.last_event_ts, current.last_source_lsn):
                continue
            updated = cls._apply_to_row(current, event, lag)
            if updated != current:
                index[event.key] = updated
        grouped: dict[date, list[OrderFactRow]] = {}
        for row in index.values():
            grouped.setdefault(row.order_date, []).append(row)
        return {
            day: tuple(sorted(rows, key=lambda r: r.key))
            for day, rows in sorted(grouped.items())
        }
