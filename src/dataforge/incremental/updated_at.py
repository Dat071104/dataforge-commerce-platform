"""Bounded timestamp-window semantics for the isolated synthetic payment lab.

This module cannot detect hard deletes or timestamps older than the reopened
window. Transport, publication and durable checkpoints belong to the runner.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal


@dataclass(frozen=True)
class SourceRow:
    pk: str
    updated_at: datetime
    business_date: date
    amount: Decimal | None
    status: str | None
    is_deleted: bool = False


@dataclass(frozen=True)
class Cursor:
    updated_at: datetime
    pk: str


def _timestamp(value: datetime) -> datetime:
    if not isinstance(value, datetime) or value.utcoffset() != timedelta(0):
        raise ValueError("timestamp must be aware UTC")
    return value.astimezone(timezone.utc)


def _key(value: str) -> str:
    if not isinstance(value, str) or not value or value.strip() != value:
        raise ValueError("pk must be a nonempty immutable string without outer whitespace")
    return value


def _validate(row: SourceRow) -> SourceRow:
    _key(row.pk)
    _timestamp(row.updated_at)
    if not isinstance(row.business_date, date) or isinstance(row.business_date, datetime):
        raise ValueError("business_date must be a date")
    if row.amount is not None:
        amount = row.amount
        if not isinstance(amount, Decimal) or not amount.is_finite():
            raise ValueError("amount must be a finite Decimal or null")
        if amount.as_tuple().exponent != -2 or abs(amount) >= Decimal("10000000000000000"):
            raise ValueError("amount must be exact NUMERIC(18,2)")
    if row.status is not None and not isinstance(row.status, str):
        raise ValueError("status must be string or null")
    if not isinstance(row.is_deleted, bool):
        raise ValueError("is_deleted must be boolean")
    return row


def _order(row: SourceRow) -> tuple[datetime, str]:
    return row.updated_at, row.pk


def select_window(
    rows: Iterable[SourceRow],
    cursor: Cursor | None,
    upper: datetime,
    lookback: timedelta = timedelta(days=1),
) -> tuple[SourceRow, ...]:
    """Reopen the entire inclusive timestamp band, then sort a stable snapshot."""
    _timestamp(upper)
    if not isinstance(lookback, timedelta) or lookback < timedelta(0):
        raise ValueError("lookback must be nonnegative")
    lower = None
    if cursor is not None:
        _timestamp(cursor.updated_at)
        _key(cursor.pk)
        if upper < cursor.updated_at:
            raise ValueError("upper bound cannot precede the committed cursor")
        lower = cursor.updated_at - lookback
    unique: dict[tuple[datetime, str], SourceRow] = {}
    for item in rows:
        row = _validate(item)
        if row.updated_at > upper or (lower is not None and row.updated_at < lower):
            continue
        key = _order(row)
        if key in unique and unique[key] != row:
            raise ValueError("conflicting equal timestamp versions")
        unique[key] = row
    return tuple(unique[key] for key in sorted(unique))


def merge_current(
    current: Iterable[SourceRow], incoming: Iterable[SourceRow]
) -> tuple[SourceRow, ...]:
    """Keep tombstones and refuse ambiguous recency instead of guessing."""
    versions: dict[tuple[datetime, str], SourceRow] = {}
    latest: dict[str, SourceRow] = {}
    for group in (current, incoming):
        for item in group:
            row = _validate(item)
            key = _order(row)
            if key in versions and versions[key] != row:
                raise ValueError("conflicting equal timestamp versions")
            versions[key] = row
            previous = latest.get(row.pk)
            if previous is None or row.updated_at > previous.updated_at:
                latest[row.pk] = row
    return tuple(latest[key] for key in sorted(latest))


def rows_hash(rows: Iterable[SourceRow]) -> str:
    """Canonical duplicate-sensitive hash over all typed values."""
    values: list[str] = []
    for item in rows:
        row = _validate(item)
        values.append(json.dumps(
            [row.pk, row.updated_at.isoformat(timespec="microseconds"),
             row.business_date.isoformat(),
             None if row.amount is None else format(row.amount, ".2f"),
             row.status, row.is_deleted],
            ensure_ascii=False, separators=(",", ":"), allow_nan=False,
        ))
    return hashlib.sha256(json.dumps(sorted(values), ensure_ascii=False,
                                     separators=(",", ":")).encode("utf-8")).hexdigest()


def next_cursor(rows: Iterable[SourceRow], previous: Cursor | None) -> Cursor | None:
    """Calculate a candidate; callers must verify publish before persisting it."""
    keys: list[tuple[datetime, str]] = []
    if previous is not None:
        keys.append((_timestamp(previous.updated_at), _key(previous.pk)))
    for item in rows:
        row = _validate(item)
        keys.append(_order(row))
    if not keys:
        return None
    timestamp, pk = max(keys)
    return Cursor(timestamp, pk)
