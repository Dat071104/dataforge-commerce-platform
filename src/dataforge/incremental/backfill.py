"""Pure date and candidate-state checks for bounded partition replacement."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Iterable
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

from .updated_at import SourceRow, rows_hash


def build_plan(
    source: Path, start: date, end: date, *, dataset: str, entity: str
) -> dict[str, Any]:
    """Read only a local verified extraction; make no network calls."""
    import pyarrow.parquet as pq  # type: ignore[import-untyped]

    if dataset != "m3_dev" or entity not in {
        "m4_backfill_payments",
        "m4_backfill_payments_fix1",
        "m4_backfill_payments_fix2",
    }:
        raise ValueError("destination is outside the exact M4 backfill allowlist")
    dates = plan_dates(start, end)
    if start < date(2024, 1, 1) or end > date(2025, 12, 31):
        raise ValueError("range outside verified medium fixture")
    receipt = json.loads(source.with_suffix(".json").read_text(encoding="utf-8"))
    digest = hashlib.sha256(source.read_bytes()).hexdigest()
    if digest != receipt["parquet_sha256"]:
        raise ValueError("source Parquet bytes differ from source receipt")
    if receipt["source_identity"] != "dataforge-m4-payments-v1":
        raise ValueError("unapproved source identity")
    rows = [SourceRow(**row) for row in pq.read_table(source).to_pylist()]
    if rows_hash(rows) != receipt["row_hash"] or len(rows) != receipt["row_count"]:
        raise ValueError("source typed values differ from source receipt")
    if len({row.pk for row in rows}) != len(rows):
        raise ValueError("source contains duplicate primary keys")
    partitions = []
    for day in dates:
        candidates = [row for row in rows if row.business_date == day]
        partitions.append(
            {"date": day.isoformat(), "rows": len(candidates), "hash": rows_hash(candidates)}
        )
    return {
        "dataset": dataset,
        "entity": entity,
        "source_identity": receipt["source_identity"],
        "source_path": str(source),
        "source_sha256": digest,
        "source_row_hash": receipt["row_hash"],
        "partitions": partitions,
        "estimated_source_bytes": source.stat().st_size,
        "estimated_logical_input_bytes": sum(
            8
            + 8
            + 1
            + len(row.pk.encode("utf-8"))
            + 2
            + (16 if row.amount is not None else 0)
            + (len(row.status.encode("utf-8")) + 2 if row.status is not None else 0)
            for row in rows
        ),
        "estimate_scope": "local Parquet bytes and estimated logical input bytes; warehouse job receipts are authoritative",
        "replacement_policy": "atomic declared partitions; empty populated date fails",
        "lock_identity": f"{dataset}.{entity}",
        "execute_default": False,
    }


def _date(value: date) -> date:
    if not isinstance(value, date) or isinstance(value, datetime):
        raise ValueError("expected a business date")
    return value


def _span(days: int) -> int:
    if isinstance(days, bool) or not isinstance(days, int) or not 1 <= days <= 366:
        raise ValueError("span must be an integer in 1..366")
    return days


def plan_dates(start: date, end: date, max_days: int = 366) -> tuple[date, ...]:
    limit = _span(max_days)
    length = (_date(end) - _date(start)).days + 1
    if not 1 <= length <= limit:
        raise ValueError("reversed or excessive inclusive date range")
    return tuple(start + timedelta(days=index) for index in range(length))


def late_dates(anchor: date, days: int = 4) -> tuple[date, ...]:
    count = _span(days)
    return plan_dates(_date(anchor) - timedelta(days=count - 1), anchor)


def validate_replacement(
    before: Iterable[SourceRow], after: Iterable[SourceRow], partitions: Iterable[date]
) -> None:
    old = tuple(before)
    new = tuple(after)
    selected = {_date(day) for day in partitions}
    # Validate all typed values even when there is no selected partition loop.
    rows_hash(old)
    rows_hash(new)
    if old and not new:
        raise ValueError("empty current source against populated target requires rebuild")
    if len({row.pk for row in old}) != len(old) or len({row.pk for row in new}) != len(new):
        raise ValueError("replacement requires unique primary keys")
    old_keys = {row.pk: row for row in old}
    new_keys = {row.pk: row for row in new}
    for key in old_keys.keys() | new_keys.keys():
        previous, candidate = old_keys.get(key), new_keys.get(key)
        if previous == candidate:
            continue
        affected = {row.business_date for row in (previous, candidate) if row is not None}
        if not affected <= selected:
            raise ValueError("changed or moved row crosses undeclared partitions")
    # Moving every row out of a selected old partition is allowed only when
    # every removed key survives in another selected partition. This is an
    # explicit move, not an unexplained empty replacement/source loss.
    for day in selected:
        previous_rows = [row for row in old if row.business_date == day]
        if previous_rows and not any(row.business_date == day for row in new):
            if not all(
                row.pk in new_keys and new_keys[row.pk].business_date in selected
                for row in previous_rows
            ):
                raise ValueError("emptied populated partition requires rebuild")
