"""Deterministic delivery and ordering anomalies placed in landing files."""

from __future__ import annotations

from typing import Any, Sequence, TypeVar

Row = TypeVar("Row", bound=Sequence[str])


def add_exact_duplicates(rows: list[Row], rate: float, rng: Any) -> tuple[list[Row], int]:
    """Append a reproducible sample of byte-equivalent row values."""
    duplicate_count = round(len(rows) * rate)
    if not rows or duplicate_count == 0:
        return rows, 0
    indexes = rng.choice(len(rows), size=duplicate_count, replace=duplicate_count > len(rows))
    rows.extend(rows[int(index)] for index in indexes)
    return rows, duplicate_count


def introduce_out_of_order_rows(rows: list[Row], period: int = 200) -> int:
    """Swap adjacent change records periodically, leaving 1% of rows out of order."""
    if period < 2:
        raise ValueError("period must be at least 2")
    moved = 0
    for index in range(0, len(rows) - 1, period):
        rows[index], rows[index + 1] = rows[index + 1], rows[index]
        moved += 2
    return moved
