"""Prepare small-medium bounded correction fixtures without cloud access."""

from __future__ import annotations

import argparse
import hashlib
import json
from dataclasses import asdict, replace
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path

from dataforge.incremental.updated_at import SourceRow, rows_hash


def main() -> None:
    import pyarrow as pa  # type: ignore[import-untyped]
    import pyarrow.parquet as pq  # type: ignore[import-untyped]

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    receipt = json.loads(args.source.with_suffix(".json").read_text(encoding="utf-8"))
    if hashlib.sha256(args.source.read_bytes()).hexdigest() != receipt["parquet_sha256"]:
        raise ValueError("original source byte mismatch")
    original = pq.read_table(args.source)
    rows = [SourceRow(**row) for row in original.to_pylist()]
    if rows_hash(rows) != receipt["row_hash"]:
        raise ValueError("original source value mismatch")
    args.output.mkdir(parents=True, exist_ok=False)
    anchor = date(2024, 1, 10)
    d3 = min(row.pk for row in rows if row.business_date == anchor - timedelta(days=3))
    d2 = min(row.pk for row in rows if row.business_date == anchor - timedelta(days=2))

    def increase(row: SourceRow, delta: Decimal) -> SourceRow:
        if row.amount is None:
            raise ValueError("selected correction needs a nonnull original amount")
        return replace(
            row, amount=row.amount + delta, updated_at=row.updated_at + timedelta(days=2)
        )

    corrected = [
        increase(row, Decimal("1.00"))
        if row.pk == d3
        else increase(row, Decimal("2.00"))
        if row.pk == d2
        else row
        for row in rows
    ]
    moved = [
        replace(row, business_date=date(2024, 1, 12), updated_at=row.updated_at + timedelta(days=1))
        if row.pk == d3
        else row
        for row in corrected
    ]
    controls: dict[str, object] = {
        "anchor": anchor.isoformat(),
        "D_minus_3_key": d3,
        "D_minus_2_key": d2,
        "moved_old_date": "2024-01-07",
        "moved_new_date": "2024-01-12",
    }
    for name, values in [("corrected", corrected), ("moved", moved), ("empty", [])]:
        path = args.output / (name + ".parquet")
        pq.write_table(
            pa.Table.from_pylist([asdict(row) for row in values], schema=original.schema),
            path,
            compression="snappy",
        )
        control = {
            "source_identity": "dataforge-m4-payments-v1",
            "parquet_sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
            "row_hash": rows_hash(values),
            "row_count": len(values),
            "scenario": name,
            "original_source_sha256": receipt["parquet_sha256"],
        }
        path.with_suffix(".json").write_text(json.dumps(control, indent=2), encoding="utf-8")
        controls[name] = control
    (args.output / "controls.json").write_text(json.dumps(controls, indent=2), encoding="utf-8")
    print("Prepared D-3/D-2, moved-date and empty-current fixtures")


if __name__ == "__main__":
    main()
