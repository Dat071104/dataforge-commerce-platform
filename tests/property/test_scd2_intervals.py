from __future__ import annotations

import csv
from collections import defaultdict
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory

from hypothesis import given
from hypothesis import strategies as st

from dataforge.generator import generate


@given(
    count=st.integers(min_value=1, max_value=20),
    seed=st.integers(min_value=0, max_value=100_000),
)
def test_generated_customer_segments_are_valid_and_contiguous(count: int, seed: int) -> None:
    with TemporaryDirectory() as temporary_directory:
        destination = Path(temporary_directory) / "generated"
        generate(count=count, seed=seed, dest=destination)
        with (destination / "customer_segments.csv").open(
            encoding="utf-8", newline=""
        ) as source:
            rows = list(csv.DictReader(source))

    by_customer: dict[str, list[dict[str, str]]] = defaultdict(list)
    for row in rows:
        by_customer[row["customer_id"]].append(row)

    assert by_customer
    for customer_rows in by_customer.values():
        intervals = sorted(
            customer_rows,
            key=lambda row: (date.fromisoformat(row["valid_from"]), row["segment"]),
        )
        assert sum(row["valid_to"] == "" for row in intervals) == 1

        for index, interval in enumerate(intervals):
            start = date.fromisoformat(interval["valid_from"])
            end = date.fromisoformat(interval["valid_to"]) if interval["valid_to"] else None
            if end is not None:
                assert start < end

            if index == len(intervals) - 1:
                assert end is None
                continue

            next_start = date.fromisoformat(intervals[index + 1]["valid_from"])
            assert end is not None
            assert end <= next_start
            assert end == next_start
