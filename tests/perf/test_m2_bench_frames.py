from __future__ import annotations

import csv
from pathlib import Path

from scripts.m2_bench_frames import _lazy_polars_group, _pandas_group, _polars_group


def _write(path: Path, header: list[str], rows: list[list[str]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(header)
        writer.writerows(rows)


def test_pandas_polars_and_lazy_groupby_are_equal_after_exact_dedupe(tmp_path: Path) -> None:
    orders = [
        ["order_id", "customer_id", "order_date", "province_id", "status"],
        ["O1", "C1", "2024-01-01", "HCM", "delivered"],
        ["O1", "C1", "2024-01-01", "HCM", "delivered"],
        ["O2", "C2", "2024-01-02", "HCM", "processing"],
    ]
    items = [
        ["order_item_id", "order_id", "product_id", "quantity", "unit_price", "discount_pct"],
        ["I1", "O1", "P1", "2", "10000", "0.0500"],
        ["I1", "O1", "P1", "2", "10000", "0.0500"],
        ["I2", "O1", "P2", "1", "20000", "0.0000"],
        ["I3", "O2", "P1", "1", "5000", "0.1000"],
    ]
    _write(tmp_path / "orders" / "part-2024-01.csv", orders[0], orders[1:])
    _write(tmp_path / "order_items" / "part-2024-01.csv", items[0], items[1:])

    pandas = _pandas_group(tmp_path)
    polars = _polars_group(tmp_path)
    lazy = _lazy_polars_group(tmp_path)

    assert pandas == polars == lazy == [{
        "province_id": "HCM",
        "month": "2024-01",
        "net_amount": 43_500,
        "order_count": 2,
    }]
