from __future__ import annotations

import csv
from collections import Counter, defaultdict
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path

from dataforge.generator_v2 import ProfileSpec, generate_dataset


def _read_rows(root: Path, table: str) -> list[dict[str, str]]:
    rows: list[dict[str, str]] = []
    for path in sorted((root / table).glob("part-*.csv")):
        with path.open("r", encoding="utf-8", newline="") as stream:
            rows.extend(csv.DictReader(stream))
    return rows


def test_change_replay_and_fact_relationships_hold(tmp_path: Path) -> None:
    spec = ProfileSpec(
        name="test-scale",
        orders=2_000,
        customers=250,
        products=50,
        sellers=8,
        start_date=date(2024, 10, 1),
        end_date=date(2024, 12, 31),
    )
    output = tmp_path / "commerce"
    manifest = generate_dataset("test-scale", seed=42, output=output, spec=spec)

    orders = {row["order_id"]: row["status"] for row in _read_rows(output, "orders")}
    change_parts: list[list[dict[str, str]]] = []
    for path in sorted((output / "order_changes").glob("part-*.csv")):
        with path.open("r", encoding="utf-8", newline="") as stream:
            change_parts.append(list(csv.DictReader(stream)))
    change_rows = [row for part in change_parts for row in part]
    replay: dict[str, str] = {}
    for event in sorted(change_rows, key=lambda row: int(row["change_seq"])):
        operation = event["op"]
        key = event["order_id"]
        if operation == "I":
            assert key not in replay
            replay[key] = event["status"]
        elif operation == "U":
            assert key in replay
            replay[key] = event["status"]
        else:
            assert operation == "D"
            assert key in replay
            del replay[key]
    assert replay == orders

    hard_deleted = {row["order_id"] for row in change_rows if row["op"] == "D"}
    soft_deleted = {
        row["order_id"] for row in change_rows
        if row["op"] == "U" and row["is_deleted"] == "true"
    }
    assert hard_deleted.isdisjoint(orders)
    assert soft_deleted.issubset(orders)
    for table in ("order_items", "payments", "shipments", "order_promotions"):
        assert not hard_deleted.intersection(row["order_id"] for row in _read_rows(output, table))

    item_rows: dict[str, dict[str, str]] = {}
    items_by_order: dict[str, list[str]] = defaultdict(list)
    order_net: dict[str, Decimal] = defaultdict(Decimal)
    for row in _read_rows(output, "order_items"):
        item_id = row["order_item_id"]
        if item_id in item_rows:
            assert item_rows[item_id] == row
            continue
        item_rows[item_id] = row
        items_by_order[row["order_id"]].append(item_id)
        gross = Decimal(row["quantity"]) * Decimal(row["unit_price"])
        order_net[row["order_id"]] += gross * (Decimal(1) - Decimal(row["discount_pct"]))

    payments_by_id = {row["payment_id"]: row for row in _read_rows(output, "payments")}
    successful_by_order: dict[str, Decimal] = defaultdict(Decimal)
    for payment in payments_by_id.values():
        if payment["status"] == "success":
            successful_by_order[payment["order_id"]] += Decimal(payment["amount"])
    delivered = {key for key, status in orders.items() if status == "delivered"}
    assert delivered
    assert all(successful_by_order[key] == order_net[key] for key in delivered)

    shipments = {row["shipment_id"]: row for row in _read_rows(output, "shipments")}
    shipped_items: Counter[str] = Counter()
    shipment_item_rows = _read_rows(output, "shipment_items")
    for link in shipment_item_rows:
        shipped_items[link["order_item_id"]] += 1
        assert link["shipment_id"] in shipments
    for order_id in delivered:
        for item_id in items_by_order[order_id]:
            assert shipped_items[item_id] == 1

    promotion_windows = {
        row["promotion_id"]: (row["start_date"], row["end_date"])
        for row in _read_rows(output, "promotions")
    }
    order_dates = {row["order_id"]: row["order_date"] for row in _read_rows(output, "orders")}
    for link in _read_rows(output, "order_promotions"):
        start, end = promotion_windows[link["promotion_id"]]
        assert start <= order_dates[link["order_id"]] <= end

    out_of_order_rows = 0
    change_row_count = 0
    for part in change_parts:
        ordered = sorted(part, key=lambda row: int(row["change_seq"]))
        out_of_order_rows += sum(left != right for left, right in zip(part, ordered))
        change_row_count += len(part)
    assert 0.005 <= out_of_order_rows / change_row_count <= 0.02

    update_rows = [row for row in change_rows if row["op"] == "U"]
    late_rows = [
        row for row in update_rows
        if datetime.fromisoformat(row["recorded_at"].replace("Z", "+00:00"))
        > datetime.fromisoformat(row["updated_at"].replace("Z", "+00:00"))
    ]
    assert 0.01 <= len(late_rows) / len(update_rows) <= 0.04
    assert manifest["anomaly_counts"]["same_timestamp_orders"] > 0
