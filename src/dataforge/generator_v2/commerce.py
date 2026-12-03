"""Month-at-a-time generation for the commerce snapshot and event tables."""

from __future__ import annotations

from calendar import monthrange
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from typing import Any

import numpy as np

from .anomalies import introduce_out_of_order_rows
from .calendar import month_key, sample_dates
from .profiles import ProfileSpec
from .schema import TABLE_COLUMNS

Row = tuple[str, ...]
RowsByTable = dict[str, list[Row]]

PROVINCES: tuple[tuple[str, str, str], ...] = (
    ("HCM", "TP. Ho Chi Minh", "South"),
    ("HN", "Ha Noi", "North"),
    ("DN", "Da Nang", "Central"),
    ("CT", "Can Tho", "South"),
    ("HP", "Hai Phong", "North"),
    ("BD", "Binh Duong", "South"),
    ("KH", "Khanh Hoa", "Central"),
    ("LA", "Long An", "South"),
)
PROVINCE_WEIGHTS = (0.36, 0.30, 0.08, 0.052, 0.052, 0.052, 0.052, 0.052)
_TABLE_IDS = {
    "customers": 1, "products": 2, "sellers": 3, "product_sellers": 4,
    "customer_changes": 5, "promotions": 6, "orders": 10, "order_items": 11,
    "payments": 12, "shipments": 13, "returns": 14, "inventory": 15,
    "weather_daily": 16, "order_promotions": 17, "shipment_items": 18,
    "order_changes": 19, "order_changes_shuffle": 20,
    "orders_duplicates": 21, "order_items_duplicates": 22, "payments_duplicates": 23,
}
_CATEGORIES = ("Fashion", "Footwear", "Accessories", "Beauty")
_SEGMENTS = ("Regular", "VIP", "Premium")
_CARRIERS = ("GHN", "GHTK", "Viettel Post", "J&T Express")
_PAYMENT_METHODS = ("card", "COD", "wallet", "bank_transfer")


def table_rng(seed: int, table: str, month_index: int = 0) -> Any:
    """Create a stream determined only by seed, table ID, and calendar month."""
    try:
        table_id = _TABLE_IDS[table]
    except KeyError as exc:
        raise ValueError(f"unknown RNG stream table {table!r}") from exc
    return np.random.default_rng([seed, table_id, month_index])


def _timestamp(day: date, hour: int = 9) -> str:
    return datetime.combine(day, time(hour=hour), tzinfo=timezone.utc).isoformat().replace("+00:00", "Z")


def _money(value: int) -> str:
    return f"{value:.2f}"


@dataclass(slots=True)
class StaticData:
    """Small shared dimensions and per-effective-month customer/promo rows."""

    rows: RowsByTable
    customers_by_province: dict[str, list[str]]
    customer_changes_by_month: dict[str, list[Row]]
    customer_segments_by_month: dict[str, list[Row]]
    products: list[Row]
    product_ids: list[str]
    hot_product_ids: tuple[str, str]
    product_prices: Any
    product_weights: Any
    promotions_by_month: dict[str, list[Row]]
    promotions: list[tuple[str, date, date]]
    late_customer_changes: int


def build_static_data(spec: ProfileSpec, seed: int) -> StaticData:
    """Build stable dimensions and customer histories before order chunks."""
    province_rng = table_rng(seed, "customers")
    province_weights = np.asarray(PROVINCE_WEIGHTS, dtype=np.float64)
    exact_counts = province_weights * spec.customers
    province_counts = np.floor(exact_counts).astype(np.int64)
    remainder = spec.customers - int(province_counts.sum())
    province_order = sorted(
        range(len(PROVINCES)), key=lambda i: (-(exact_counts[i] - province_counts[i]), i)
    )
    for index in province_order[:remainder]:
        province_counts[index] += 1
    province_indices = np.repeat(np.arange(len(PROVINCES)), province_counts)
    province_rng.shuffle(province_indices)

    customer_start = spec.start_date - timedelta(days=730)
    customer_days = (spec.end_date - customer_start).days + 1
    signup_offsets = province_rng.integers(0, customer_days, size=spec.customers)
    signup_dates = [customer_start + timedelta(days=int(value)) for value in signup_offsets]
    segment_values = province_rng.choice(
        np.asarray(_SEGMENTS, dtype=object),
        size=spec.customers,
        p=(0.68, 0.25, 0.07),
    )
    customer_ids = [f"C{index:09d}" for index in range(1, spec.customers + 1)]
    province_ids = [PROVINCES[int(index)][0] for index in province_indices]

    customers_by_province: dict[str, list[str]] = {province[0]: [] for province in PROVINCES}
    for customer_id, signup, province_id in zip(customer_ids, signup_dates, province_ids):
        if signup <= spec.start_date:
            customers_by_province[province_id].append(customer_id)
    if any(not values for values in customers_by_province.values()):
        raise ValueError("profile customer count must provide customers in all eight provinces")

    customer_rng = table_rng(seed, "customer_changes")
    eligible = [index for index, signup in enumerate(signup_dates) if signup < spec.end_date]
    change_count = min(len(eligible), round(spec.customers * 0.20))
    changed_indices = set(
        int(index) for index in customer_rng.choice(eligible, size=change_count, replace=False)
    ) if change_count else set()
    changes_by_month: dict[str, list[Row]] = {}
    segments_by_month: dict[str, list[Row]] = {}
    current_segments = [str(value) for value in segment_values]
    late_changes = 0
    for index, (customer_id, signup, province_id) in enumerate(
        zip(customer_ids, signup_dates, province_ids)
    ):
        change_day: date | None = None
        changed_segment: str | None = None
        if index in changed_indices:
            first_day = max(spec.start_date, signup + timedelta(days=1))
            available = (spec.end_date - first_day).days + 1
            if available > 0:
                change_day = first_day + timedelta(days=int(customer_rng.integers(0, available)))
                old = current_segments[index]
                changed_segment = "VIP" if old == "Regular" else "Regular"
                current_segments[index] = changed_segment
        initial_valid_to = change_day.isoformat() if change_day else ""
        initial_change: Row = (
            customer_id,
            "1",
            str(segment_values[index]),
            province_id,
            signup.isoformat(),
            _timestamp(signup, 0),
        )
        changes_by_month.setdefault(month_key(signup), []).append(initial_change)
        segments_by_month.setdefault(month_key(signup), []).append(
            (customer_id, str(segment_values[index]), signup.isoformat(), initial_valid_to)
        )
        if change_day is not None and changed_segment is not None:
            recorded_day = change_day
            if customer_rng.random() < 0.02:
                recorded_day += timedelta(days=int(customer_rng.integers(1, 31)))
                late_changes += 1
            changes_by_month.setdefault(month_key(change_day), []).append(
                (customer_id, "2", changed_segment, province_id,
                 change_day.isoformat(), _timestamp(recorded_day, 10))
            )
            segments_by_month.setdefault(month_key(change_day), []).append(
                (customer_id, changed_segment, change_day.isoformat(), "")
            )

    customers: list[Row] = [
        (customer_id, signup.isoformat(), province_id, current_segments[index])
        for index, (customer_id, signup, province_id) in enumerate(
            zip(customer_ids, signup_dates, province_ids)
        )
    ]

    product_rng = table_rng(seed, "products")
    product_ids = [f"P{index:06d}" for index in range(1, spec.products + 1)]
    category_values = product_rng.choice(np.asarray(_CATEGORIES, dtype=object), size=spec.products)
    prices = product_rng.integers(10, 121, size=spec.products, dtype=np.int64) * 10_000
    cogs_basis_points = product_rng.choice(np.asarray([45, 55, 65]), size=spec.products)
    cogs = prices * cogs_basis_points // 100
    products: list[Row] = [
        (product_ids[index], str(category_values[index]),
         f"{category_values[index]} / Line {index % 10 + 1}",
         str(int(prices[index])), str(int(cogs[index])))
        for index in range(spec.products)
    ]
    sellers: list[Row] = [
        (f"SELLER{index:04d}", f"Marketplace seller {index:04d}")
        for index in range(1, spec.sellers + 1)
    ]
    product_sellers: list[Row] = []
    for index, product_id in enumerate(product_ids):
        if index == 1:
            primary = "SELLER0001"
        elif index == 2:
            primary = "SELLER0002"
        else:
            offset = index if index == 0 else index - 3
            primary = f"SELLER{3 + offset % (spec.sellers - 2):04d}"
        secondary_index = 3 + int(product_rng.integers(0, spec.sellers - 2))
        secondary = f"SELLER{secondary_index:04d}"
        if secondary == primary:
            secondary = f"SELLER{3 + (secondary_index - 3 + 1) % (spec.sellers - 2):04d}"
        product_sellers.append((product_id, primary, "true"))
        product_sellers.append((product_id, secondary, "false"))
    ranks = np.arange(1, spec.products + 1, dtype=np.float64)
    product_weights = np.power(ranks, -1.1)
    product_weights /= product_weights.sum()

    promotions_by_month: dict[str, list[Row]] = {}
    promotions: list[tuple[str, date, date]] = []
    promotion_rng = table_rng(seed, "promotions")
    special_windows: list[tuple[str, date, date, float]] = []
    for tet in (date(2024, 2, 10), date(2025, 1, 29), date(2026, 2, 17)):
        special_windows.append((f"Tet {tet.year}", tet - timedelta(days=14),
                                tet + timedelta(days=5), 0.15))
    for year in range(spec.start_date.year, spec.end_date.year + 1):
        special_windows.append((f"11.11 {year}", date(year, 11, 9), date(year, 11, 12), 0.12))
        special_windows.append((f"12.12 {year}", date(year, 12, 10), date(year, 12, 13), 0.10))
    for name, start, end, discount in special_windows:
        if end < spec.start_date or start > spec.end_date:
            continue
        slug = name.split()[0].upper().replace(".", "")
        promotion_id = f"PROMO-{slug}-{start.year}-{start.month:02d}"
        row = (promotion_id, name, start.isoformat(), end.isoformat(), f"{discount:.2f}")
        promotions_by_month.setdefault(month_key(start), []).append(row)
        promotions.append((promotion_id, start, end))
    for year in range(spec.start_date.year, spec.end_date.year + 1):
        for month in range(1, 13):
            first = date(year, month, 1)
            last = date(year, month, monthrange(year, month)[1])
            if last < spec.start_date or first > spec.end_date:
                continue
            start = last - timedelta(days=2)
            next_month = last + timedelta(days=1)
            end = min(spec.end_date, next_month + timedelta(days=1))
            promotion_id = f"PROMO-PAY-{year}{month:02d}"
            discount = float(promotion_rng.choice([0.03, 0.05, 0.08]))
            row = (promotion_id, f"Payday {year}-{month:02d}", start.isoformat(),
                   end.isoformat(), f"{discount:.2f}")
            promotions_by_month.setdefault(month_key(start), []).append(row)
            promotions.append((promotion_id, start, end))

    rows: RowsByTable = {
        "geography": [tuple(row) for row in PROVINCES],
        "customers": customers,
        "products": products,
        "sellers": sellers,
        "product_sellers": product_sellers,
    }
    return StaticData(
        rows=rows,
        customers_by_province=customers_by_province,
        customer_changes_by_month=changes_by_month,
        customer_segments_by_month=segments_by_month,
        products=products,
        product_ids=product_ids,
        hot_product_ids=(product_ids[1], product_ids[2]),
        product_prices=prices,
        product_weights=product_weights,
        promotions_by_month=promotions_by_month,
        promotions=promotions,
        late_customer_changes=late_changes,
    )


def generate_month(
    *,
    spec: ProfileSpec,
    static: StaticData,
    seed: int,
    month_start: date,
    month_end: date,
    order_count: int,
    order_offset: int,
    change_seq: int,
) -> tuple[RowsByTable, int, dict[str, int]]:
    """Generate one month of orders and all row-level children."""
    month_index = month_start.year * 12 + month_start.month
    orders_rng = table_rng(seed, "orders", month_index)
    item_rng = table_rng(seed, "order_items", month_index)
    payment_rng = table_rng(seed, "payments", month_index)
    shipment_rng = table_rng(seed, "shipments", month_index)
    return_rng = table_rng(seed, "returns", month_index)
    promo_rng = table_rng(seed, "order_promotions", month_index)
    change_rng = table_rng(seed, "order_changes", month_index)
    rows: RowsByTable = {name: [] for name in TABLE_COLUMNS}

    order_dates = sample_dates(orders_rng, month_start, month_end, order_count)
    province_indices = orders_rng.choice(
        len(PROVINCES), size=order_count, p=np.asarray(PROVINCE_WEIGHTS, dtype=np.float64)
    )
    customer_ids = np.empty(order_count, dtype=object)
    for province_index, province in enumerate(PROVINCES):
        positions = np.flatnonzero(province_indices == province_index)
        pool = static.customers_by_province[province[0]]
        customer_ids[positions] = orders_rng.choice(pool, size=len(positions), replace=True)
    statuses = orders_rng.choice(
        np.asarray(["delivered", "cancelled", "processing"], dtype=object),
        size=order_count,
        p=(0.86, 0.07, 0.07),
    )
    line_counts = item_rng.choice(
        np.asarray(spec.item_counts, dtype=np.int64),
        size=order_count,
        p=np.asarray(spec.item_probabilities, dtype=np.float64),
    )
    item_count = int(line_counts.sum())
    order_indexes = np.repeat(np.arange(order_count), line_counts)
    starts = np.concatenate((np.asarray([0]), np.cumsum(line_counts)[:-1]))
    line_numbers = np.arange(item_count) - np.repeat(starts, line_counts) + 1
    product_indexes = item_rng.choice(
        spec.products, size=item_count, p=static.product_weights
    )
    quantities = item_rng.choice(np.asarray([1, 1, 1, 2, 3]), size=item_count)
    discounts = item_rng.choice(np.asarray([0, 500, 1000, 1500, 2000]), size=item_count)
    prices = static.product_prices[product_indexes]
    gross = quantities * prices
    net = gross - (gross * discounts // 10_000)
    order_totals = np.bincount(order_indexes, weights=net, minlength=order_count).astype(np.int64)
    order_ids = [f"O{order_offset + index + 1:010d}" for index in range(order_count)]
    item_ids = [
        f"I{order_offset + int(order_indexes[index]) + 1:010d}-{int(line_numbers[index])}"
        for index in range(item_count)
    ]
    rows["orders"] = [
        (order_ids[index], str(customer_ids[index]), order_dates[index].isoformat(),
         PROVINCES[int(province_indices[index])][0], str(statuses[index]))
        for index in range(order_count)
    ]
    rows["order_items"] = [
        (item_ids[index], order_ids[int(order_indexes[index])],
         static.product_ids[int(product_indexes[index])], str(int(quantities[index])),
         str(int(prices[index])), f"{int(discounts[index]) / 10_000:.4f}")
        for index in range(item_count)
    ]

    payment_retry_orders = 0
    partial_shipment_orders = 0
    soft_deletes = 0
    late_order_updates = 0
    same_timestamp_orders = 0
    returns_count = 0
    order_promo_count = 0
    for index in range(order_count):
        order_id = order_ids[index]
        order_day = order_dates[index]
        status = str(statuses[index])
        total = int(order_totals[index])
        first_item = int(starts[index])
        last_item = first_item + int(line_counts[index])
        if status == "delivered":
            retry_count = int(payment_rng.integers(1, 3)) if payment_rng.random() < 0.06 else 0
            payment_retry_orders += int(retry_count > 0)
            split_payment = payment_rng.random() < 0.35
            attempt = 1
            payment_day = min(spec.end_date, order_day + timedelta(days=int(payment_rng.integers(0, 3))))
            for _ in range(retry_count):
                rows["payments"].append(
                    (f"PAY{order_offset + index + 1:010d}-{attempt}", order_id,
                     payment_day.isoformat(), _money(total), "failed",
                     str(payment_rng.choice(_PAYMENT_METHODS)))
                )
                attempt += 1
            success_amounts = (total // 2, total - total // 2) if split_payment else (total,)
            for amount in success_amounts:
                rows["payments"].append(
                    (f"PAY{order_offset + index + 1:010d}-{attempt}", order_id,
                     payment_day.isoformat(), _money(amount), "success",
                     str(payment_rng.choice(_PAYMENT_METHODS)))
                )
                attempt += 1

            partial = int(line_counts[index]) > 1 and shipment_rng.random() < 0.08
            partial_shipment_orders += int(partial)
            split_at = int(shipment_rng.integers(1, int(line_counts[index]))) if partial else last_item
            shipment_groups = (range(first_item, first_item + split_at),
                               range(first_item + split_at, last_item)) if partial else (range(first_item, last_item),)
            for part, group in enumerate(shipment_groups, start=1):
                shipment_id = f"S{order_offset + index + 1:010d}-{part}"
                ship_day = min(spec.end_date, order_day + timedelta(days=int(shipment_rng.integers(0, 3))))
                delivery_day = min(spec.end_date, ship_day + timedelta(days=int(shipment_rng.integers(1, 8))))
                rows["shipments"].append(
                    (shipment_id, order_id, ship_day.isoformat(), delivery_day.isoformat(),
                     "delivered", str(shipment_rng.choice(_CARRIERS)))
                )
                rows["shipment_items"].extend(
                    (shipment_id, item_ids[item_index]) for item_index in group
                )
            for item_index in range(first_item, last_item):
                if return_rng.random() < 0.04:
                    returns_count += 1
                    return_day = min(spec.end_date, order_day + timedelta(days=int(return_rng.integers(5, 15))))
                    rows["returns"].append(
                        (f"R{order_offset + index + 1:010d}-{int(line_numbers[item_index])}",
                         item_ids[item_index], return_day.isoformat(), _money(int(net[item_index])),
                         "completed")
                    )

        active_promos = [
            promotion_id for promotion_id, start, end in static.promotions
            if start <= order_day <= end
        ]
        if active_promos and promo_rng.random() < 0.45:
            promo_count = 2 if len(active_promos) > 1 and promo_rng.random() < 0.08 else 1
            selected = promo_rng.choice(active_promos, size=promo_count, replace=False)
            for promotion_id in selected:
                rows["order_promotions"].append((order_id, str(promotion_id)))
                order_promo_count += 1

        base_time = datetime.combine(order_day, time(hour=9), tzinfo=timezone.utc)
        insert_time = base_time.isoformat().replace("+00:00", "Z")
        change_seq += 1
        rows["order_changes"].append(
            (str(change_seq), order_id, "I", "processing", "false", insert_time, insert_time)
        )
        soft = change_rng.random() < 0.003
        soft_deletes += int(soft)
        late = change_rng.random() < 0.02
        late_order_updates += int(late)
        same_timestamp = change_rng.random() < 0.005
        same_timestamp_orders += int(same_timestamp)
        update_time = (base_time + timedelta(hours=3)).isoformat().replace("+00:00", "Z")
        recorded_time = update_time
        if late:
            recorded_time = (
                base_time + timedelta(hours=3 + int(change_rng.integers(1, 73)))
            ).isoformat().replace("+00:00", "Z")
        if same_timestamp:
            change_seq += 1
            rows["order_changes"].append(
                (str(change_seq), order_id, "U", "processing", "false", update_time, update_time)
            )
        change_seq += 1
        rows["order_changes"].append(
            (str(change_seq), order_id, "U", status, str(soft).lower(), update_time, recorded_time)
        )

    draft_count = max(1, round(order_count * 0.001)) if order_count else 0
    draft_rng = table_rng(seed, "order_changes_shuffle", month_index)
    draft_dates = sample_dates(draft_rng, month_start, month_end, draft_count)
    for draft_index, draft_day in enumerate(draft_dates, start=1):
        draft_id = f"DRAFT-O{order_offset + draft_index:010d}"
        created_at = _timestamp(draft_day, 10)
        deleted_at = _timestamp(draft_day, 11)
        change_seq += 1
        rows["order_changes"].append(
            (str(change_seq), draft_id, "I", "draft", "false", created_at, created_at)
        )
        change_seq += 1
        rows["order_changes"].append(
            (str(change_seq), draft_id, "D", "draft", "true", deleted_at, deleted_at)
        )
    moved_rows = introduce_out_of_order_rows(rows["order_changes"], period=200)

    days = (month_end - month_start).days + 1
    inventory_rng = table_rng(seed, "inventory", month_index)
    inventory_quantities = inventory_rng.integers(0, 501, size=days * spec.products)
    for day_offset in range(days):
        snapshot_day = month_start + timedelta(days=day_offset)
        base = day_offset * spec.products
        rows["inventory"].extend(
            (snapshot_day.isoformat(), product_id, str(int(inventory_quantities[base + index])), "25")
            for index, product_id in enumerate(static.product_ids)
        )

    weather_rng = table_rng(seed, "weather_daily", month_index)
    rain_values = np.asarray([0, 0, 0, 0, 0, 1, 2, 5, 10, 25], dtype=np.int64)
    for day_offset in range(days):
        observation_day = month_start + timedelta(days=day_offset)
        rains = weather_rng.choice(rain_values, size=len(PROVINCES))
        temperatures = weather_rng.integers(24, 39, size=len(PROVINCES))
        rows["weather_daily"].extend(
            (province_id, observation_day.isoformat(), str(int(rains[index])),
             str(int(temperatures[index])), "synthetic")
            for index, (province_id, _, _) in enumerate(PROVINCES)
        )

    rows["customer_changes"] = list(static.customer_changes_by_month.get(month_key(month_start), []))
    rows["customer_segments"] = list(static.customer_segments_by_month.get(month_key(month_start), []))
    rows["promotions"] = list(static.promotions_by_month.get(month_key(month_start), []))
    counts = {
        "payment_retry_orders": payment_retry_orders,
        "partial_shipment_orders": partial_shipment_orders,
        "soft_deletes": soft_deletes,
        "late_order_updates": late_order_updates,
        "same_timestamp_orders": same_timestamp_orders,
        "hard_deletes": draft_count,
        "out_of_order_order_change_rows": moved_rows,
        "returns": returns_count,
        "order_promotions": order_promo_count,
    }
    return rows, change_seq, counts
