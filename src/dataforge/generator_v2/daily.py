"""Create deterministic one-day operations for the operational source contract."""

from __future__ import annotations

from datetime import date, datetime, time, timezone

import numpy as np

from .calendar import seasonality_multiplier
from .commerce import PROVINCES, table_rng
from .profiles import ProfileSpec


def _timestamp(day: date, hour: int) -> str:
    return datetime.combine(day, time(hour=hour), tzinfo=timezone.utc).isoformat()


def _money(value: int) -> str:
    return f"{value:.2f}"


def expected_daily_order_count(day: date, spec: ProfileSpec) -> int:
    """Return the same daily order denominator used by the deterministic generator."""
    return round(spec.orders * seasonality_multiplier(day))


def build_daily_operations(
    seed: int, day: date, spec: ProfileSpec
) -> tuple[list[dict[str, object]], int, dict[str, int]]:
    """Return JSONL-ready API arguments, deterministic re-sends, and anomaly counts."""
    order_count = expected_daily_order_count(day, spec)
    month_index = day.year * 12 + day.month
    order_rng = table_rng(seed, "orders", month_index)
    payment_rng = table_rng(seed, "payments", month_index)
    province_indices = order_rng.choice(
        len(PROVINCES), size=order_count, p=np.asarray((0.36, 0.30, 0.08, 0.052, 0.052, 0.052, 0.052, 0.052))
    )
    statuses = order_rng.choice(
        np.asarray(["delivered", "cancelled", "processing"], dtype=object),
        size=order_count,
        p=(0.86, 0.07, 0.07),
    )
    operations: list[dict[str, object]] = []
    same_timestamp_pairs = 0
    soft_deletes = 0
    successful_payments = 0
    for index in range(order_count):
        order_id = f"OD{day:%Y%m%d}-{index + 1:07d}"
        customer_id = f"CD{seed:08d}-{index + 1:07d}"
        province_id = PROVINCES[int(province_indices[index])][0]
        final_status = str(statuses[index])
        amount = int(order_rng.integers(100_000, 1_200_001))
        created_at = _timestamp(day, 9)
        order_payload = {
            "order_id": order_id,
            "customer_id": customer_id,
            "order_date": day.isoformat(),
            "province_id": province_id,
            "status": "processing",
            "order_net_amount": _money(amount),
        }
        operations.append({
            "source_table": "orders",
            "business_key": order_id,
            "operation": "I",
            "payload": order_payload,
            "source_updated_at": created_at,
            "business_event_at": created_at,
            "change_id": f"daily-{day:%Y%m%d}-{seed}-{index + 1}-I",
        })
        same_time = index == 0 or order_rng.random() < 0.005
        soft = index == 1 or (
            final_status != "delivered" and order_rng.random() < 0.003
        )
        soft_deletes += int(soft)
        if same_time:
            same_timestamp_pairs += 1
            update_time = _timestamp(day, 10)
            intermediate = dict(order_payload)
            intermediate["status"] = "processing"
            operations.append({
                "source_table": "orders",
                "business_key": order_id,
                "operation": "U",
                "payload": intermediate,
                "source_updated_at": update_time,
                "business_event_at": update_time,
                "change_id": f"daily-{day:%Y%m%d}-{seed}-{index + 1}-U1",
            })
        else:
            update_time = _timestamp(day, 10)
        final_payload = dict(order_payload)
        final_payload["status"] = "cancelled" if soft else final_status
        operations.append({
            "source_table": "orders",
            "business_key": order_id,
            "operation": "U",
            "payload": final_payload,
            "source_updated_at": update_time,
            "business_event_at": update_time,
            "change_id": f"daily-{day:%Y%m%d}-{seed}-{index + 1}-U2" if same_time else
                         f"daily-{day:%Y%m%d}-{seed}-{index + 1}-U",
        })
        if final_status == "delivered" and not soft:
            payment_id = f"PD{day:%Y%m%d}-{index + 1:07d}"
            payment_time = _timestamp(day, 11)
            operations.append({
                "source_table": "payment_events",
                "business_key": payment_id,
                "operation": "I",
                "payload": {
                    "payment_id": payment_id,
                    "order_id": order_id,
                    "payment_date": day.isoformat(),
                    "amount": _money(amount),
                    "status": "success",
                    "method": str(payment_rng.choice(["card", "COD", "wallet", "bank_transfer"])),
                },
                "source_updated_at": payment_time,
                "business_event_at": payment_time,
                "change_id": f"daily-{day:%Y%m%d}-{seed}-{index + 1}-P",
            })
            successful_payments += 1

    duplicate_count = max(1, round(len(operations) * spec.duplicate_rate)) if operations else 0
    if operations and duplicate_count:
        duplicate_rng = table_rng(seed, "order_changes_shuffle", month_index)
        duplicate_indexes = duplicate_rng.choice(len(operations), size=duplicate_count, replace=False)
        operations.extend(dict(operations[int(index)]) for index in duplicate_indexes)
    return operations, duplicate_count, {
        "orders": order_count,
        "soft_deletes": soft_deletes,
        "same_timestamp_pairs": same_timestamp_pairs,
        "successful_payment_events": successful_payments,
    }
