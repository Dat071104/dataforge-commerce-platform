#!/usr/bin/env python3
"""Deterministic operational workload generator for the lakehouse CDC Postgres source."""

from __future__ import annotations

import argparse
import json
import os
import random
import sys
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

import psycopg

REPO_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_ENV_FILE = REPO_ROOT / "deploy" / "lakehouse" / ".env"

# Segments strictly match the dim_customer accepted values contract.
CUSTOMER_SEGMENTS = ("Regular", "VIP", "Premium")
PROVINCE_IDS = tuple(f"province-{index:02d}" for index in range(1, 9))
ORDER_STATUSES = ("created", "paid", "packed", "shipped", "delivered")
SIGNUP_BASE_DATE = date(2025, 1, 1)


def _read_env_file(path: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    if not path.is_file():
        return values
    for line in path.read_text(encoding="utf-8").splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#") or "=" not in stripped:
            continue
        key, value = stripped.split("=", 1)
        values[key.strip()] = value.strip().strip('"').strip("'")
    return values


def _resolve_db_password(env_file: Path) -> str:
    password = os.environ.get("DATAFORGE_LAKEHOUSE_DB_PASSWORD") or os.environ.get(
        "POSTGRES_PASSWORD"
    )
    if password:
        return password
    values = _read_env_file(env_file)
    password = values.get("DATAFORGE_LAKEHOUSE_DB_PASSWORD") or values.get("POSTGRES_PASSWORD")
    if not password:
        raise RuntimeError(
            "Database password not found in DATAFORGE_LAKEHOUSE_DB_PASSWORD, POSTGRES_PASSWORD, "
            f"or {env_file}"
        )
    return password


def generate_load(
    *,
    seed: int,
    orders_count: int,
    customers_count: int,
    order_prefix: str,
    customer_prefix: str,
    host: str,
    port: int,
    user: str,
    password: str,
    dbname: str,
) -> dict[str, Any]:
    """Apply deterministic inserts, updates, and deletes to Postgres operational tables."""
    if orders_count < 0 or customers_count < 0:
        raise ValueError("orders and customers counts must be non-negative")

    rng = random.Random(seed)
    inserted_customers: list[str] = []
    updated_customers: list[str] = []
    inserted_orders: list[str] = []
    updated_orders: list[str] = []
    deleted_orders: list[str] = []
    surviving_orders: list[str] = []

    with psycopg.connect(
        host=host,
        port=port,
        user=user,
        password=password,
        dbname=dbname,
        connect_timeout=10,
        application_name="dataforge_lakehouse_load_generator",
    ) as connection:
        with connection.cursor() as cursor:
            # 1. Insert customers with signup_date strictly before 2026 event dates.
            for idx in range(1, customers_count + 1):
                customer_id = f"{customer_prefix}-{seed}-{idx:05d}"
                segment = rng.choice(CUSTOMER_SEGMENTS)
                province_id = rng.choice(PROVINCE_IDS)
                signup_date = SIGNUP_BASE_DATE + timedelta(days=rng.randint(0, 300))
                cursor.execute(
                    """
                    INSERT INTO dataforge_operational.customers
                        (customer_id, segment, province_id, signup_date)
                    VALUES (%s, %s, %s, %s)
                    ON CONFLICT (customer_id) DO UPDATE
                    SET segment = EXCLUDED.segment,
                        province_id = EXCLUDED.province_id
                    """,
                    (customer_id, segment, province_id, signup_date),
                )
                inserted_customers.append(customer_id)
            connection.commit()

            # Apply deterministic segment/province updates on ~30% of inserted customers.
            for customer_id in inserted_customers:
                if rng.random() < 0.30:
                    new_segment = rng.choice(CUSTOMER_SEGMENTS)
                    new_province = rng.choice(PROVINCE_IDS)
                    cursor.execute(
                        """
                        UPDATE dataforge_operational.customers
                        SET segment = %s,
                            province_id = %s
                        WHERE customer_id = %s
                        """,
                        (new_segment, new_province, customer_id),
                    )
                    updated_customers.append(customer_id)
            if updated_customers:
                connection.commit()

            customer_pool = inserted_customers or [
                "lakehouse-customer-seed-001",
                "lakehouse-customer-seed-002",
            ]

            # 2. Apply ~70% insert / ~20% update / ~10% delete order mix.
            order_seq = 0
            for step in range(orders_count):
                roll = rng.random()
                if not surviving_orders or roll < 0.70 or step == 0:
                    order_seq += 1
                    order_id = f"{order_prefix}-{seed}-{order_seq:06d}"
                    customer_id = rng.choice(customer_pool)
                    order_date = date.today() - timedelta(days=rng.randint(0, 6))
                    province_id = rng.choice(PROVINCE_IDS)
                    status = rng.choice(ORDER_STATUSES[:3])
                    amount = Decimal(rng.randint(5000, 250000)) / Decimal("100")
                    cursor.execute(
                        """
                        INSERT INTO dataforge_operational.orders
                            (order_id, customer_id, order_date, province_id,
                             status, order_net_amount, event_time)
                        VALUES (%s, %s, %s, %s, %s, %s, clock_timestamp())
                        ON CONFLICT (order_id) DO UPDATE
                        SET status = EXCLUDED.status,
                            order_net_amount = EXCLUDED.order_net_amount,
                            event_time = clock_timestamp()
                        """,
                        (order_id, customer_id, order_date, province_id, status, amount),
                    )
                    inserted_orders.append(order_id)
                    surviving_orders.append(order_id)
                elif roll < 0.90:
                    target_order = rng.choice(surviving_orders)
                    new_status = rng.choice(ORDER_STATUSES[1:])
                    new_amount = Decimal(rng.randint(5000, 300000)) / Decimal("100")
                    cursor.execute(
                        """
                        UPDATE dataforge_operational.orders
                        SET status = %s,
                            order_net_amount = %s,
                            event_time = clock_timestamp()
                        WHERE order_id = %s
                        """,
                        (new_status, new_amount, target_order),
                    )
                    updated_orders.append(target_order)
                else:
                    target_order = surviving_orders.pop(rng.randrange(len(surviving_orders)))
                    cursor.execute(
                        "DELETE FROM dataforge_operational.orders WHERE order_id = %s",
                        (target_order,),
                    )
                    deleted_orders.append(target_order)
            connection.commit()

            cursor.execute("SELECT MAX(event_time) FROM dataforge_operational.orders")
            max_event_row = cursor.fetchone()
            max_event_time = (
                max_event_row[0].isoformat()
                if max_event_row is not None and max_event_row[0] is not None
                else None
            )

    return {
        "seed": seed,
        "order_prefix": order_prefix,
        "customer_prefix": customer_prefix,
        "orders_operations": orders_count,
        "inserted_orders": len(inserted_orders),
        "updated_orders": len(updated_orders),
        "deleted_orders": len(deleted_orders),
        "surviving_orders_count": len(surviving_orders),
        "sample_order_id": surviving_orders[0] if surviving_orders else None,
        "inserted_customers": len(inserted_customers),
        "updated_customers": len(updated_customers),
        "max_event_time": max_event_time,
    }


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seed", type=int, required=True)
    parser.add_argument("--orders", type=int, default=50)
    parser.add_argument("--customers", type=int, default=10)
    parser.add_argument("--order-prefix", default="lakehouse-load")
    parser.add_argument("--customer-prefix", default="lakehouse-customer")
    parser.add_argument(
        "--host",
        default=os.environ.get("DATAFORGE_LAKEHOUSE_PG_HOST", "127.0.0.1"),
    )
    parser.add_argument(
        "--port",
        type=int,
        default=int(os.environ.get("DATAFORGE_LAKEHOUSE_PG_PORT", "55433")),
    )
    parser.add_argument(
        "--user",
        default=os.environ.get("POSTGRES_USER", "dataforge_lakehouse"),
    )
    parser.add_argument(
        "--dbname",
        default=os.environ.get("POSTGRES_DB", "dataforge_operational"),
    )
    parser.add_argument("--env-file", type=Path, default=DEFAULT_ENV_FILE)
    parser.add_argument("--receipt", type=Path, default=None)
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    try:
        password = _resolve_db_password(args.env_file)
        summary = generate_load(
            seed=args.seed,
            orders_count=args.orders,
            customers_count=args.customers,
            order_prefix=args.order_prefix,
            customer_prefix=args.customer_prefix,
            host=args.host,
            port=args.port,
            user=args.user,
            password=password,
            dbname=args.dbname,
        )
    except Exception as exc:
        print(f"load generation failed: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1

    if args.receipt is not None:
        args.receipt.parent.mkdir(parents=True, exist_ok=True)
        args.receipt.write_text(
            json.dumps(summary, sort_keys=True, indent=2) + "\n",
            encoding="utf-8",
        )
    print(json.dumps(summary, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
