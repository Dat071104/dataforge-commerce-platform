"""Deterministic, month-chunked synthetic commerce profiles."""

from __future__ import annotations

import json
from datetime import date
from pathlib import Path
from typing import Any, cast

from .calendar import allocate_monthly_counts, month_key
from .commerce import PROVINCES, build_static_data, generate_month, table_rng
from .manifest import (
    MANIFEST_NAME,
    build_manifest,
    file_record,
    verify_existing_output,
    write_manifest,
)
from .profiles import PROFILES, ProfileSpec
from .schema import COMMERCE_TABLES, STATIC_TABLES, TABLE_COLUMNS


def _write_csv(root: Path, table: str, rows: list[tuple[str, ...]], part: str) -> Path:
    import polars as pl

    path = root / table / f"part-{part}.csv"
    path.parent.mkdir(parents=True, exist_ok=True)
    frame = pl.DataFrame(rows, schema=list(TABLE_COLUMNS[table]), orient="row")
    frame.write_csv(path)
    return path


def _write_operations(root: Path, operations: list[dict[str, object]]) -> Path:
    import polars as pl

    path = root / "operations.jsonl"
    path.parent.mkdir(parents=True, exist_ok=True)
    scalar_columns = {
        key: [event[key] for event in operations]
        for key in (
            "source_table", "business_key", "operation", "source_updated_at",
            "business_event_at", "change_id",
        )
    }
    frame = pl.DataFrame(scalar_columns)
    if frame.height != len(operations):
        raise ValueError("Polars daily operation row count changed")
    with path.open("w", encoding="utf-8", newline="\n") as stream:
        for event in operations:
            stream.write(json.dumps(event, ensure_ascii=False, separators=(",", ":")))
            stream.write("\n")
    return path


def _default_spec(profile: str) -> ProfileSpec:
    try:
        return PROFILES[profile]
    except KeyError as exc:
        raise ValueError(f"unknown profile {profile!r}; expected medium, large, or daily") from exc


def _validate_daily(operations: list[dict[str, object]]) -> dict[str, int]:
    from .incremental_contract import prepare_event

    hashes: dict[str, str] = {}
    duplicate_resends = 0
    for event in operations:
        _, _, _, _, event_sha, change_id = prepare_event(event)
        prior = hashes.get(change_id)
        if prior is not None:
            if prior != event_sha:
                raise ValueError(f"daily resend changed content for {change_id}")
            duplicate_resends += 1
        else:
            hashes[change_id] = event_sha
    return {"validated_events": len(operations), "duplicate_resends": duplicate_resends}


def generate_dataset(
    profile: str,
    *,
    seed: int,
    output: Path,
    domain: str = "commerce",
    business_date: date | None = None,
    spec: ProfileSpec | None = None,
) -> dict[str, Any]:
    """Generate a named or test-scale profile into a create-only directory."""
    if domain == "hr":
        from .hr import raise_not_implemented

        raise_not_implemented()
    if domain != "commerce":
        raise ValueError("domain must be commerce or hr")
    if profile == "small":
        raise ValueError("small is frozen on the legacy pure-Python generator path")
    active_spec = spec or _default_spec(profile)
    if profile != active_spec.name:
        raise ValueError("profile name must match the supplied ProfileSpec")
    if profile == "daily" and business_date is None:
        raise ValueError("daily profile requires business_date")
    if profile != "daily" and business_date is not None:
        raise ValueError("business_date is supported only by the daily profile")
    spec_document = active_spec.as_dict()
    if business_date is not None:
        spec_document["business_date"] = business_date.isoformat()
    if verify_existing_output(
        output, profile=profile, domain=domain, seed=seed, spec=spec_document
    ):
        result = cast(
            dict[str, Any],
            json.loads((output / MANIFEST_NAME).read_text(encoding="utf-8")),
        )
        result["noop"] = True
        return result
    output.mkdir(parents=True, exist_ok=True)
    if any(output.iterdir()):
        raise FileExistsError("output directory is not empty; refusing to generate into it")

    files: list[dict[str, object]] = []
    table_rows: dict[str, int] = {}
    duplicate_rows: dict[str, int] = {}
    anomaly_counts: dict[str, int] = {}
    metrics: dict[str, object] = {}

    if profile == "daily":
        if business_date is None:
            raise ValueError("daily profile requires business_date")
        from .daily import build_daily_operations

        operations, duplicate_count, daily_counts = build_daily_operations(
            seed, business_date, active_spec
        )
        validation_counts = _validate_daily(operations)
        output_path = _write_operations(output, operations)
        file_info = file_record(output, output_path, len(operations))
        files.append(file_info)
        table_rows["operations"] = len(operations) - duplicate_count
        duplicate_rows["operations"] = duplicate_count
        anomaly_counts.update({
            "duplicate_daily_resends": duplicate_count,
            "daily_same_change_id_resends": validation_counts["duplicate_resends"],
        })
        metrics.update(daily_counts)
    else:
        static = build_static_data(active_spec, seed)
        for table in sorted(STATIC_TABLES):
            part_path = _write_csv(output, table, static.rows[table], "0000")
            files.append(file_record(output, part_path, len(static.rows[table])))
            table_rows[table] = len(static.rows[table])
        for table, monthly_rows in (
            ("customer_changes", static.customer_changes_by_month),
            ("customer_segments", static.customer_segments_by_month),
            ("promotions", static.promotions_by_month),
        ):
            for part, part_rows in sorted(monthly_rows.items()):
                part_path = _write_csv(output, table, part_rows, part)
                files.append(file_record(output, part_path, len(part_rows)))
                table_rows[table] = table_rows.get(table, 0) + len(part_rows)

        month_specs = allocate_monthly_counts(
            active_spec.orders, active_spec.start_date, active_spec.end_date
        )
        order_offset = 0
        change_seq = 0
        for month_start, month_end, order_count in month_specs:
            month_rows, change_seq, month_anomalies = generate_month(
                spec=active_spec,
                static=static,
                seed=seed,
                month_start=month_start,
                month_end=month_end,
                order_count=order_count,
                order_offset=order_offset,
                change_seq=change_seq,
            )
            order_offset += order_count
            month_index = month_start.year * 12 + month_start.month
            for table, part_rows in month_rows.items():
                if table in STATIC_TABLES or table in {
                    "customer_changes", "customer_segments", "promotions"
                }:
                    continue
                physical_rows = list(part_rows)
                duplicate_count = 0
                if table in {"orders", "order_items", "payments"}:
                    from .anomalies import add_exact_duplicates

                    physical_rows, duplicate_count = add_exact_duplicates(
                        physical_rows,
                        active_spec.duplicate_rate,
                        table_rng(seed, f"{table}_duplicates", month_index),
                    )
                if not physical_rows and table not in table_rows:
                    continue
                part_path = _write_csv(output, table, physical_rows, month_key(month_start))
                files.append(file_record(output, part_path, len(physical_rows)))
                table_rows[table] = table_rows.get(table, 0) + len(part_rows)
                duplicate_rows[table] = duplicate_rows.get(table, 0) + duplicate_count
            for key, value in month_anomalies.items():
                anomaly_counts[key] = anomaly_counts.get(key, 0) + value
            for index, (province_id, _, _) in enumerate(PROVINCES):
                key = f"orders_by_province_{province_id}"
                province_rows = sum(1 for row in month_rows["orders"] if row[3] == province_id)
                anomaly_counts[key] = anomaly_counts.get(key, 0) + province_rows
            item_count = len(month_rows["order_items"])
            hot_count = sum(
                1 for row in month_rows["order_items"]
                if row[2] in static.hot_product_ids
            )
            metrics["order_item_lines"] = cast(int, metrics.get("order_item_lines", 0)) + item_count
            metrics["hot_seller_item_lines"] = (
                cast(int, metrics.get("hot_seller_item_lines", 0)) + hot_count
            )
        anomaly_counts["late_customer_changes"] = static.late_customer_changes
        anomaly_counts["duplicate_orders"] = duplicate_rows.get("orders", 0)
        anomaly_counts["duplicate_order_items"] = duplicate_rows.get("order_items", 0)
        anomaly_counts["duplicate_payments"] = duplicate_rows.get("payments", 0)
        for table in COMMERCE_TABLES:
            table_rows.setdefault(table, 0)
        order_item_lines = cast(int, metrics.get("order_item_lines", 0))
        metrics["hot_seller_item_share"] = (
            round(cast(int, metrics.get("hot_seller_item_lines", 0)) / order_item_lines, 6)
            if order_item_lines
            else 0.0
        )

    manifest = build_manifest(
        root=output,
        profile=profile,
        domain=domain,
        seed=seed,
        spec=spec_document,
        files=files,
        table_rows=table_rows,
        duplicate_rows=duplicate_rows,
        anomaly_counts=anomaly_counts,
        metrics=metrics,
    )
    if profile != "daily":
        from .contracts import validate_output

        validate_output(output)
    write_manifest(output, manifest)
    manifest["noop"] = False
    return manifest


__all__ = ["PROFILES", "ProfileSpec", "generate_dataset"]
