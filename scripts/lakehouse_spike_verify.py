#!/usr/bin/env python3
"""Verify BigLake Delta external tables against Spark receipts with bounded BigQuery scans."""

from __future__ import annotations

import argparse
import json
import re
import sys
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from google.cloud import bigquery

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT / "src") not in sys.path:
    sys.path.insert(0, str(ROOT / "src"))

from dataforge.lakehouse.config import LakehouseConfig, LakehouseConfigError  # noqa: E402

MAX_BYTES_BILLED = 1073741824
PRUNING_THRESHOLD_RATIO = 0.10
SINGLE_PARTITION_DATE = "2026-01-15"
DDL_TOKEN_RE = re.compile(r"\$\{([A-Z_]+)\}")

EXPECTED_ORDERS_TYPES: dict[str, str] = {
    "order_id": "STRING",
    "customer_id": "STRING",
    "order_date": "DATE",
    "province_id": "STRING",
    "status": "STRING",
    "quantity": "INT64",
    "net_amount_vnd": "INT64",
    "is_deleted": "BOOL",
    "change_seq": "INT64",
    "source_updated_at": "TIMESTAMP",
}
EXPECTED_TYPE_PROBE_TYPES: dict[str, str] = {
    "customer_id": "STRING",
    "valid_from_ms": "INT64",
    "valid_to_ms": "INT64",
    "order_date_days": "INT64",
    "is_current": "BOOL",
    "segment": "STRING",
}


def _json_default(value: Any) -> str:
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    return str(value)


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _ms_to_iso(epoch_ms: int) -> str:
    return datetime.fromtimestamp(epoch_ms / 1000, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _epoch_days_to_iso(epoch_days: int) -> str:
    return (date(1970, 1, 1) + timedelta(days=epoch_days)).isoformat()


def render_ddl_statements(template: str, config: LakehouseConfig) -> list[str]:
    """Render the DDL template with private runtime values and split it into statements."""
    values = {
        "PROJECT_ID": config.project_id,
        "BUCKET": config.bucket,
        "REGION": config.region,
        "CONNECTION_ID": config.biglake_connection,
    }
    found = set(DDL_TOKEN_RE.findall(template))
    unknown = found - set(values)
    missing = set(values) - found
    if unknown:
        raise ValueError(f"Unknown DDL placeholders: {sorted(unknown)}")
    if missing:
        raise ValueError(f"DDL template missing required placeholders: {sorted(missing)}")
    kept_lines = [line for line in template.splitlines() if not line.strip().startswith("--")]
    rendered = "\n".join(kept_lines)
    for key, value in values.items():
        rendered = rendered.replace("${" + key + "}", value)
    statements = [statement.strip() for statement in rendered.split(";") if statement.strip()]
    if not statements:
        raise ValueError("DDL template rendered zero statements")
    return statements


def _run_query(
    client: bigquery.Client,
    sql: str,
    *,
    params: list[Any] | None = None,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    job_config = bigquery.QueryJobConfig(maximum_bytes_billed=MAX_BYTES_BILLED)
    if params is not None:
        job_config.query_parameters = params
    job = client.query(sql, job_config=job_config, location=client.location)
    rows = [dict(row.items()) for row in job.result()]
    stats: dict[str, Any] = {
        "job_id": job.job_id,
        "statement_type": job.statement_type,
        "total_bytes_processed": int(job.total_bytes_processed or 0),
        "total_bytes_billed": int(job.total_bytes_billed or 0),
        "slot_millis": int(job.slot_millis or 0),
        "cache_hit": bool(job.cache_hit),
        "sql": sql,
    }
    return rows, stats


def apply_external_ddl(
    client: bigquery.Client,
    config: LakehouseConfig,
    ddl_path: Path,
) -> list[dict[str, Any]]:
    template = ddl_path.read_text(encoding="utf-8")
    results: list[dict[str, Any]] = []
    for statement in render_ddl_statements(template, config):
        _, stats = _run_query(client, statement)
        results.append(stats)
    return results


def _fetch_external_schema(
    client: bigquery.Client,
    config: LakehouseConfig,
) -> dict[str, dict[str, str]]:
    sql = f"""
SELECT table_name, column_name, data_type
FROM `{config.project_id}.{config.silver_dataset}.INFORMATION_SCHEMA.COLUMNS`
WHERE table_name IN ('orders_ext', 'type_probe_ext')
ORDER BY table_name, ordinal_position
"""
    rows, _ = _run_query(client, sql)
    schema: dict[str, dict[str, str]] = {}
    for row in rows:
        table_name = str(row["table_name"])
        schema.setdefault(table_name, {})[str(row["column_name"])] = str(row["data_type"])
    return schema


def _fetch_jobs_by_project(
    client: bigquery.Client,
    config: LakehouseConfig,
    job_ids: list[str],
) -> dict[str, dict[str, Any]]:
    sql = f"""
SELECT
  job_id,
  statement_type,
  total_bytes_processed,
  total_bytes_billed,
  total_slot_ms,
  cache_hit,
  creation_time,
  start_time,
  end_time,
  error_result
FROM `region-{config.region}`.INFORMATION_SCHEMA.JOBS_BY_PROJECT
WHERE job_id IN UNNEST(@job_ids)
  AND creation_time >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 DAY)
ORDER BY creation_time
"""
    params: list[Any] = [bigquery.ArrayQueryParameter("job_ids", "STRING", list(job_ids))]
    mapped: dict[str, dict[str, Any]] = {}
    for _ in range(6):
        rows, _ = _run_query(client, sql, params=params)
        mapped = {str(row["job_id"]): row for row in rows}
        if all(job_id in mapped for job_id in job_ids):
            return mapped
        time.sleep(2)
    return mapped


def _canonical_orders_sql(table_ref: str) -> str:
    return f"""
WITH row_hashes AS (
  SELECT LOWER(TO_HEX(SHA256(CONCAT(
    order_id, '|', customer_id, '|', FORMAT_DATE('%Y-%m-%d', order_date), '|',
    province_id, '|', status, '|', CAST(quantity AS STRING), '|',
    CAST(net_amount_vnd AS STRING), '|', IF(is_deleted, 'true', 'false'), '|',
    CAST(change_seq AS STRING), '|',
    CAST(UNIX_MILLIS(source_updated_at) AS STRING)
  )))) AS row_hash
  FROM `{table_ref}`
)
SELECT
  COUNT(*) AS row_count,
  LOWER(TO_HEX(SHA256(STRING_AGG(row_hash, '' ORDER BY row_hash)))) AS canonical_sha256
FROM row_hashes
"""


def _orders_parity(
    client: bigquery.Client,
    table_ref: str,
    expected_orders: dict[str, Any],
) -> dict[str, Any]:
    rows, stats = _run_query(client, _canonical_orders_sql(table_ref))
    actual = {
        "row_count": int(rows[0]["row_count"]),
        "canonical_sha256": str(rows[0]["canonical_sha256"]).lower(),
    }
    expected = {
        "row_count": int(expected_orders["row_count"]),
        "canonical_sha256": str(expected_orders["canonical_sha256"]).lower(),
    }
    return {
        "expected": expected,
        "actual": actual,
        "pass": actual == expected,
        "job": stats,
    }


def run_pre_stage(
    client: bigquery.Client,
    config: LakehouseConfig,
    write_receipt: dict[str, Any],
    ddl_path: Path,
) -> dict[str, Any]:
    orders_expected = write_receipt["orders"]
    probe_expected = write_receipt["type_probe"]
    orders_table = config.orders_external_table
    probe_table = config.type_probe_external_table
    ddl_results = apply_external_ddl(client, config, ddl_path)

    parity = _orders_parity(client, orders_table, orders_expected)

    distribution_sql = f"""
SELECT
  FORMAT_DATE('%Y-%m-%d', order_date) AS order_date,
  COUNT(*) AS row_count,
  SUM(net_amount_vnd) AS total_net_amount_vnd
FROM `{orders_table}`
GROUP BY order_date
ORDER BY order_date
"""
    distribution_rows, distribution_stats = _run_query(client, distribution_sql)
    distribution_actual = {
        str(row["order_date"]): {
            "row_count": int(row["row_count"]),
            "total_net_amount_vnd": int(row["total_net_amount_vnd"]),
        }
        for row in distribution_rows
    }
    expected_partition_rows = {
        str(key): int(value) for key, value in orders_expected["partition_rows"].items()
    }
    distribution_counts = {
        key: value["row_count"] for key, value in distribution_actual.items()
    }
    partition_distribution_pass = distribution_counts == expected_partition_rows

    full_scan_sql = f"""
SELECT
  COUNT(*) AS row_count,
  SUM(net_amount_vnd) AS total_net_amount_vnd,
  SUM(quantity) AS total_quantity
FROM `{orders_table}`
"""
    single_scan_sql = f"""
SELECT
  COUNT(*) AS row_count,
  SUM(net_amount_vnd) AS total_net_amount_vnd,
  SUM(quantity) AS total_quantity
FROM `{orders_table}`
WHERE order_date = DATE '{SINGLE_PARTITION_DATE}'
"""
    full_rows, full_stats = _run_query(client, full_scan_sql)
    single_rows, single_stats = _run_query(client, single_scan_sql)
    jobs = _fetch_jobs_by_project(
        client,
        config,
        [str(full_stats["job_id"]), str(single_stats["job_id"])],
    )
    full_job = jobs.get(str(full_stats["job_id"]))
    single_job = jobs.get(str(single_stats["job_id"]))
    if full_job is None or single_job is None:
        raise RuntimeError("INFORMATION_SCHEMA.JOBS_BY_PROJECT did not return benchmark jobs")
    full_processed = int(full_job["total_bytes_processed"] or 0)
    single_processed = int(single_job["total_bytes_processed"] or 0)
    full_billed = int(full_job["total_bytes_billed"] or 0)
    single_billed = int(single_job["total_bytes_billed"] or 0)
    bytes_processed_ratio = (single_processed / full_processed) if full_processed > 0 else None
    bytes_billed_ratio = (single_billed / full_billed) if full_billed > 0 else None
    pruning_pass = (
        bytes_processed_ratio is not None
        and bytes_processed_ratio < PRUNING_THRESHOLD_RATIO
    )

    full_result = {
        "row_count": int(full_rows[0]["row_count"]),
        "total_net_amount_vnd": int(full_rows[0]["total_net_amount_vnd"]),
        "total_quantity": int(full_rows[0]["total_quantity"]),
    }
    expected_totals = {
        "row_count": int(orders_expected["row_count"]),
        "total_net_amount_vnd": int(orders_expected["total_net_amount_vnd"]),
        "total_quantity": int(orders_expected["total_quantity"]),
    }
    single_result = {
        "row_count": int(single_rows[0]["row_count"]),
        "total_net_amount_vnd": int(single_rows[0]["total_net_amount_vnd"]),
        "total_quantity": int(single_rows[0]["total_quantity"]),
    }
    expected_single_rows = int(expected_partition_rows[SINGLE_PARTITION_DATE])
    scan_result_parity_pass = (
        full_result == expected_totals and single_result["row_count"] == expected_single_rows
    )

    schema = _fetch_external_schema(client, config)
    orders_types = schema.get("orders_ext", {})
    probe_types = schema.get("type_probe_ext", {})
    orders_type_match = orders_types == EXPECTED_ORDERS_TYPES
    probe_type_match = probe_types == EXPECTED_TYPE_PROBE_TYPES

    probe_sql = f"""
SELECT
  COUNT(*) AS row_count,
  COUNT(valid_to_ms) AS closed_rows,
  COUNTIF(valid_to_ms IS NULL) AS open_rows,
  COUNTIF(TIMESTAMP_MILLIS(valid_from_ms) IS NOT NULL) AS from_timestamp_rows,
  COUNTIF(valid_to_ms IS NOT NULL AND TIMESTAMP_MILLIS(valid_to_ms) IS NOT NULL)
    AS to_timestamp_rows,
  FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', MIN(TIMESTAMP_MILLIS(valid_from_ms)))
    AS min_valid_from_iso,
  FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', MAX(TIMESTAMP_MILLIS(valid_to_ms)))
    AS max_valid_to_iso,
  FORMAT_DATE('%Y-%m-%d', MIN(DATE_FROM_UNIX_DATE(CAST(order_date_days AS INT64))))
    AS min_order_date_iso,
  FORMAT_DATE('%Y-%m-%d', MAX(DATE_FROM_UNIX_DATE(CAST(order_date_days AS INT64))))
    AS max_order_date_iso,
  COUNTIF(DATE_FROM_UNIX_DATE(CAST(order_date_days AS INT64)) IS NOT NULL)
    AS date_mapped_rows
FROM `{probe_table}`
"""
    probe_rows, probe_stats = _run_query(client, probe_sql)
    probe_actual = {
        str(key): (int(value) if isinstance(value, int) else str(value))
        for key, value in probe_rows[0].items()
    }
    expected_probe = {
        "row_count": int(probe_expected["row_count"]),
        "closed_rows": int(probe_expected["closed_rows"]),
        "open_rows": int(probe_expected["open_rows"]),
        "from_timestamp_rows": int(probe_expected["row_count"]),
        "to_timestamp_rows": int(probe_expected["closed_rows"]),
        "min_valid_from_iso": _ms_to_iso(int(probe_expected["min_valid_from_ms"])),
        "max_valid_to_iso": _ms_to_iso(int(probe_expected["max_valid_to_ms"])),
        "min_order_date_iso": _epoch_days_to_iso(int(probe_expected["min_order_date_days"])),
        "max_order_date_iso": _epoch_days_to_iso(int(probe_expected["max_order_date_days"])),
        "date_mapped_rows": int(probe_expected["row_count"]),
    }
    probe_values_pass = probe_actual == expected_probe
    type_mapping_pass = orders_type_match and probe_type_match and probe_values_pass

    gates = {
        "canonical_parity": bool(parity["pass"]),
        "partition_distribution": partition_distribution_pass,
        "scan_result_parity": scan_result_parity_pass,
        "partition_pruning": pruning_pass,
        "type_mapping": type_mapping_pass,
    }
    return {
        "stage": "pre",
        "ddl": {"template_name": ddl_path.name, "statements": ddl_results},
        "parity": parity,
        "partition_distribution": {
            "expected": expected_partition_rows,
            "actual_counts": distribution_counts,
            "actual": distribution_actual,
            "pass": partition_distribution_pass,
            "job": distribution_stats,
        },
        "benchmark": {
            "single_partition_date": SINGLE_PARTITION_DATE,
            "full_scan": {
                "result": full_result,
                "expected": expected_totals,
                "client_job": full_stats,
                "jobs_by_project": full_job,
            },
            "single_partition_scan": {
                "result": single_result,
                "expected_row_count": expected_single_rows,
                "client_job": single_stats,
                "jobs_by_project": single_job,
            },
            "pruning": {
                "full_bytes_processed": full_processed,
                "single_bytes_processed": single_processed,
                "bytes_processed_ratio": bytes_processed_ratio,
                "full_bytes_billed": full_billed,
                "single_bytes_billed": single_billed,
                "bytes_billed_ratio": bytes_billed_ratio,
                "threshold_ratio": PRUNING_THRESHOLD_RATIO,
                "pass": pruning_pass,
            },
        },
        "type_mapping": {
            "orders_schema": orders_types,
            "orders_schema_expected": EXPECTED_ORDERS_TYPES,
            "orders_schema_match": orders_type_match,
            "type_probe_schema": probe_types,
            "type_probe_schema_expected": EXPECTED_TYPE_PROBE_TYPES,
            "type_probe_schema_match": probe_type_match,
            "type_probe_values": probe_actual,
            "type_probe_values_expected": expected_probe,
            "type_probe_values_match": probe_values_pass,
            "job": probe_stats,
            "pass": type_mapping_pass,
        },
        "gates": gates,
        "passed": all(gates.values()),
    }


def run_post_stage(
    client: bigquery.Client,
    config: LakehouseConfig,
    write_receipt: dict[str, Any],
    evolve_receipt: dict[str, Any],
    ddl_path: Path,
) -> dict[str, Any]:
    del write_receipt
    orders_table = config.orders_external_table
    orders_expected = evolve_receipt["orders"]
    expected_total = int(orders_expected["row_count"])
    expected_non_null = int(orders_expected["loyalty_tier_non_null_rows"])

    direct_count: int | None = None
    direct_count_error: str | None = None
    direct_count_stats: dict[str, Any] | None = None
    try:
        rows, direct_count_stats = _run_query(
            client, f"SELECT COUNT(*) AS row_count FROM `{orders_table}`"
        )
        direct_count = int(rows[0]["row_count"])
    except Exception as exc:
        direct_count_error = f"{type(exc).__name__}: {exc}"

    direct_evolution: dict[str, Any] | None = None
    direct_evolution_error: str | None = None
    direct_evolution_stats: dict[str, Any] | None = None
    try:
        rows, direct_evolution_stats = _run_query(
            client,
            f"""
SELECT
  COUNT(*) AS total_rows,
  COUNTIF(loyalty_tier IS NOT NULL) AS loyalty_non_null_rows
FROM `{orders_table}`
""",
        )
        direct_evolution = {
            "total_rows": int(rows[0]["total_rows"]),
            "loyalty_non_null_rows": int(rows[0]["loyalty_non_null_rows"]),
        }
    except Exception as exc:
        direct_evolution_error = f"{type(exc).__name__}: {exc}"
    direct_visible = (
        direct_evolution is not None
        and direct_evolution["total_rows"] == expected_total
        and direct_evolution["loyalty_non_null_rows"] == expected_non_null
    )

    refresh_results = apply_external_ddl(client, config, ddl_path)
    schema_after = _fetch_external_schema(client, config)
    orders_types_after = schema_after.get("orders_ext", {})
    loyalty_column_visible = orders_types_after.get("loyalty_tier") == "STRING"
    evolution_job: dict[str, Any] | None = None
    evolution_after: dict[str, Any] = {}
    try:
        rows, evolution_job = _run_query(
            client,
            f"""
SELECT
  COUNT(*) AS total_rows,
  COUNTIF(loyalty_tier IS NOT NULL) AS loyalty_non_null_rows
FROM `{orders_table}`
""",
        )
        evolution_after = {
            "total_rows": int(rows[0]["total_rows"]),
            "loyalty_non_null_rows": int(rows[0]["loyalty_non_null_rows"]),
        }
    except Exception as exc:
        evolution_after = {"error": f"{type(exc).__name__}: {exc}"}
    evolution_refresh_pass = (
        evolution_after.get("total_rows") == expected_total
        and evolution_after.get("loyalty_non_null_rows") == expected_non_null
        and loyalty_column_visible
    )

    parity = _orders_parity(client, orders_table, orders_expected)

    distribution_sql = f"""
SELECT
  COALESCE(loyalty_tier, 'NULL') AS tier_key,
  COUNT(*) AS row_count
FROM `{orders_table}`
GROUP BY 1
ORDER BY 1
"""
    distribution_rows, distribution_stats = _run_query(client, distribution_sql)
    distribution_actual = {
        str(row["tier_key"]): int(row["row_count"]) for row in distribution_rows
    }
    expected_distribution = {
        str(key): int(value)
        for key, value in orders_expected["loyalty_tier_counts"].items()
    }
    loyalty_distribution_pass = distribution_actual == expected_distribution

    gates = {
        "evolution_visible_after_refresh": evolution_refresh_pass,
        "post_canonical_parity": bool(parity["pass"]),
        "loyalty_tier_distribution": loyalty_distribution_pass,
    }
    return {
        "stage": "post",
        "direct_query_without_refresh": {
            "row_count": direct_count,
            "row_count_error": direct_count_error,
            "row_count_job": direct_count_stats,
            "evolution": direct_evolution,
            "evolution_error": direct_evolution_error,
            "evolution_job": direct_evolution_stats,
            "evolution_visible": direct_visible,
        },
        "refresh": {
            "required": not direct_visible,
            "applied": True,
            "template_name": ddl_path.name,
            "statements": refresh_results,
            "orders_columns_after_refresh": orders_types_after,
            "loyalty_column_visible": loyalty_column_visible,
        },
        "evolution_after_refresh": {
            "result": evolution_after,
            "expected": {
                "total_rows": expected_total,
                "loyalty_non_null_rows": expected_non_null,
            },
            "job": evolution_job,
            "pass": evolution_refresh_pass,
        },
        "parity": parity,
        "loyalty_tier_distribution": {
            "expected": expected_distribution,
            "actual": distribution_actual,
            "pass": loyalty_distribution_pass,
            "job": distribution_stats,
        },
        "gates": gates,
        "passed": all(gates.values()),
    }


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--stage", choices=("pre", "post"), required=True)
    parser.add_argument("--write-receipt", type=Path, required=True)
    parser.add_argument("--evolve-receipt", type=Path, default=None)
    parser.add_argument("--ddl", type=Path, default=ROOT / "scripts" / "lakehouse_biglake_ddl.sql")
    parser.add_argument("--output", type=Path, default=None)
    return parser.parse_args()


def main() -> int:
    args = _parse_args()
    try:
        config = LakehouseConfig.from_env()
    except LakehouseConfigError as exc:
        print(f"configuration error: {exc}", file=sys.stderr)
        return 2
    write_receipt: dict[str, Any] = json.loads(args.write_receipt.read_text(encoding="utf-8"))
    client = bigquery.Client(project=config.project_id, location=config.region)
    if args.stage == "pre":
        receipt = run_pre_stage(client, config, write_receipt, args.ddl)
    else:
        if args.evolve_receipt is None:
            print("--evolve-receipt is required for --stage post", file=sys.stderr)
            return 2
        evolve_receipt: dict[str, Any] = json.loads(
            args.evolve_receipt.read_text(encoding="utf-8")
        )
        receipt = run_post_stage(client, config, write_receipt, evolve_receipt, args.ddl)
    receipt["generated_at_utc"] = _utc_now_iso()
    receipt["maximum_bytes_billed"] = MAX_BYTES_BILLED
    payload = json.dumps(receipt, indent=2, sort_keys=True, default=_json_default)
    if args.output is not None:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(payload + "\n", encoding="utf-8")
    summary = {
        "stage": receipt.get("stage"),
        "passed": receipt.get("passed"),
        "gates": receipt.get("gates"),
    }
    print(json.dumps(summary, sort_keys=True))
    return 0 if receipt.get("passed") else 1


if __name__ == "__main__":
    raise SystemExit(main())
