"""SQL templates and bounded query plans for the M6.2 BigQuery study."""

from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
SQL_ROOT = REPOSITORY_ROOT / "docs" / "perf" / "sql"

TABLES: dict[str, str] = {
    "unpartitioned": "fct_order_line_unpartitioned",
    "partitioned": "fct_order_line_part",
    "partitioned_clustered": "fct_order_line_part_clust",
}

FACT_COLUMNS: tuple[str, ...] = (
    "order_item_id",
    "order_id",
    "order_date_key",
    "order_date",
    "customer_key",
    "product_key",
    "province_key",
    "junk_flags_key",
    "customer_id",
    "product_id",
    "province_id",
    "order_status",
    "is_deleted",
    "quantity",
    "unit_price",
    "discount_pct",
    "gross_item_value",
    "discount_amount",
    "net_order_value",
    "fulfilled_sales_proxy",
    "fulfilled_cogs_proxy",
    "gross_margin_proxy",
)


@dataclass(frozen=True)
class QuerySpec:
    name: str
    description: str
    sql_file: str
    parameters: tuple[tuple[str, str, Any], ...]


def validate_project_id(project_id: str) -> str:
    """Reject SQL metacharacters before inserting the configured project identifier."""
    if not re.fullmatch(r"[a-z][a-z0-9-]{4,62}[a-z0-9]", project_id):
        raise ValueError("project id is not a valid Google Cloud project identifier")
    return project_id


def render_sql_template(
    sql_file: str,
    *,
    project_id: str,
    table_name: str | None = None,
) -> str:
    """Render the public SQL template with a runtime-only project id and fixed table name."""
    validate_project_id(project_id)
    if table_name is not None and table_name not in TABLES.values():
        raise ValueError(f"table is outside the M6.2 variant allowlist: {table_name}")
    path = SQL_ROOT / sql_file
    sql = path.read_text(encoding="utf-8")
    sql = sql.replace("@@PROJECT_ID@@", project_id)
    if table_name is not None:
        sql = sql.replace("@@TABLE@@", table_name)
    if "@@PROJECT_ID@@" in sql or "@@TABLE@@" in sql:
        raise ValueError(f"unresolved SQL template token in {sql_file}")
    if re.search(r"\bSELECT\s+\*", sql, flags=re.IGNORECASE):
        raise ValueError(f"unprojected SELECT * is forbidden in {sql_file}")
    return sql


def build_ctas_sql(project_id: str, variant: str) -> tuple[str, str]:
    """Return (destination table name, CTAS statement) for one allowed variant."""
    if variant not in TABLES:
        raise ValueError(f"unknown M6.2 table variant: {variant}")
    sql_file = {
        "unpartitioned": "m6_2_ctas_unpartitioned.sql",
        "partitioned": "m6_2_ctas_partitioned.sql",
        "partitioned_clustered": "m6_2_ctas_partitioned_clustered.sql",
    }[variant]
    table_name = TABLES[variant]
    return table_name, render_sql_template(
        sql_file, project_id=project_id, table_name=table_name
    )


def build_sample_sql(project_id: str) -> str:
    return render_sql_template("m6_2_sample_point_lookup.sql", project_id=project_id)


def build_query_specs(
    project_id: str,
    table_name: str,
    sample: dict[str, Any],
) -> tuple[QuerySpec, ...]:
    if table_name not in TABLES.values():
        raise ValueError(f"table is outside the M6.2 variant allowlist: {table_name}")
    sample_date = sample["order_date"]
    if hasattr(sample_date, "isoformat"):
        sample_date = sample_date.isoformat()
    return (
        QuerySpec(
            "q1_point_lookup",
            "Point lookup by exact item id inside its date partition and product cluster key.",
            "m6_2_q1_point_lookup.sql",
            (
                ("order_date", "DATE", str(sample_date)),
                ("product_id", "STRING", str(sample["product_id"])),
                ("order_item_id", "STRING", str(sample["order_item_id"])),
            ),
        ),
        QuerySpec(
            "q2_date_range",
            "Seven-day date-range scan aggregated by province.",
            "m6_2_q2_date_range.sql",
            (
                ("start_date", "DATE", "2025-11-10"),
                ("end_date", "DATE", "2025-11-16"),
            ),
        ),
        QuerySpec(
            "q3_cluster_filter",
            "Ninety-day product-id filter with a date partition bound.",
            "m6_2_q3_cluster_filter.sql",
            (
                ("start_date", "DATE", "2025-10-01"),
                ("end_date", "DATE", "2025-12-29"),
                ("product_id", "STRING", "P002500"),
            ),
        ),
        QuerySpec(
            "q4_monthly_aggregate",
            "Thirty-day monthly/status aggregate.",
            "m6_2_q4_monthly_aggregate.sql",
            (
                ("start_date", "DATE", "2025-11-01"),
                ("end_date", "DATE", "2025-11-30"),
            ),
        ),
        QuerySpec(
            "q5_dimension_join",
            "Fourteen-day fact slice joined to product and customer dimensions by surrogate key.",
            "m6_2_q5_dimension_join.sql",
            (
                ("start_date", "DATE", "2025-12-01"),
                ("end_date", "DATE", "2025-12-14"),
            ),
        ),
    )


def render_query_spec(project_id: str, table_name: str, spec: QuerySpec) -> str:
    return render_sql_template(
        spec.sql_file,
        project_id=project_id,
        table_name=table_name,
    )
