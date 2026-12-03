from __future__ import annotations

from pathlib import Path

from scripts.m2_pg_scale import _query_sql

ROOT = Path(__file__).resolve().parents[2]
M2_SQL = ROOT / "sql" / "performance" / "m2"


def test_each_variant_sql_names_query_predicate_and_expected_plan_change() -> None:
    for path in sorted(M2_SQL.glob("*.sql")):
        header = "\n".join(path.read_text(encoding="utf-8").splitlines()[:5])
        assert "Target quer" in header
        assert "Predicate:" in header
        assert "Expected plan change:" in header


def test_partition_design_has_twenty_four_months_and_default_partition() -> None:
    sql = (M2_SQL / "04_partition_fct_order_item.sql").read_text(encoding="utf-8")
    assert sql.count("PARTITION OF dw.fct_order_item_m2_v4 FOR VALUES") == 24
    assert "PARTITION OF dw.fct_order_item_m2_v4 DEFAULT" in sql


def test_q10_source_analysis_is_unwrapped_for_common_explain_runner() -> None:
    query = _query_sql(ROOT / "sql" / "analysis" / "q10_explain_performance.sql")
    assert "EXPLAIN" not in query.upper()
    assert "FROM dw.fct_order_item" in query


def test_partition_copy_keeps_id_leading_primary_key_with_explicit_limitation() -> None:
    sql = (M2_SQL / "04_partition_fct_order_item.sql").read_text(encoding="utf-8")
    assert "PRIMARY KEY (order_item_id, order_date_key)" in sql
    assert "weaker than the original ID-only PK" in sql
