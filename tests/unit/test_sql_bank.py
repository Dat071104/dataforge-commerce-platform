from __future__ import annotations

import os
from datetime import date
from pathlib import Path

import pytest
from test_normalization_sql import isolated_database

pytestmark = pytest.mark.skipif(os.environ.get("RUN_POSTGRES_TESTS") != "1", reason="set RUN_POSTGRES_TESTS=1 for isolated v2 SQL bank")
ROOT = Path(__file__).resolve().parents[2]


def test_sql_bank_executes_and_five_answers_match_independent_csv_pandas(tmp_path):
    import pandas as pd
    import psycopg

    from dataforge.generator_v2 import ProfileSpec, generate_dataset
    from dataforge.settings import database_url
    from scripts.m2_load_postgres import load

    output = tmp_path / "commerce"
    spec = ProfileSpec(name="test-scale", orders=2000, customers=250, products=50,
                       sellers=8, start_date=date(2024, 10, 1), end_date=date(2024, 12, 31))
    generate_dataset("test-scale", seed=42, output=output, spec=spec)
    with isolated_database() as (name, dsn):
        load(output, name, base_dsn=database_url())
        results = {}
        with psycopg.connect(dsn, autocommit=True) as connection:
            files = sorted((ROOT / "sql/learning/sql_bank").glob("q*.sql"))
            assert len(files) == 20
            for path in files:
                rows = connection.execute(path.read_text(encoding="utf-8")).fetchall()
                assert rows, path.name
                results[path.stem] = rows

        def read(table):
            return pd.concat([pd.read_csv(p) for p in sorted((output / table).glob("*.csv"))], ignore_index=True).drop_duplicates()

        orders, customers, items = read("orders"), read("customers"), read("order_items")
        # Q01: independent merge, exact customer segment at snapshot (not SCD2).
        joined = orders.merge(customers[["customer_id", "segment"]], on="customer_id").sort_values("order_id")
        assert results["q01"] == list(joined[["order_id", "segment"]].itertuples(index=False, name=None))
        # Q02: independent status aggregation.
        assert results["q02"] == [(str(k), int(v)) for k, v in orders.groupby("status").size().sort_index().items()]
        # Q03: anti-membership count including zero.
        assert results["q03"] == [(int((~customers.customer_id.isin(orders.customer_id)).sum()),)]
        # Q04: date bounds parsed separately from CSV.
        dates = pd.to_datetime(orders.order_date)
        assert results["q04"] == [(dates.min().date(), dates.max().date())]
        # Q06: independent product cardinality after CSV deduplication.
        assert results["q06"] == [(items.product_id.nunique(),)]