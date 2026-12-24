from __future__ import annotations

import os
from contextlib import contextmanager
from pathlib import Path
from uuid import uuid4

import pytest

pytestmark = pytest.mark.skipif(os.environ.get("RUN_POSTGRES_TESTS") != "1", reason="set RUN_POSTGRES_TESTS=1 for isolated normalization assertions")
ROOT = Path(__file__).resolve().parents[2]


@contextmanager
def isolated_database():
    import psycopg
    from psycopg import sql
    from psycopg.conninfo import make_conninfo

    from dataforge.settings import database_url

    name = f"m2_learning_{uuid4().hex[:12]}"
    admin = make_conninfo(database_url(), dbname="postgres")
    with psycopg.connect(admin, autocommit=True) as connection:
        connection.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
    try:
        yield name, make_conninfo(database_url(), dbname=name)
    finally:
        with psycopg.connect(admin, autocommit=True) as connection:
            connection.execute(sql.SQL("DROP DATABASE {}").format(sql.Identifier(name)))


def test_normalization_assertions_and_lossless_star():
    import psycopg

    with isolated_database() as (_, dsn):
        with psycopg.connect(dsn, autocommit=True) as connection:
            files = sorted((ROOT / "sql/learning/normalization").glob("*.sql"))
            assert len(files) == 5
            for path in files:
                connection.execute(path.read_text(encoding="utf-8"))
            assert connection.execute("SELECT count(*) FROM norm_lab.fact_line").fetchone() == (24,)