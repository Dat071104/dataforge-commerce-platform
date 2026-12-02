from __future__ import annotations

import os
from contextlib import contextmanager
from datetime import date
from pathlib import Path
from typing import Iterator
from uuid import uuid4

import pytest

pytestmark = pytest.mark.skipif(
    os.environ.get("RUN_POSTGRES_TESTS") != "1",
    reason="set RUN_POSTGRES_TESTS=1 for the isolated M2 generator loader test",
)


@contextmanager
def _temporary_database(base_dsn: str) -> Iterator[str]:
    import psycopg
    from psycopg.conninfo import make_conninfo

    name = f"m2_loader_test_{uuid4().hex[:12]}"
    admin_dsn = make_conninfo(base_dsn, dbname="postgres", connect_timeout=5)
    try:
        yield name
    finally:
        from psycopg import sql

        with psycopg.connect(admin_dsn, autocommit=True) as connection:
            with connection.cursor() as cursor:
                cursor.execute(sql.SQL("DROP DATABASE IF EXISTS {}").format(sql.Identifier(name)))


def test_m2_loader_copies_deduplicated_test_scale_to_isolated_database(tmp_path: Path) -> None:
    from dataforge.generator_v2 import ProfileSpec, generate_dataset
    from dataforge.settings import database_url
    from scripts.m2_load_postgres import load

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
    with _temporary_database(database_url()) as database:
        summary = load(output, database, base_dsn=database_url())

        assert summary["created_database"] is True
        assert summary["manifest_sha256"] == manifest["manifest_sha256"]
        assert summary["tables"]["orders"]["rows"] == 2_000
        assert summary["tables"]["orders"]["removed_duplicates"] == (
            manifest["tables"]["orders"]["duplicate_rows"]
        )
        assert summary["tables"]["order_items"]["removed_duplicates"] == (
            manifest["tables"]["order_items"]["duplicate_rows"]
        )
        assert summary["tables"]["shipment_items"]["rows"] > 0
