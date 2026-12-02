"""Load a manifested M2 commerce dataset into a new local PostgreSQL database."""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import time
from collections import defaultdict
from pathlib import Path
from typing import Any

from dataforge.generator_v2.contracts import validate_output
from dataforge.generator_v2.manifest import manifest_sha256
from dataforge.generator_v2.schema import (
    COMMERCE_TABLES,
    NULLABLE_COLUMNS,
    PRIMARY_KEYS,
    TABLE_COLUMNS,
)
from dataforge.settings import database_url

ROOT = Path(__file__).resolve().parents[1]
INIT_SQL = ROOT / "sql" / "schema" / "001_init.sql"
V2_SQL = ROOT / "sql" / "schema" / "v2" / "001_generator_v2.sql"
LOAD_ORDER = (
    "geography", "customers", "products", "sellers", "customer_segments", "orders",
    "order_items", "payments", "shipments", "returns", "inventory", "weather_daily",
    "product_sellers", "customer_changes", "promotions", "order_promotions",
    "shipment_items", "order_changes",
)
_DATABASE_NAME = re.compile(r"[a-z][a-z0-9_]{0,62}\Z")


def _psycopg() -> Any:
    import psycopg

    return psycopg


def _dsn_with_database(base_dsn: str, database: str) -> str:
    from psycopg.conninfo import make_conninfo

    return make_conninfo(base_dsn, dbname=database, connect_timeout=5)


def _ensure_database(base_dsn: str, database: str) -> bool:
    if not _DATABASE_NAME.fullmatch(database):
        raise ValueError("database name must use lowercase letters, digits, and underscores")
    if database == "dataforge":
        raise ValueError("refusing to load the protected dataforge database")
    psycopg = _psycopg()
    from psycopg import sql

    admin_dsn = _dsn_with_database(base_dsn, "postgres")
    with psycopg.connect(admin_dsn, autocommit=True) as connection:
        with connection.cursor() as cursor:
            cursor.execute("SELECT 1 FROM pg_database WHERE datname = %s", (database,))
            exists = cursor.fetchone() is not None
            if not exists:
                cursor.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(database)))
    return not exists


def _load_manifest(source: Path) -> tuple[dict[str, Any], dict[str, list[Path]]]:
    manifest_path = source / "_MANIFEST.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    if not isinstance(manifest, dict) or manifest.get("manifest_sha256") != manifest_sha256(manifest):
        raise ValueError("manifest_sha256 does not match canonical manifest content")
    if manifest.get("dataset_class") != "synthetic" or manifest.get("domain") != "commerce":
        raise ValueError("loader accepts only synthetic commerce manifests")
    if not isinstance(manifest.get("manifest_sha256"), str):
        raise ValueError("manifest_sha256 is missing")
    files = manifest.get("files")
    if not isinstance(files, list):
        raise ValueError("manifest files must be a list")
    paths: dict[str, list[Path]] = defaultdict(list)
    seen_paths: set[str] = set()
    source_root = source.resolve()
    for record in files:
        if not isinstance(record, dict) or not isinstance(record.get("path"), str):
            raise ValueError("manifest contains an invalid file record")
        relative = Path(record["path"])
        if relative.is_absolute() or not relative.parts:
            raise ValueError("manifest file paths must be relative")
        path = (source / relative).resolve()
        try:
            path.relative_to(source_root)
        except ValueError as exc:
            raise ValueError("manifest path escapes source directory") from exc
        table = relative.parts[0]
        if table not in TABLE_COLUMNS:
            raise ValueError(f"unexpected commerce table in manifest: {table}")
        if not path.is_file():
            raise FileNotFoundError(f"manifest file is missing: {relative.as_posix()}")
        relative_text = relative.as_posix()
        if relative_text in seen_paths:
            raise ValueError(f"duplicate manifest path: {relative_text}")
        seen_paths.add(relative_text)
        record_bytes = record.get("bytes")
        record_sha = record.get("sha256")
        if record_bytes != path.stat().st_size or not isinstance(record_sha, str):
            raise ValueError(f"manifest size or checksum metadata is invalid for {relative_text}")
        digest = hashlib.sha256()
        with path.open("rb") as stream:
            while chunk := stream.read(1024 * 1024):
                digest.update(chunk)
        if digest.hexdigest() != record_sha:
            raise ValueError(f"manifest checksum mismatch for {relative_text}")
        paths[table].append(path)
    missing = set(COMMERCE_TABLES) - set(paths)
    if missing:
        raise ValueError(f"manifest is missing tables: {', '.join(sorted(missing))}")
    for table_paths in paths.values():
        table_paths.sort()
    return manifest, paths


def _assert_empty_database(connection: Any) -> None:
    from psycopg import sql

    with connection.cursor() as cursor:
        for table in COMMERCE_TABLES:
            cursor.execute("SELECT to_regclass(%s)", (f"raw.{table}",))
            if cursor.fetchone()[0] is None:
                continue
            cursor.execute(
                sql.SQL("SELECT EXISTS (SELECT 1 FROM raw.{} LIMIT 1)").format(
                    sql.Identifier(table)
                )
            )
            if cursor.fetchone()[0]:
                raise ValueError(f"database raw.{table} is not empty; refusing to append a load")


def load(source: Path, database: str, base_dsn: str | None = None) -> dict[str, Any]:
    """Create the requested database if missing and COPY every manifested part."""
    source = source.resolve()
    manifest, files = _load_manifest(source)
    validate_output(source)
    expected_tables = manifest.get("tables")
    if not isinstance(expected_tables, dict):
        raise ValueError("manifest tables must be an object")
    actual_dsn = base_dsn or database_url()
    created = _ensure_database(actual_dsn, database)
    target_dsn = _dsn_with_database(actual_dsn, database)
    psycopg = _psycopg()
    from psycopg import sql

    summary: dict[str, dict[str, Any]] = {
        table: {"copy_seconds": 0.0, "dedupe_seconds": 0.0, "rows": 0,
                "removed_duplicates": 0}
        for table in LOAD_ORDER
    }
    with psycopg.connect(target_dsn) as connection:
        with connection.cursor() as cursor:
            cursor.execute(INIT_SQL.read_text(encoding="utf-8"))
            cursor.execute(V2_SQL.read_text(encoding="utf-8"))
            _assert_empty_database(connection)
            stage_index = 0
            for table in LOAD_ORDER:
                columns = TABLE_COLUMNS[table]
                identifiers = sql.SQL(", ").join(sql.Identifier(name) for name in columns)
                primary_key = PRIMARY_KEYS[table]
                pk_identifiers = sql.SQL(", ").join(sql.Identifier(name) for name in primary_key)
                target = sql.Identifier(table)
                for part_index, path in enumerate(files[table]):
                    stage = sql.Identifier(f"stage_m2_{table}_{stage_index:04d}")
                    stage_index += 1
                    cursor.execute(
                        sql.SQL("CREATE UNLOGGED TABLE raw.{} AS SELECT {} FROM raw.{} WITH NO DATA")
                        .format(stage, identifiers, target)
                    )
                    copy_statement = sql.SQL(
                        "COPY raw.{} ({}) FROM STDIN WITH (FORMAT CSV, HEADER TRUE, NULL '')"
                    ).format(stage, identifiers)
                    nullable_columns = NULLABLE_COLUMNS.get(table, frozenset())
                    if nullable_columns:
                        copy_statement = sql.SQL(
                            "COPY raw.{} ({}) FROM STDIN WITH "
                            "(FORMAT CSV, HEADER TRUE, NULL '', FORCE_NULL ({}))"
                        ).format(
                            stage,
                            identifiers,
                            sql.SQL(", ").join(
                                sql.Identifier(name) for name in sorted(nullable_columns)
                            ),
                        )
                    copy_started = time.perf_counter()
                    with path.open("rb") as stream:
                        with cursor.copy(copy_statement) as copy:
                            while chunk := stream.read(1024 * 1024):
                                copy.write(chunk)
                    summary[table]["copy_seconds"] += time.perf_counter() - copy_started

                    dedupe_started = time.perf_counter()
                    cursor.execute(sql.SQL("SELECT count(*) FROM raw.{}").format(stage))
                    physical_rows = int(cursor.fetchone()[0])
                    cursor.execute(
                        sql.SQL("SELECT count(DISTINCT ROW({})) FROM raw.{}").format(
                            pk_identifiers, stage
                        )
                    )
                    unique_keys = int(cursor.fetchone()[0])
                    removed = physical_rows - unique_keys
                    cursor.execute(
                        sql.SQL("INSERT INTO raw.{} ({}) SELECT DISTINCT {} FROM raw.{}").format(
                            target, identifiers, identifiers, stage
                        )
                    )
                    cursor.execute(sql.SQL("DROP TABLE raw.{}").format(stage))
                    summary[table]["dedupe_seconds"] += time.perf_counter() - dedupe_started
                    summary[table]["removed_duplicates"] += removed
                    summary[table]["rows"] += unique_keys
                expected = expected_tables.get(table)
                if not isinstance(expected, dict):
                    raise ValueError(f"manifest has no table totals for {table}")
                expected_duplicates = int(expected.get("duplicate_rows", 0))
                expected_rows = int(expected.get("rows", 0))
                if summary[table]["removed_duplicates"] != expected_duplicates:
                    raise ValueError(
                        f"{table}: removed {summary[table]['removed_duplicates']} duplicates, "
                        f"manifest expects {expected_duplicates}"
                    )
                if summary[table]["rows"] != expected_rows:
                    raise ValueError(
                        f"{table}: loaded {summary[table]['rows']} rows, manifest expects {expected_rows}"
                    )
            for table in LOAD_ORDER:
                cursor.execute(sql.SQL("ANALYZE raw.{}").format(sql.Identifier(table)))
                cursor.execute(
                    "SELECT pg_relation_size(%s::regclass), pg_indexes_size(%s::regclass), "
                    "pg_total_relation_size(%s::regclass)",
                    (f"raw.{table}", f"raw.{table}", f"raw.{table}"),
                )
                relation, indexes, total = cursor.fetchone()
                summary[table]["pg_relation_size_bytes"] = int(relation)
                summary[table]["pg_indexes_size_bytes"] = int(indexes)
                summary[table]["pg_total_relation_size_bytes"] = int(total)
    return {
        "database": database,
        "created_database": created,
        "manifest_sha256": manifest["manifest_sha256"],
        "total_lines": manifest["total_lines"],
        "tables": summary,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, required=True)
    parser.add_argument("--database", required=True)
    args = parser.parse_args()
    print(json.dumps(load(args.source, args.database), ensure_ascii=False, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
