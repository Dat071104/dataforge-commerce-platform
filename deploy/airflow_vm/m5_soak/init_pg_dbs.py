#!/usr/bin/env python3
"""Provision isolated commerce_source DB and least-privilege commerce_app role in PG16."""

from __future__ import annotations

import os
from pathlib import Path

import psycopg
from psycopg import sql


def build_role_ddl(role_name: str, password: str, *, exists: bool) -> sql.Composed:
    """Compose CREATE/ALTER ROLE DDL with identifier + quoted literal (PG rejects $1 in DDL)."""
    role_ident = sql.Identifier(role_name)
    pw_literal = sql.Literal(password)
    if not exists:
        return sql.SQL(
            "CREATE ROLE {role} WITH LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE PASSWORD {pw}"
        ).format(role=role_ident, pw=pw_literal)
    return sql.SQL("ALTER ROLE {role} WITH PASSWORD {pw}").format(
        role=role_ident,
        pw=pw_literal,
    )


def ensure_soak_source_database(
    *,
    admin_password_file: Path = Path("/run/secrets/metadata_db_password"),
    source_password_file: Path = Path("/run/secrets/source_db_password"),
    host: str = "postgres",
    port: int = 5432,
) -> None:
    """Idempotently create commerce_app role and commerce_source DB separate from Airflow metadata."""
    admin_password = admin_password_file.read_text(encoding="utf-8").strip()
    source_password = source_password_file.read_text(encoding="utf-8").strip()
    if not admin_password or not source_password:
        raise RuntimeError("Database secret payloads must be non-empty")

    with psycopg.connect(
        host=host,
        port=port,
        dbname="postgres",
        user="airflow",
        password=admin_password,
        connect_timeout=10,
        autocommit=True,
    ) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT 1 FROM pg_roles WHERE rolname = 'commerce_app'")
            role_exists = cur.fetchone() is not None
            cur.execute(build_role_ddl("commerce_app", source_password, exists=role_exists))

            cur.execute("SELECT 1 FROM pg_database WHERE datname = 'commerce_source'")
            if cur.fetchone() is None:
                cur.execute(
                    sql.SQL("CREATE DATABASE {db} OWNER {owner}").format(
                        db=sql.Identifier("commerce_source"),
                        owner=sql.Identifier("commerce_app"),
                    )
                )
            cur.execute("REVOKE ALL ON DATABASE commerce_source FROM PUBLIC")
            cur.execute("REVOKE ALL ON DATABASE airflow FROM commerce_app")


if __name__ == "__main__":
    ensure_soak_source_database(
        host=os.environ.get("DATAFORGE_PG_HOST", "postgres"),
        port=int(os.environ.get("DATAFORGE_PG_PORT", "5432")),
    )
