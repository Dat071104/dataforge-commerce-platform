#!/usr/bin/env python3
"""Provision isolated commerce_source DB and least-privilege commerce_app role in PG16."""

from __future__ import annotations

import os
import time
from pathlib import Path
from typing import Any

import psycopg
from psycopg import sql

DEFAULT_CONNECT_MAX_ATTEMPTS = 30
DEFAULT_CONNECT_RETRY_DELAY_S = 2.0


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
    max_attempts: int = DEFAULT_CONNECT_MAX_ATTEMPTS,
    retry_delay_s: float = DEFAULT_CONNECT_RETRY_DELAY_S,
) -> None:
    """Idempotently create commerce_app role and commerce_source DB separate from Airflow metadata."""
    admin_password = admin_password_file.read_text(encoding="utf-8").strip()
    source_password = source_password_file.read_text(encoding="utf-8").strip()
    if not admin_password or not source_password:
        raise RuntimeError("Database secret payloads must be non-empty")

    attempts = max(1, int(max_attempts))
    conn: psycopg.Connection[Any] | None = None
    for attempt in range(1, attempts + 1):
        try:
            conn = psycopg.connect(
                host=host,
                port=port,
                dbname="postgres",
                user="airflow",
                password=admin_password,
                connect_timeout=10,
                autocommit=True,
            )
            break
        except (psycopg.OperationalError, OSError) as exc:
            if attempt >= attempts:
                raise RuntimeError(
                    f"PostgreSQL connection failed at port {port} after {attempt} attempts "
                    f"({type(exc).__name__})"
                ) from None
            if retry_delay_s > 0:
                time.sleep(retry_delay_s)

    assert conn is not None
    with conn:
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
