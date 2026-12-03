from __future__ import annotations

import copy
import json
import os
from contextlib import contextmanager
from datetime import date, timedelta
from pathlib import Path
from typing import Iterator
from uuid import uuid4

import pytest

pytestmark = pytest.mark.skipif(
    os.environ.get("RUN_POSTGRES_TESTS") != "1",
    reason="set RUN_POSTGRES_TESTS=1 for the isolated daily operations PostgreSQL test",
)


@contextmanager
def _temporary_database(base_dsn: str) -> Iterator[str]:
    import psycopg
    from psycopg import sql
    from psycopg.conninfo import make_conninfo

    name = f"m2_daily_test_{uuid4().hex[:12]}"
    admin_dsn = make_conninfo(base_dsn, dbname="postgres", connect_timeout=5)
    with psycopg.connect(admin_dsn, autocommit=True) as connection:
        with connection.cursor() as cursor:
            cursor.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
    try:
        yield make_conninfo(base_dsn, dbname=name, connect_timeout=5)
    finally:
        with psycopg.connect(admin_dsn, autocommit=True) as connection:
            with connection.cursor() as cursor:
                cursor.execute(sql.SQL("DROP DATABASE IF EXISTS {}").format(sql.Identifier(name)))


def test_daily_resends_apply_and_replay_on_isolated_postgres(tmp_path: Path) -> None:
    from dataforge.generator_v2 import ProfileSpec, generate_dataset
    from dataforge.incremental import oracle, source
    from dataforge.settings import database_url

    spec = ProfileSpec(
        name="daily",
        orders=120,
        customers=20,
        products=4,
        sellers=4,
    )
    output = tmp_path / "daily"
    manifest = generate_dataset(
        "daily", seed=42, output=output, business_date=date(2026, 1, 2), spec=spec
    )
    operations = [
        json.loads(line)
        for line in (output / "operations.jsonl").read_text(encoding="utf-8").splitlines()
    ]
    with _temporary_database(database_url()) as dsn:
        source.initialize(dsn)
        seen: dict[str, str] = {}
        duplicate_event: dict[str, object] | None = None
        for operation in operations:
            stored = source.append_change(
                operation["source_table"],
                operation["business_key"],
                operation["operation"],
                operation["payload"],
                source_updated_at=operation["source_updated_at"],
                business_event_at=operation["business_event_at"],
                change_id=operation["change_id"],
                dsn=dsn,
            )
            prior = seen.get(stored.change_id)
            if prior is not None:
                assert prior == stored.event_sha256
                duplicate_event = copy.deepcopy(operation)
            else:
                seen[stored.change_id] = stored.event_sha256

        batch = source.read_normal_batch(0, max_events=1_000, dsn=dsn)
        replay = oracle.replay_journal(batch.events)
        assert batch.captured_upper_seq == len(seen)
        assert replay.order_count == manifest["metrics"]["orders"]
        assert replay.payment_count > 0
        assert duplicate_event is not None

        timestamp = duplicate_event["source_updated_at"]
        duplicate_event["source_updated_at"] = (
            (date.fromisoformat(timestamp[:10]) + timedelta(days=1)).isoformat()
            + timestamp[10:]
        )
        with pytest.raises(source.IdempotencyConflict, match="different event content"):
            source.append_change(
                duplicate_event["source_table"],
                duplicate_event["business_key"],
                duplicate_event["operation"],
                duplicate_event["payload"],
                source_updated_at=duplicate_event["source_updated_at"],
                business_event_at=duplicate_event["business_event_at"],
                change_id=duplicate_event["change_id"],
                dsn=dsn,
            )
