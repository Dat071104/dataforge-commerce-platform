"""C2 emitted-SQL BigQuery AST/shape checks and negative controls for M4 templates."""

from __future__ import annotations

import dataclasses
import hashlib
import importlib.util
import json
import sys
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace as NS
from unittest.mock import patch

import pytest
import sqlglot
from google.api_core.exceptions import NotFound
from google.cloud import bigquery
from sqlglot.errors import ErrorLevel

from dataforge.incremental import backfill_runtime as runtime
from dataforge.incremental.sql_shape import (
    SqlShapeError,
    assert_frozen_json_parameter,
    validate_backfill_noop_script,
    validate_backfill_publish_script,
    validate_emitted_sql_shape,
    validate_updated_at_checkpoint_sql,
    validate_updated_at_merge_script,
)
from dataforge.incremental.updated_at import SourceRow, rows_hash

EXPECTED_COLUMNS = ("pk", "updated_at", "business_date", "amount", "status", "is_deleted")
CREATED = datetime(2026, 12, 3, tzinfo=timezone.utc)
NOW = datetime.now(timezone.utc)
SCHEMA = [
    bigquery.SchemaField(name, dtype)
    for name, dtype in (
        ("pk", "STRING"),
        ("updated_at", "TIMESTAMP"),
        ("business_date", "DATE"),
        ("amount", "NUMERIC"),
        ("status", "STRING"),
        ("is_deleted", "BOOL"),
    )
]


def _row(pk: str, day: int, amount: str) -> SourceRow:
    return SourceRow(
        pk,
        datetime(2026, 12, 1, tzinfo=timezone.utc),
        date(2024, 1, day),
        Decimal(amount),
        "PAID",
        False,
    )


def _capture_emitted_sql(
    root: Path, *, before: list[SourceRow], source: list[SourceRow], days: list[int]
) -> tuple[dict[str, object], list[tuple[str, list[object] | None]]]:
    work = root / "capture"
    work.mkdir(parents=True, exist_ok=True)
    target = "p.m3_dev.m4_backfill_payments"
    lock = "p.m3_dev.m4_backfill_writer"
    checkpoints = "p.m3_dev.m4_backfill_checkpoint"
    prov = work / "provenance.json"
    prov.write_text(
        json.dumps(
            {
                "managed_dates": sorted({r.business_date.isoformat() for r in before}),
                "tables": {
                    t: {"created": CREATED.isoformat(), "expires": runtime.DEADLINE.isoformat()}
                    for t in (target, lock, checkpoints)
                },
            }
        ),
        encoding="utf-8",
    )
    plan = {
        "dataset": "m3_dev",
        "entity": "m4_backfill_payments",
        "source_sha256": "original-sha",
        "source_row_hash": rows_hash(source),
        "partitions": [
            {
                "date": date(2024, 1, d).isoformat(),
                "rows": sum(r.business_date.day == d for r in source),
                "hash": rows_hash([r for r in source if r.business_date.day == d]),
            }
            for d in days
        ],
    }
    state_target = list(before)
    lease: dict[str, object] = {
        "owner": None,
        "fence": 0,
        "lease": NOW - timedelta(days=1),
        "active_job": None,
    }
    captured: list[tuple[str, list[object] | None]] = []
    original_read = Path.read_text

    def fake_read(path: Path, *args: object, **kwargs: object) -> str:
        normalized = path.as_posix()
        if normalized == "docs/cloud/target.json":
            return json.dumps({"project_id": "p"})
        if normalized == "codex/runs/M4/m4_resource_provenance.json":
            return json.dumps(
                {
                    "tables": {
                        "p.m3_dev.m4_payments_stage_original-batch": {
                            "created": CREATED.isoformat(),
                            "expires": runtime.DEADLINE.isoformat(),
                        }
                    }
                }
            )
        if normalized == "codex/runs/M4.1/poll1_receipt.json":
            return json.dumps(
                {"batch_id": "original-batch", "source_receipt": {"parquet_sha256": "original-sha"}}
            )
        return original_read(path, *args, **kwargs)  # type: ignore[arg-type]

    class FakeJob:
        def __init__(self, sql: str, job_id: str | None, config: bigquery.QueryJobConfig) -> None:
            self.query = sql
            self.job_id = job_id or f"fake-{len(captured)}"
            self.labels = config.labels
            self.errors = None
            self.parameters = config.query_parameters
            self.total_bytes_billed = 0
            self.total_bytes_processed = 0

        def result(self, **_kwargs: object) -> list[object]:
            captured.append((self.query, self.parameters))
            sql = self.query
            if sql.startswith("SELECT DISTINCT partition_date"):
                return [NS(partition_date=d) for d in sorted({r.business_date for r in state_target})]
            if sql.startswith("SELECT owner,fence"):
                return [NS(**lease)]
            if sql.startswith("SELECT fence"):
                return [NS(fence=lease["fence"])]
            if sql.startswith("BEGIN TRANSACTION;") and "AS 'invalid singleton'" in sql:
                lease["owner"] = sql.split("SET owner='", 1)[1].split("'", 1)[0]
                lease["fence"] = int(lease["fence"]) + 1  # type: ignore[arg-type]
                lease["lease"] = NOW + timedelta(hours=1)
                return []
            if sql.startswith("SELECT pk,"):
                data = source if ".m4_payments_stage_" in sql else state_target
                if "business_date=DATE '" in sql:
                    day_str = sql.split("business_date=DATE '", 1)[1].split("'", 1)[0]
                    data = [r for r in data if r.business_date.isoformat() == day_str]
                return [dataclasses.asdict(r) for r in data]
            if sql.startswith("BEGIN TRANSACTION;") and "AS 'published loss'" in sql:
                day_str = sql.split("business_date=DATE '", 1)[1].split("'", 1)[0]
                state_target[:] = [r for r in state_target if r.business_date.isoformat() != day_str] + [
                    r for r in source if r.business_date.isoformat() == day_str
                ]
                return []
            if "SET owner=NULL" in sql:
                lease["owner"] = None
            return []

    client = NS(
        get_table=lambda _n: NS(
            created=CREATED, expires=runtime.DEADLINE, labels=runtime.LABELS, schema=SCHEMA
        ),
        get_job=lambda *_a, **_kw: (_ for _ in ()).throw(NotFound("absent")),
        query=lambda sql, job_id=None, job_config=None, **_kw: FakeJob(sql, job_id, job_config),
    )
    with (
        patch.object(Path, "read_text", fake_read),
        patch.object(runtime.subprocess, "check_output", return_value="m5_local_head"),
        patch.object(bigquery, "Client", return_value=client),
        patch.object(bigquery, "QueryJob", FakeJob),
    ):
        result = runtime.execute_plan(plan, prov, work / "receipt.json")
    return result, captured


def test_emitted_backfill_publish_and_noop_sql_pass_ast_shape_and_params(tmp_path: Path) -> None:
    target = "p.m3_dev.m4_backfill_payments"
    stage = "p.m3_dev.m4_payments_stage_original-batch"
    checkpoints = "p.m3_dev.m4_backfill_checkpoint"
    lock = "p.m3_dev.m4_backfill_writer"

    pub_result, pub_captured = _capture_emitted_sql(
        tmp_path / "pub",
        before=[],
        source=[_row("k1", 1, "10.50"), _row("k2", 1, "20.00")],
        days=[1],
    )
    assert pub_result["status"] == "COMPLETE"
    for sql, _params in pub_captured:
        validate_emitted_sql_shape(sql)

    pub_tx = [(sql, params) for sql, params in pub_captured if "AS 'published loss'" in sql]
    assert len(pub_tx) == 1
    pub_sql, pub_params = pub_tx[0]
    validate_backfill_publish_script(
        pub_sql,
        target_table=target,
        stage_table=stage,
        checkpoint_table=checkpoints,
        lock_table=lock,
        expected_columns=EXPECTED_COLUMNS,
    )
    frozen_payload = assert_frozen_json_parameter(pub_params, expected_rows=2)
    assert [row["pk"] for row in frozen_payload] == ["k1", "k2"]
    assert [row["amount"] for row in frozen_payload] == ["10.50", "20.00"]

    noop_rows = [_row("k1", 1, "10.50")]
    noop_result, noop_captured = _capture_emitted_sql(
        tmp_path / "noop",
        before=noop_rows,
        source=noop_rows,
        days=[1],
    )
    assert noop_result["status"] == "COMPLETE"
    for sql, _params in noop_captured:
        validate_emitted_sql_shape(sql)

    noop_tx = [sql for sql, _ in noop_captured if "'NO_OP'" in sql]
    assert len(noop_tx) == 1
    validate_backfill_noop_script(
        noop_tx[0],
        checkpoint_table=checkpoints,
        lock_table=lock,
        target_table=target,
    )


def test_negative_control_where_without_outer_from_rejected_despite_parser() -> None:
    broken_noop_insert = (
        "INSERT INTO `p.m3_dev.m4_backfill_checkpoint` "
        "SELECT 'r', DATE '2024-01-01', 'h', 1, 'NO_OP' "
        "WHERE NOT EXISTS(SELECT 1 FROM `p.m3_dev.m4_backfill_checkpoint` "
        "WHERE run_identity='r' AND partition_date=DATE '2024-01-01')"
    )
    # Pinned sqlglot accepts SELECT ... WHERE without FROM; shape validation must fail.
    parsed_by_raw_parser = sqlglot.parse(
        broken_noop_insert, read="bigquery", error_level=ErrorLevel.RAISE
    )
    assert len(parsed_by_raw_parser) == 1
    with pytest.raises(SqlShapeError, match="outer FROM"):
        validate_emitted_sql_shape(broken_noop_insert)

    broken_noop_tx = f"""BEGIN TRANSACTION;
      ASSERT (SELECT owner='o' AND fence=1 AND lease>CURRENT_TIMESTAMP() FROM `p.m3_dev.m4_backfill_writer`) AS 'lost writer';
      {broken_noop_insert};
      UPDATE `p.m3_dev.m4_backfill_writer` SET lease=TIMESTAMP_ADD(CURRENT_TIMESTAMP(), INTERVAL 600 SECOND) WHERE owner='o' AND fence=1;
      COMMIT TRANSACTION;"""
    with pytest.raises(SqlShapeError, match="outer FROM"):
        validate_backfill_noop_script(
            broken_noop_tx,
            checkpoint_table="p.m3_dev.m4_backfill_checkpoint",
            lock_table="p.m3_dev.m4_backfill_writer",
            target_table="p.m3_dev.m4_backfill_payments",
        )


@pytest.mark.parametrize(
    "bad_select",
    [
        "SELECT 1 WHERE FALSE",
        "SELECT 1 WHERE NOT EXISTS (SELECT 1 FROM `p.m3_dev.t`)",
        "SELECT 1 GROUP BY 1",
        "SELECT 1 HAVING TRUE",
        "SELECT 1 QUALIFY TRUE",
        "SELECT * FROM (SELECT 1 WHERE TRUE) s",
    ],
)
def test_negative_controls_select_clauses_without_from_rejected(bad_select: str) -> None:
    # Raw BigQuery parser accepts all of these; AST shape guard must reject them.
    sqlglot.parse(bad_select, read="bigquery", error_level=ErrorLevel.RAISE)
    with pytest.raises(SqlShapeError, match="FROM"):
        validate_emitted_sql_shape(bad_select)


def test_negative_controls_noop_template_shape_and_target_isolation() -> None:
    base_fence = "ASSERT (SELECT owner='o' AND fence=1 AND lease>CURRENT_TIMESTAMP() FROM `p.m3_dev.lock`) AS 'lost writer';"
    base_insert = (
        "INSERT INTO `p.m3_dev.cp` "
        "SELECT 'r', DATE '2024-01-01', 'h', 1, 'NO_OP' FROM UNNEST([1]) AS completion_row "
        "WHERE NOT EXISTS(SELECT 1 FROM `p.m3_dev.cp` WHERE run_identity='r' AND partition_date=DATE '2024-01-01');"
    )
    base_update = "UPDATE `p.m3_dev.lock` SET lease=TIMESTAMP_ADD(CURRENT_TIMESTAMP(), INTERVAL 600 SECOND) WHERE owner='o' AND fence=1;"

    # 1. Target DELETE inside NO_OP transaction must fail (both extra and 5-statement forms).
    with pytest.raises(SqlShapeError, match="exactly 5 statements"):
        validate_backfill_noop_script(
            f"BEGIN TRANSACTION; {base_fence} DELETE FROM `p.m3_dev.tgt` WHERE TRUE; {base_insert} {base_update} COMMIT TRANSACTION;",
            checkpoint_table="p.m3_dev.cp",
            lock_table="p.m3_dev.lock",
            target_table="p.m3_dev.tgt",
        )
    with pytest.raises(SqlShapeError, match="checkpoint INSERT"):
        validate_backfill_noop_script(
            f"BEGIN TRANSACTION; {base_fence} DELETE FROM `p.m3_dev.tgt` WHERE TRUE; {base_update} COMMIT TRANSACTION;",
            checkpoint_table="p.m3_dev.cp",
            lock_table="p.m3_dev.lock",
            target_table="p.m3_dev.tgt",
        )

    # 2. Wrong projection count (4 columns instead of 5) must fail.
    four_col_insert = (
        "INSERT INTO `p.m3_dev.cp` "
        "SELECT 'r', DATE '2024-01-01', 'h', 'NO_OP' FROM UNNEST([1]) AS completion_row "
        "WHERE NOT EXISTS(SELECT 1 FROM `p.m3_dev.cp` WHERE run_identity='r');"
    )
    with pytest.raises(SqlShapeError, match="5 columns"):
        validate_backfill_noop_script(
            f"BEGIN TRANSACTION; {base_fence} {four_col_insert} {base_update} COMMIT TRANSACTION;",
            checkpoint_table="p.m3_dev.cp",
            lock_table="p.m3_dev.lock",
            target_table="p.m3_dev.tgt",
        )

    # 3. Missing WHERE NOT EXISTS idempotency guard must fail.
    unguarded_insert = (
        "INSERT INTO `p.m3_dev.cp` "
        "SELECT 'r', DATE '2024-01-01', 'h', 1, 'NO_OP' FROM UNNEST([1]) AS completion_row;"
    )
    with pytest.raises(SqlShapeError, match="WHERE NOT EXISTS"):
        validate_backfill_noop_script(
            f"BEGIN TRANSACTION; {base_fence} {unguarded_insert} {base_update} COMMIT TRANSACTION;",
            checkpoint_table="p.m3_dev.cp",
            lock_table="p.m3_dev.lock",
            target_table="p.m3_dev.tgt",
        )

    # 4. Wrong checkpoint destination must fail.
    with pytest.raises(SqlShapeError, match="destination"):
        validate_backfill_noop_script(
            f"BEGIN TRANSACTION; {base_fence} {base_insert.replace('p.m3_dev.cp', 'p.m3_dev.other')} {base_update} COMMIT TRANSACTION;",
            checkpoint_table="p.m3_dev.cp",
            lock_table="p.m3_dev.lock",
            target_table="p.m3_dev.tgt",
        )


@pytest.mark.parametrize(
    "forbidden_stmt",
    [
        "MERGE `p.m3_dev.tgt` t USING `p.m3_dev.s` s ON t.pk=s.pk WHEN NOT MATCHED THEN INSERT (pk) VALUES (s.pk);",
        "DROP TABLE `p.m3_dev.tgt`;",
        "TRUNCATE TABLE `p.m3_dev.tgt`;",
        "CREATE OR REPLACE TABLE `p.m3_dev.tgt` AS SELECT 1 AS pk;",
        "ALTER TABLE `p.m3_dev.tgt` SET OPTIONS(description='tamper');",
        "EXPORT DATA OPTIONS(uri='gs://b/*.parquet', format='PARQUET') AS SELECT 1;",
        "DECLARE injected INT64 DEFAULT 1;",
        "INSERT INTO `p.m3_dev.cp` SELECT 'r2', DATE '2024-01-01', 'h', 1, 'NO_OP' FROM UNNEST([1]) AS r;",
    ],
)
def test_negative_controls_noop_rejects_injected_statements(forbidden_stmt: str) -> None:
    base_fence = "ASSERT (SELECT owner='o' AND fence=1 AND lease>CURRENT_TIMESTAMP() FROM `p.m3_dev.lock`) AS 'lost writer';"
    base_insert = (
        "INSERT INTO `p.m3_dev.cp` "
        "SELECT 'r', DATE '2024-01-01', 'h', 1, 'NO_OP' FROM UNNEST([1]) AS completion_row "
        "WHERE NOT EXISTS(SELECT 1 FROM `p.m3_dev.cp` WHERE run_identity='r' AND partition_date=DATE '2024-01-01');"
    )
    base_update = "UPDATE `p.m3_dev.lock` SET lease=TIMESTAMP_ADD(CURRENT_TIMESTAMP(), INTERVAL 600 SECOND) WHERE owner='o' AND fence=1;"

    with pytest.raises(SqlShapeError):
        validate_backfill_noop_script(
            f"BEGIN TRANSACTION; {base_fence} {forbidden_stmt} {base_insert} {base_update} COMMIT TRANSACTION;",
            checkpoint_table="p.m3_dev.cp",
            lock_table="p.m3_dev.lock",
            target_table="p.m3_dev.tgt",
        )


@pytest.mark.parametrize(
    "bad_unnest",
    [
        "UNNEST([1, 2])",
        "UNNEST([2])",
        "UNNEST([])",
        "UNNEST(['1'])",
    ],
)
def test_negative_controls_noop_rejects_non_singleton_unnest(bad_unnest: str) -> None:
    base_fence = "ASSERT (SELECT owner='o' AND fence=1 AND lease>CURRENT_TIMESTAMP() FROM `p.m3_dev.lock`) AS 'lost writer';"
    bad_insert = (
        "INSERT INTO `p.m3_dev.cp` "
        f"SELECT 'r', DATE '2024-01-01', 'h', 1, 'NO_OP' FROM {bad_unnest} AS completion_row "
        "WHERE NOT EXISTS(SELECT 1 FROM `p.m3_dev.cp` WHERE run_identity='r' AND partition_date=DATE '2024-01-01');"
    )
    base_update = "UPDATE `p.m3_dev.lock` SET lease=TIMESTAMP_ADD(CURRENT_TIMESTAMP(), INTERVAL 600 SECOND) WHERE owner='o' AND fence=1;"

    with pytest.raises(SqlShapeError):
        validate_backfill_noop_script(
            f"BEGIN TRANSACTION; {base_fence} {bad_insert} {base_update} COMMIT TRANSACTION;",
            checkpoint_table="p.m3_dev.cp",
            lock_table="p.m3_dev.lock",
            target_table="p.m3_dev.tgt",
        )


@pytest.mark.parametrize(
    "injected_before_commit",
    [
        "MERGE `p.m3_dev.m4_backfill_payments` t USING `p.m3_dev.m4_payments_stage_original-batch` s ON t.pk=s.pk WHEN MATCHED THEN UPDATE SET status='X';",
        "UPDATE `p.m3_dev.m4_backfill_payments` SET status='X' WHERE TRUE;",
        "DELETE FROM `p.m3_dev.m4_backfill_checkpoint` WHERE TRUE;",
        "DROP TABLE `p.m3_dev.m4_backfill_checkpoint`;",
    ],
)
def test_negative_controls_publish_rejects_extra_dml_or_ddl(
    tmp_path: Path, injected_before_commit: str
) -> None:
    _, pub_captured = _capture_emitted_sql(
        tmp_path,
        before=[],
        source=[_row("k1", 1, "10.50")],
        days=[1],
    )
    pub_sql, _ = next((sql, p) for sql, p in pub_captured if "AS 'published loss'" in sql)
    tampered = pub_sql.replace(
        "COMMIT TRANSACTION;",
        f"{injected_before_commit}\nCOMMIT TRANSACTION;",
        1,
    )
    with pytest.raises(SqlShapeError):
        validate_backfill_publish_script(
            tampered,
            target_table="p.m3_dev.m4_backfill_payments",
            stage_table="p.m3_dev.m4_payments_stage_original-batch",
            checkpoint_table="p.m3_dev.m4_backfill_checkpoint",
            lock_table="p.m3_dev.m4_backfill_writer",
            expected_columns=EXPECTED_COLUMNS,
        )


def test_negative_controls_publish_ordering_and_unclosed_transaction(tmp_path: Path) -> None:
    _, pub_captured = _capture_emitted_sql(
        tmp_path,
        before=[],
        source=[_row("k1", 1, "10.50")],
        days=[1],
    )
    pub_sql, pub_params = next((sql, p) for sql, p in pub_captured if "AS 'published loss'" in sql)

    # Reorder DELETE before frozen assertion -> must fail pre-DELETE ordering check.
    delete_line = "DELETE FROM `p.m3_dev.m4_backfill_payments` WHERE business_date=DATE '2024-01-01';"
    frozen_start = "ASSERT NOT EXISTS((SELECT pk,updated_at,business_date,amount,status,is_deleted FROM `p.m3_dev.m4_payments_stage_original-batch`"
    assert delete_line in pub_sql and frozen_start in pub_sql
    reordered = pub_sql.replace(delete_line, "", 1).replace(
        frozen_start, f"{delete_line}\n{frozen_start}", 1
    )
    with pytest.raises(SqlShapeError, match="pre-DELETE assertions"):
        validate_backfill_publish_script(
            reordered,
            target_table="p.m3_dev.m4_backfill_payments",
            stage_table="p.m3_dev.m4_payments_stage_original-batch",
            checkpoint_table="p.m3_dev.m4_backfill_checkpoint",
            lock_table="p.m3_dev.m4_backfill_writer",
            expected_columns=EXPECTED_COLUMNS,
        )

    # Removing COMMIT TRANSACTION must fail transaction balance check.
    with pytest.raises(SqlShapeError, match="unclosed BEGIN TRANSACTION"):
        validate_emitted_sql_shape(pub_sql.replace("COMMIT TRANSACTION;", ""))

    # Frozen parameter contract rejects missing or extra fields.
    with pytest.raises(SqlShapeError, match="row count"):
        assert_frozen_json_parameter(pub_params, expected_rows=2)


def test_m4_updated_at_emitted_sql_captured_and_validated(tmp_path: Path) -> None:
    script_path = Path(__file__).parents[2] / "scripts/m4_updated_at.py"
    spec = importlib.util.spec_from_file_location("m4_updated_at_sql_capture", script_path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    sample = _row("k1", 1, "10.50")
    sample_hash = rows_hash([sample])
    parquet_path = tmp_path / "batch.parquet"
    parquet_bytes = b"PAR1-fake-bytes"
    parquet_path.write_bytes(parquet_bytes)
    record = {
        "source_identity": "dataforge-m4-payments-v1",
        "parquet_sha256": hashlib.sha256(parquet_bytes).hexdigest(),
        "row_hash": sample_hash,
        "row_count": 1,
        "full_count": 1,
        "full_hash": sample_hash,
        "extraction_day": "2026-12-01",
    }
    parquet_path.with_suffix(".json").write_text(json.dumps(record), encoding="utf-8")
    identity = hashlib.sha256(
        json.dumps(record, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()
    prov_path = tmp_path / "prov.json"
    receipt_path = tmp_path / "receipt.json"

    captured_sql: list[str] = []
    created_ts = datetime(2026, 12, 3, tzinfo=timezone.utc)
    table_names = {
        "p.m3_dev.m4_payments_current",
        "p.m3_dev.m4_payments_checkpoint",
        f"p.m3_dev.m4_payments_stage_{identity[:24]}",
    }
    prov_path.write_text(
        json.dumps(
            {
                "tables": {
                    t: {"created": created_ts.isoformat(), "expires": module.DEADLINE.isoformat()}
                    for t in table_names
                },
                "objects": {},
            }
        ),
        encoding="utf-8",
    )

    class FakeRow:
        def __init__(self, data: dict[str, object]) -> None:
            self._data = data

        def items(self) -> object:
            return self._data.items()

    class FakeQueryJob:
        def __init__(self, sql: str, job_id: str | None, config: bigquery.QueryJobConfig) -> None:
            self.query = sql
            self.job_id = job_id or f"q-{len(captured_sql)}"
            self.labels = config.labels
            self.total_bytes_processed = 0
            self.total_bytes_billed = 0
            self.slot_millis = 0

        def result(self, **_kw: object) -> list[FakeRow]:
            captured_sql.append(self.query)
            if self.query.startswith("SELECT pk,"):
                return [FakeRow(dataclasses.asdict(sample))]
            return []

    class FakeLoadJob:
        def __init__(self, uri: str, dest: str, job_id: str, config: bigquery.LoadJobConfig) -> None:
            self.source_uris = [uri]
            self.destination = dest
            self.job_id = job_id
            self.labels = config.labels

        def result(self, **_kw: object) -> None:
            return None

    class FakeBlob:
        generation = 111
        time_created = created_ts

        def upload_from_string(self, *_a: object, **_kw: object) -> None:
            return None

        def reload(self) -> None:
            return None

    fake_bq = NS(
        get_dataset=lambda _d: NS(created=created_ts),
        get_table=lambda _t: NS(
            created=created_ts, expires=module.DEADLINE, labels=module.LABELS
        ),
        get_job=lambda *_a, **_kw: (_ for _ in ()).throw(NotFound("absent")),
        load_table_from_uri=lambda uri, dest, job_id=None, job_config=None: FakeLoadJob(
            uri, dest, job_id, job_config
        ),
        query=lambda sql, job_id=None, job_config=None, **_kw: FakeQueryJob(sql, job_id, job_config),
    )
    fake_st = NS(
        get_bucket=lambda _b: NS(time_created=created_ts, blob=lambda _name: FakeBlob())
    )
    original_read = Path.read_text

    def fake_read(path: Path, *args: object, **kwargs: object) -> str:
        norm = path.as_posix()
        if norm == "docs/cloud/target.json":
            return json.dumps({"project_id": "p"})
        if norm == "codex/runs/M3/creation_record.json":
            return json.dumps(
                {
                    "dataset": {"created": created_ts.isoformat()},
                    "bucket": {"id": "dataforge-m3-b", "created": created_ts.isoformat()},
                }
            )
        return original_read(path, *args, **kwargs)  # type: ignore[arg-type]

    import google.cloud.storage as gcs  # type: ignore[import-untyped]
    import pyarrow.parquet as pq  # type: ignore[import-untyped]

    fake_table = NS(to_pylist=lambda: [dataclasses.asdict(sample)])
    with (
        patch.object(Path, "read_text", fake_read),
        patch.object(module.subprocess, "check_output", return_value="m5_local_head"),
        patch.object(module.subprocess, "run", return_value=NS(returncode=0)),
        patch.object(pq, "read_table", return_value=fake_table),
        patch.object(bigquery, "Client", return_value=fake_bq),
        patch.object(bigquery, "QueryJob", FakeQueryJob),
        patch.object(bigquery, "LoadJob", FakeLoadJob),
        patch.object(gcs, "Client", return_value=fake_st),
        patch.object(
            sys,
            "argv",
            [
                "m4_updated_at.py",
                "--parquet",
                str(parquet_path),
                "--provenance",
                str(prov_path),
                "--receipt",
                str(receipt_path),
                "--execute",
            ],
        ),
    ):
        module.main()

    assert len(captured_sql) == 3
    for sql in captured_sql:
        validate_emitted_sql_shape(sql)
    validate_updated_at_merge_script(
        captured_sql[0],
        current_table="p.m3_dev.m4_payments_current",
        stage_table=f"p.m3_dev.m4_payments_stage_{identity[:24]}",
    )
    validate_updated_at_checkpoint_sql(
        captured_sql[2],
        checkpoint_table="p.m3_dev.m4_payments_checkpoint",
    )
