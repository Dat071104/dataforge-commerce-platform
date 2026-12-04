"""Runtime regressions adapted from independent review probes; no cloud calls."""

import dataclasses
import json
import re
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace as NS
from unittest.mock import patch

from google.api_core.exceptions import NotFound
from google.cloud import bigquery

from dataforge.incremental import backfill_runtime as runtime
from dataforge.incremental.updated_at import SourceRow, rows_hash

created = datetime(2026, 12, 3, tzinfo=timezone.utc)
now = datetime.now(timezone.utc)
schema = [
    bigquery.SchemaField(n, t)
    for n, t in [
        ("pk", "STRING"),
        ("updated_at", "TIMESTAMP"),
        ("business_date", "DATE"),
        ("amount", "NUMERIC"),
        ("status", "STRING"),
        ("is_deleted", "BOOL"),
    ]
]


def row(day, amount):
    return SourceRow(
        "k",
        datetime(2026, 12, 1, tzinfo=timezone.utc),
        date(2024, 1, day),
        Decimal(amount),
        None,
        False,
    )


def run(root, name, before, source, days, mutate_source=False, target_drift_after_preflight=False):
    work = root / name
    work.mkdir(exist_ok=True)
    tables = [
        "p.m3_dev.m4_backfill_payments",
        "p.m3_dev.m4_backfill_writer",
        "p.m3_dev.m4_backfill_checkpoint",
    ]
    prov = work / "provenance.json"
    prov.write_text(
        json.dumps(
            {
                "managed_dates": sorted({r.business_date.isoformat() for r in before}),
                "tables": {
                    t: {"created": created.isoformat(), "expires": runtime.DEADLINE.isoformat()}
                    for t in tables
                },
            }
        )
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
    target = list(before)
    stage = list(source)
    mutations = []
    checkpoint_rows = []
    queries = []
    lease = {"owner": None, "fence": 0, "lease": now - timedelta(days=1), "active_job": None}
    if target_drift_after_preflight:
        lease.update(owner="preceding-owner", fence=9, lease=now + timedelta(minutes=1))
    original_read = Path.read_text

    def read(path, *a, **k):
        normalized = path.as_posix()
        if normalized == "docs/cloud/target.json":
            return json.dumps({"project_id": "p"})
        if normalized == "codex/runs/M4/m4_resource_provenance.json":
            return json.dumps(
                {
                    "tables": {
                        "p.m3_dev.m4_payments_stage_original-batch": {
                            "created": created.isoformat(),
                            "expires": runtime.DEADLINE.isoformat(),
                        }
                    }
                }
            )
        if normalized == "codex/runs/M4.1/poll1_receipt.json":
            return json.dumps(
                {"batch_id": "original-batch", "source_receipt": {"parquet_sha256": "original-sha"}}
            )
        return original_read(path, *a, **k)

    def get_table(name):
        return NS(created=created, expires=runtime.DEADLINE, labels=runtime.LABELS, schema=schema)

    class Job:
        def __init__(self, sql, job_id, config):
            self.query = sql
            self.job_id = job_id or "fake-" + str(len(queries))
            self.labels = config.labels
            self.errors = None
            self.parameters = config.query_parameters
            self.total_bytes_billed = 0
            self.total_bytes_processed = 0

        def result(self, **kw):
            sql = self.query
            queries.append(sql)
            if sql.startswith("SELECT DISTINCT partition_date"):
                completed = {r.business_date for r in before}
                completed.update(date.fromisoformat(r["date"]) for r in checkpoint_rows)
                return [NS(partition_date=day) for day in sorted(completed)]
            if sql.startswith("SELECT owner,fence"):
                if target_drift_after_preflight:
                    # A valid preceding writer commits and releases between B's
                    # preflight and ownership read. This is not a fence bypass.
                    target[:] = [
                        dataclasses.replace(
                            r, amount=Decimal("2.00"), updated_at=r.updated_at + timedelta(days=2)
                        )
                        for r in target
                    ]
                    lease.update(owner=None, lease=now - timedelta(seconds=1), active_job=None)
                return [NS(**lease)]
            if sql.startswith("SELECT fence"):
                return [NS(fence=lease["fence"])]
            if sql.startswith("BEGIN TRANSACTION;") and "AS 'invalid singleton'" in sql:
                lease["owner"] = re.search("SET owner='([^']+)'", sql).group(1)
                lease["fence"] += 1
                lease["lease"] = now + timedelta(hours=1)
                mutations.append("lease-acquisition")
                return []
            if sql.startswith("SELECT pk,"):
                data = stage if ".m4_payments_stage_" in sql else target
                match = re.search("business_date=DATE '([^']+)'", sql)
                if match:
                    data = [r for r in data if r.business_date.isoformat() == match.group(1)]
                return [dataclasses.asdict(r) for r in data]
            if "'NO_OP'" in sql and f"INSERT INTO `{tables[2]}`" in sql:
                assert "FROM UNNEST([1]) AS completion_row" in sql
                day = re.search("SELECT '[^']+',DATE '([^']+)'", sql).group(1)
                checkpoint_rows.append({"date": day, "recorded_hash": rows_hash(target)})
                return []
            if sql.startswith("BEGIN TRANSACTION;") and "AS 'published loss'" in sql:
                day = re.search("business_date=DATE '([^']+)'", sql).group(1)
                if mutate_source:
                    stage[:] = [dataclasses.replace(r, amount=Decimal("3.00")) for r in stage]
                expected = next(p for p in plan["partitions"] if p["date"] == day)
                if "frozen typed partition mismatch" not in sql:
                    raise AssertionError("missing in-transaction frozen proof")
                frozen = json.loads(self.parameters[0].value)
                actual = [
                    {
                        "pk": r.pk,
                        "updated_at": r.updated_at.isoformat(),
                        "business_date": r.business_date.isoformat(),
                        "amount": str(r.amount) if r.amount is not None else None,
                        "status": r.status,
                        "is_deleted": r.is_deleted,
                    }
                    for r in stage
                    if r.business_date.isoformat() == day
                ]
                if sorted(frozen, key=lambda r: r["pk"]) != sorted(actual, key=lambda r: r["pk"]):
                    raise ValueError("frozen typed partition mismatch; transaction rolled back")
                assert (
                    len([r for r in stage if r.business_date.isoformat() == day])
                    == expected["rows"]
                )
                target[:] = [r for r in target if r.business_date.isoformat() != day] + [
                    r for r in stage if r.business_date.isoformat() == day
                ]
                checkpoint_rows.append({"date": day, "recorded_hash": expected["hash"]})
                mutations.append("committed-partition-" + day)
                return []
            if sql.startswith("ASSERT") and "active_job=" in sql:
                match = re.search("SET active_job='([^']+)'", sql)
                if match:
                    lease["active_job"] = match.group(1)
                return []
            if "SET owner=NULL" in sql:
                lease["owner"] = None
                return []
            return []

    client = NS(
        get_table=get_table,
        get_job=lambda *a, **kw: (_ for _ in ()).throw(NotFound("no submitted fake job")),
        query=lambda sql, job_id=None, job_config=None, **kw: Job(sql, job_id, job_config),
    )
    error = None
    result = None
    with (
        patch.object(Path, "read_text", read),
        patch.object(runtime.subprocess, "check_output", return_value="b6c94ea"),
        patch.object(bigquery, "Client", return_value=client),
        patch.object(bigquery, "QueryJob", Job),
    ):
        try:
            result = runtime.execute_plan(plan, prov, work / "receipt.json")
        except Exception as exc:
            error = type(exc).__name__ + ": " + str(exc)
    return {
        "case": name,
        "error": error,
        "status": result["status"] if result else None,
        "target": [dataclasses.asdict(r) for r in target],
        "duplicate_pk_count": len(target) - len({r.pk for r in target}),
        "mutations": mutations,
        "checkpoints": checkpoint_rows,
        "target_matches_planned_source": rows_hash(target) == rows_hash(source),
        "provenance": json.loads(prov.read_text()),
    }


def test_runtime_preceding_owner_change_revalidated_under_acquired_fence(tmp_path):
    result = run(
        tmp_path,
        "outside_change_after_preflight",
        [row(7, "1.00")],
        [row(7, "1.00"), dataclasses.replace(row(8, "2.00"), pk="new")],
        [8],
        target_drift_after_preflight=True,
    )
    assert "undeclared partitions" in result["error"]
    assert result["mutations"] == ["lease-acquisition"]
    assert result["checkpoints"] == []
    assert len(result["target"]) == 1 and result["target"][0]["amount"] == Decimal("2.00")
    assert result["provenance"]["managed_dates"] == ["2024-01-07"]
    assert "2024-01-08" not in result["provenance"].get("completed_managed_dates", [])


def test_runtime_bootstrap_leaves_unmanaged_source_dates_unmaterialized(tmp_path):
    result = run(
        tmp_path,
        "bootstrap",
        [],
        [row(1, "1.00"), dataclasses.replace(row(2, "2.00"), pk="unmanaged")],
        [1],
    )
    assert result["error"] is None and result["status"] == "COMPLETE"
    assert len(result["target"]) == 1
    assert result["provenance"]["completed_managed_dates"] == ["2024-01-01"]


def test_runtime_noop_completion_has_single_row_from_source(tmp_path):
    result = run(tmp_path, "noop_completion", [row(1, "1.00")], [row(1, "1.00")], [1])
    assert result["error"] is None and result["status"] == "COMPLETE"
    assert not any("committed-partition" in item for item in result["mutations"])
    assert result["checkpoints"][0]["date"] == "2024-01-01"


def test_runtime_backward_move_rejected_before_partition_or_checkpoint(tmp_path, monkeypatch):
    monkeypatch.setenv("DATAFORGE_M4_CRASH_AFTER_PARTITIONS", "1")
    result = run(tmp_path, "backward", [row(2, "1.00")], [row(1, "2.00")], [1, 2])
    assert "date movement requires atomic linked-date rebuild" in result["error"]
    assert result["mutations"] == [] and result["checkpoints"] == []
    assert result["duplicate_pk_count"] == 0


def test_runtime_known_outside_change_rejected_before_lease(tmp_path):
    result = run(tmp_path, "outside", [row(1, "1.00")], [row(1, "2.00")], [2])
    assert "undeclared partitions" in result["error"]
    assert result["mutations"] == [] and result["checkpoints"] == []


def test_runtime_known_outside_deletion_rejected_before_lease(tmp_path):
    result = run(tmp_path, "outside_deleted", [row(1, "1.00")], [], [2])
    assert "empty current source" in result["error"]
    assert result["mutations"] == [] and result["checkpoints"] == []


def test_runtime_same_count_stage_drift_rolls_back_target_and_checkpoint(tmp_path):
    result = run(tmp_path, "drift", [row(1, "1.00")], [row(1, "2.00")], [1], True)
    assert "frozen typed partition mismatch" in result["error"]
    assert not any("committed-partition" in mutation for mutation in result["mutations"])
    assert result["checkpoints"] == []
    assert result["target"][0]["amount"] == Decimal("1.00")
