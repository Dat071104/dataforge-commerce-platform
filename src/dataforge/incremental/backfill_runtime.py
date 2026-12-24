"""Provenance-bound warehouse transactions for the isolated M4 backfill lane."""

from __future__ import annotations

import hashlib
import json
import os
import subprocess
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any
from uuid import uuid4

from .backfill import validate_replacement
from .updated_at import SourceRow, rows_hash

DEADLINE = datetime(2027, 1, 2, tzinfo=timezone.utc)
LABELS = {
    "team": "dataforge",
    "phase": "m4",
    "managed_by": "dataforge",
    "purpose": "backfill",
    "ttl": "2027-01-02",
}
FIELDS = "pk,updated_at,business_date,amount,status,is_deleted"


def execute_plan(
    plan: dict[str, Any], provenance_path: Path, receipt_path: Path, *, lease_seconds: int = 600
) -> dict[str, Any]:
    from google.api_core.exceptions import NotFound
    from google.cloud import bigquery

    if plan["dataset"] != "m3_dev" or plan["entity"] not in {
        "m4_backfill_payments",
        "m4_backfill_payments_fix1",
        "m4_backfill_payments_fix2",
    }:
        raise ValueError("unapproved exact destination")
    if (
        isinstance(lease_seconds, bool)
        or not isinstance(lease_seconds, int)
        or not 60 <= lease_seconds <= 600
    ):
        raise ValueError("lease duration must be 60..600 seconds")
    if datetime.now(timezone.utc) >= DEADLINE:
        raise ValueError("approved retention expired")
    head = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
    code_hash = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()
    project = json.loads(Path("docs/cloud/target.json").read_text(encoding="utf-8"))["project_id"]
    dataset = project + ".m3_dev"
    suffix = {
        "m4_backfill_payments": "",
        "m4_backfill_payments_fix1": "_fix1",
        "m4_backfill_payments_fix2": "_fix2",
    }[plan["entity"]]
    target = dataset + ".m4_backfill_payments" + suffix
    lock = dataset + ".m4_backfill_writer" + suffix
    checkpoints = dataset + ".m4_backfill_checkpoint" + suffix
    original = json.loads(
        Path("codex/runs/M4/m4_resource_provenance.json").read_text(encoding="utf-8")
    )
    source_receipt = json.loads(
        Path("codex/runs/M4.1/poll1_receipt.json").read_text(encoding="utf-8")
    )
    provenance: dict[str, Any] = {"tables": {}}
    if provenance_path.exists():
        provenance = json.loads(provenance_path.read_text(encoding="utf-8"))
    if plan["source_sha256"] == source_receipt["source_receipt"]["parquet_sha256"]:
        stage = dataset + ".m4_payments_stage_" + source_receipt["batch_id"][:24]
        expected_source = original["tables"].get(stage)
    else:
        expected_source = provenance.get("sources", {}).get(plan["source_sha256"])
        stage = dataset + ".m4_backfill_source_" + plan["source_sha256"][:24]
        if (
            not expected_source
            or expected_source["table"] != stage
            or expected_source["row_hash"] != plan["source_row_hash"]
        ):
            raise ValueError("source snapshot not in the exact M4 creation registry")
    if not expected_source:
        raise ValueError("source stage has no creation provenance")
    bq = bigquery.Client(project=project, location="us-central1")
    stage_item = bq.get_table(stage)
    if (
        stage_item.created.isoformat() != expected_source["created"]
        or stage_item.expires.isoformat() != expected_source["expires"]
    ):
        raise ValueError("source stage provenance or original expiry changed")
    provenance_path.parent.mkdir(parents=True, exist_ok=True)
    receipt_path.parent.mkdir(parents=True, exist_ok=True)
    run_identity = hashlib.sha256(
        json.dumps(
            {
                "source": plan["source_sha256"],
                "dates": plan["partitions"],
                "code": code_hash,
                "schema": [f.to_api_repr() for f in stage_item.schema],
            },
            sort_keys=True,
            separators=(",", ":"),
        ).encode()
    ).hexdigest()
    result: dict[str, Any] = {
        "headSha": head,
        "run_identity": run_identity,
        "source_sha256": plan["source_sha256"],
        "code_sha256": code_hash,
        "partitions": [],
        "jobs": [],
        "status": "PREPARED",
    }

    def save() -> None:
        receipt_path.write_text(json.dumps(result, indent=2, default=str), encoding="utf-8")

    def query(
        sql: str, job_id: str | None = None, frozen_rows_json: str | None = None
    ) -> list[Any]:
        config = bigquery.QueryJobConfig(maximum_bytes_billed=50 * 1024**3, labels=LABELS)
        if frozen_rows_json is not None:
            config.query_parameters = [
                bigquery.ScalarQueryParameter("frozen_rows_json", "STRING", frozen_rows_json)
            ]
        if job_id:
            try:
                job = bq.get_job(job_id)
            except NotFound:
                job = bq.query(sql, job_id=job_id, job_config=config, job_retry=None)
        else:
            job = bq.query(sql, job_config=config)
        if not isinstance(job, bigquery.QueryJob) or job.query != sql or job.labels != LABELS:
            raise ValueError("warehouse job identity collision")
        if job_id and os.environ.get("DATAFORGE_M4_CRASH_AFTER_SUBMIT"):
            result["status"] = "INJECTED_ACTIVE_JOB_STOP"
            result["interrupted_job"] = job_id
            save()
            raise RuntimeError("INJECTED_ACTIVE_JOB_STOP; reconcile original submitted job")
        try:
            output = list(job.result(timeout=900))
        except Exception:
            result["status"] = "QUERY_FAILED"
            result["failed_job"] = job.job_id
            result["failed_job_errors"] = job.errors
            save()
            raise
        result["jobs"].append(
            {
                "id": job.job_id,
                "billed_bytes": job.total_bytes_billed,
                "processed_bytes": job.total_bytes_processed,
            }
        )
        save()
        return output

    def table(name: str, schema: list[Any], partitioned: bool = False) -> bool:
        created = False
        try:
            item = bq.get_table(name)
        except NotFound:
            if name in provenance["tables"]:
                raise ValueError("recorded object disappeared; do not replace") from None
            item = bigquery.Table(name, schema=schema)
            item.expires = DEADLINE
            item.labels = LABELS
            if partitioned:
                item.time_partitioning = bigquery.TimePartitioning(field="business_date")
                item.require_partition_filter = True
            item = bq.create_table(item)
            provenance["tables"][name] = {
                "created": item.created.isoformat(),
                "expires": item.expires.isoformat(),
            }
            provenance_path.write_text(json.dumps(provenance, indent=2), encoding="utf-8")
            created = True
        expected = provenance["tables"].get(name)
        if (
            not expected
            or item.created.isoformat() != expected["created"]
            or item.expires != DEADLINE
            or item.labels != LABELS
        ):
            raise ValueError("target collision or changed provenance")
        return created

    # Exact identities are written privately before mutation. Initialization is
    # serial; concurrent clients must use existing provenance, never bootstrap.
    result["write_allowlist"] = [target, lock, checkpoints]
    save()
    table(target, list(stage_item.schema), True)
    new_lock = table(
        lock,
        [
            bigquery.SchemaField("owner", "STRING"),
            bigquery.SchemaField("fence", "INT64"),
            bigquery.SchemaField("lease", "TIMESTAMP"),
            bigquery.SchemaField("active_job", "STRING"),
        ],
    )
    table(
        checkpoints,
        [
            bigquery.SchemaField("run_identity", "STRING"),
            bigquery.SchemaField("partition_date", "DATE"),
            bigquery.SchemaField("row_hash", "STRING"),
            bigquery.SchemaField("row_count", "INT64"),
            bigquery.SchemaField("job_id", "STRING"),
        ],
    )
    if new_lock:
        query(f"INSERT INTO `{lock}` VALUES(NULL,0,TIMESTAMP '1970-01-01',NULL)")

    def values(sql: str) -> tuple[SourceRow, ...]:
        rows = []
        for record in query(sql):
            data = dict(record.items())
            if data["amount"] is not None:
                cents = data["amount"].quantize(Decimal("0.01"))
                if cents != data["amount"]:
                    raise ValueError("fractional cent loss")
                data["amount"] = cents
            rows.append(SourceRow(**data))
        return tuple(rows)

    from datetime import date

    selected_dates = {date.fromisoformat(p["date"]) for p in plan["partitions"]}
    before = values(
        f"SELECT {FIELDS} FROM `{target}` WHERE business_date "
        "BETWEEN DATE '2024-01-01' AND DATE '2025-12-31'"
    )
    full_source = values(f"SELECT {FIELDS} FROM `{stage}`")
    if rows_hash(full_source) != plan["source_row_hash"]:
        raise ValueError("warehouse source snapshot differs from frozen local plan")

    def completed_footprint() -> set[date]:
        # Always re-read authoritative committed completion, especially after
        # a preceding owner may have finished between preflight/acquisition.
        completed_dates = query(f"SELECT DISTINCT partition_date FROM `{checkpoints}`")
        return {row.partition_date for row in completed_dates}

    def validate_managed_candidate(
        target_rows: tuple[SourceRow, ...],
        source_rows: tuple[SourceRow, ...],
        completed_dates: set[date],
    ) -> None:
        if rows_hash(source_rows) != plan["source_row_hash"]:
            raise ValueError("warehouse source snapshot differs from frozen local plan")
        if any(row.business_date not in completed_dates for row in target_rows):
            raise ValueError("target contains rows outside recorded managed footprint")
        source_keys = {row.pk: row for row in source_rows}
        if any(
            row.pk in source_keys and source_keys[row.pk].business_date != row.business_date
            for row in target_rows
        ):
            raise ValueError(
                "date movement requires atomic linked-date rebuild; refused before publication"
            )
        candidate = [
            row for row in source_rows if row.business_date in completed_dates | selected_dates
        ]
        validate_replacement(target_rows, candidate, selected_dates)
        for day in selected_dates:
            if any(row.business_date == day for row in target_rows) and not any(
                row.business_date == day for row in candidate
            ):
                raise ValueError("empty replacement requires explicit rebuild before publication")

    managed_dates = completed_footprint()
    validate_managed_candidate(before, full_source, managed_dates)
    result["managed_footprint_before"] = sorted(day.isoformat() for day in managed_dates)
    result["source_coverage"] = {
        "minimum": min(row.business_date for row in full_source).isoformat(),
        "maximum": max(row.business_date for row in full_source).isoformat(),
    }
    result["pending_selected_dates"] = sorted(day.isoformat() for day in selected_dates)
    save()
    # Immutable-source negatives can fail before taking a writer lease. Keep
    # the in-lease scalar and value checks below as well; a preflight alone is
    # not a publication boundary.
    from datetime import date

    declared_dates = [date.fromisoformat(p["date"]).isoformat() for p in plan["partitions"]]
    date_literals = ",".join(f"DATE '{day}'" for day in declared_dates)
    query(f"""ASSERT (SELECT COUNT(*) FROM `{stage}`)>0 AS 'empty current source';
      ASSERT NOT EXISTS(SELECT 1 FROM `{target}` t JOIN `{stage}` s USING(pk)
        WHERE t.business_date BETWEEN DATE '2024-01-01' AND DATE '2025-12-31'
          AND t.business_date!=s.business_date
          AND NOT(t.business_date IN ({date_literals}) AND s.business_date IN ({date_literals})))
        AS 'date movement crosses undeclared partitions';""")
    owners = query(f"SELECT owner,fence,lease,active_job FROM `{lock}`")
    if len(owners) != 1:
        raise ValueError("writer singleton invalid; no publication allowed")
    prior = owners[0]
    if prior.owner is not None:
        if prior.lease > datetime.now(timezone.utc):
            result["status"] = "REFUSED_ACTIVE_WRITER"
            save()
            raise ValueError("writer lease active; refused before target mutation")
        if prior.active_job:
            try:
                active = bq.get_job(prior.active_job)
                active.result(timeout=900)
            except NotFound:
                pass  # Later old submission is fenced in its transaction.
    owner = uuid4().hex
    # Transaction conflicts cannot result in two accepted owners. No blind
    # retries: a loser must inspect state rather than publish optimistically.
    query(f"""BEGIN TRANSACTION;
      ASSERT (SELECT COUNT(*) FROM `{lock}`)=1 AS 'invalid singleton';
      ASSERT (SELECT owner IS NULL OR lease<CURRENT_TIMESTAMP() FROM `{lock}`)
        AS 'writer active';
      UPDATE `{lock}` SET owner='{owner}',fence=fence+1,
        lease=TIMESTAMP_ADD(CURRENT_TIMESTAMP(),INTERVAL {lease_seconds} SECOND),active_job=NULL
        WHERE true;
      COMMIT TRANSACTION;""")
    fencing = query(f"SELECT fence FROM `{lock}` WHERE owner='{owner}'")
    if len(fencing) != 1:
        raise ValueError("lock acquisition lost")
    fence = int(fencing[0].fence)
    result["owner"] = owner
    result["fence"] = fence
    save()
    lease_guard = (
        f"(SELECT owner='{owner}' AND fence={fence} AND lease>CURRENT_TIMESTAMP() FROM `{lock}`)"
    )

    # Unconditional full bounded-source scalar controls precede date loops.
    query(f"""ASSERT (SELECT COUNT(*) FROM `{stage}`)>0 AS 'empty current source';
      ASSERT NOT EXISTS(SELECT pk FROM `{stage}` GROUP BY pk HAVING COUNT(*)>1)
      AS 'duplicate source key';""")
    before = values(
        f"SELECT {FIELDS} FROM `{target}` WHERE business_date BETWEEN DATE '2024-01-01' AND DATE '2025-12-31'"
    )
    outside_dates = {p["date"] for p in plan["partitions"]}
    full_source = values(f"SELECT {FIELDS} FROM `{stage}`")
    if rows_hash(full_source) != plan["source_row_hash"]:
        raise ValueError("warehouse source snapshot differs from frozen local plan")
    query(f"ASSERT {lease_guard} AS 'lost writer before managed validation'")
    managed_dates = completed_footprint()
    validate_managed_candidate(before, full_source, managed_dates)
    result["managed_footprint_under_fence"] = sorted(day.isoformat() for day in managed_dates)
    result["managed_candidate_revalidated_under_fence"] = True

    def record_completed_date(day: str) -> None:
        managed_dates.add(date.fromisoformat(day))
        provenance["completed_managed_dates"] = sorted(d.isoformat() for d in managed_dates)
        # Legacy alias now contains only completed dates, never pending intent.
        provenance["managed_dates"] = list(provenance["completed_managed_dates"])
        provenance_path.write_text(json.dumps(provenance, indent=2), encoding="utf-8")

    untouched = [row for row in before if row.business_date.isoformat() not in outside_dates]
    result["untouched_before_hash"] = rows_hash(untouched)
    save()
    for index, partition in enumerate(plan["partitions"]):
        day = partition["date"]
        # Validate date strings even when passed directly rather than from CLI.
        from datetime import date

        if date.fromisoformat(day).isoformat() != day:
            raise ValueError("invalid date")
        where = f"business_date=DATE '{day}'"
        current = values(f"SELECT {FIELDS} FROM `{target}` WHERE {where}")
        current_hash = rows_hash(current)
        if current and partition["rows"] == 0:
            raise ValueError("empty replacement requires explicit rebuild")
        if len(current) == partition["rows"] and current_hash == partition["hash"]:
            query(f"""BEGIN TRANSACTION;
              ASSERT {lease_guard} AS 'lost writer';
              INSERT INTO `{checkpoints}`
                SELECT '{run_identity}',DATE '{day}','{partition["hash"]}',
                  {partition["rows"]},'NO_OP'
                FROM UNNEST([1]) AS completion_row
                WHERE NOT EXISTS(SELECT 1 FROM `{checkpoints}`
                  WHERE run_identity='{run_identity}' AND partition_date=DATE '{day}');
              UPDATE `{lock}` SET lease=TIMESTAMP_ADD(CURRENT_TIMESTAMP(),INTERVAL {lease_seconds} SECOND)
                WHERE owner='{owner}' AND fence={fence};
              COMMIT TRANSACTION;""")
            record_completed_date(day)
            result["partitions"].append({**partition, "status": "NO_OP"})
            save()
            continue
        job_id = f"m4_backfill_{run_identity[:32]}_{day.replace('-', '')}_{fence}"
        # Durable job intent before submission; successor reconciles it before
        # taking over. Publication also writes this singleton so lease loss or
        # a concurrent takeover conflicts atomically with target mutation.
        query(f"""ASSERT {lease_guard} AS 'lost writer';
          UPDATE `{lock}` SET active_job='{job_id}',
          lease=TIMESTAMP_ADD(CURRENT_TIMESTAMP(),INTERVAL {lease_seconds} SECOND)
          WHERE owner='{owner}' AND fence={fence};""")
        sql = f"""BEGIN TRANSACTION;
          ASSERT {lease_guard} AS 'lost writer';
          ASSERT (SELECT COUNT(*) FROM `{stage}` WHERE {where})={partition["rows"]}
            AS 'source count changed';
          ASSERT NOT EXISTS(SELECT pk FROM `{stage}` WHERE {where} GROUP BY pk HAVING COUNT(*)>1)
            AS 'duplicate candidate';
          ASSERT NOT EXISTS((SELECT {FIELDS} FROM `{stage}` WHERE {where}) EXCEPT DISTINCT
            (SELECT pk,updated_at,business_date,amount,status,is_deleted FROM
              UNNEST(JSON_QUERY_ARRAY(@frozen_rows_json)) j,
              UNNEST([STRUCT(JSON_VALUE(j,'$.pk') AS pk,
                TIMESTAMP(JSON_VALUE(j,'$.updated_at')) AS updated_at,
                DATE(JSON_VALUE(j,'$.business_date')) AS business_date,
                CAST(JSON_VALUE(j,'$.amount') AS NUMERIC) AS amount,
                JSON_VALUE(j,'$.status') AS status,
                CAST(JSON_VALUE(j,'$.is_deleted') AS BOOL) AS is_deleted)])))
            AS 'frozen typed partition mismatch';
          DELETE FROM `{target}` WHERE {where};
          INSERT INTO `{target}` ({FIELDS}) SELECT {FIELDS} FROM `{stage}` WHERE {where};
          ASSERT NOT EXISTS(SELECT pk FROM `{target}`
            WHERE business_date BETWEEN DATE '2024-01-01' AND DATE '2025-12-31'
            GROUP BY pk HAVING COUNT(*)>1) AS 'global target duplicate key';
          ASSERT NOT EXISTS((SELECT {FIELDS} FROM `{target}` WHERE {where}) EXCEPT DISTINCT
             (SELECT {FIELDS} FROM `{stage}` WHERE {where})) AS 'published mismatch';
          ASSERT NOT EXISTS((SELECT {FIELDS} FROM `{stage}` WHERE {where}) EXCEPT DISTINCT
             (SELECT {FIELDS} FROM `{target}` WHERE {where})) AS 'published loss';
          INSERT INTO `{checkpoints}` VALUES('{run_identity}',DATE '{day}',
            '{partition["hash"]}',{partition["rows"]},'{job_id}');
          UPDATE `{lock}` SET lease=TIMESTAMP_ADD(CURRENT_TIMESTAMP(),INTERVAL {lease_seconds} SECOND)
            WHERE owner='{owner}' AND fence={fence};
          COMMIT TRANSACTION;"""
        frozen = [
            {
                "pk": row.pk,
                "updated_at": row.updated_at.isoformat(),
                "business_date": row.business_date.isoformat(),
                "amount": None if row.amount is None else str(row.amount),
                "status": row.status,
                "is_deleted": row.is_deleted,
            }
            for row in full_source
            if row.business_date.isoformat() == day
        ]
        if (
            len(frozen) != partition["rows"]
            or rows_hash(row for row in full_source if row.business_date.isoformat() == day)
            != partition["hash"]
        ):
            raise ValueError("frozen local partition plan differs before submission")
        query(sql, job_id, json.dumps(frozen, sort_keys=True, separators=(",", ":")))
        actual = values(f"SELECT {FIELDS} FROM `{target}` WHERE {where}")
        if len(actual) != partition["rows"] or rows_hash(actual) != partition["hash"]:
            raise ValueError("postpublication typed hash mismatch")
        query(f"""ASSERT {lease_guard} AS 'lost writer';
          UPDATE `{lock}` SET active_job=NULL WHERE owner='{owner}' AND fence={fence}
            AND active_job='{job_id}';""")
        result["partitions"].append({**partition, "status": "PUBLISHED", "job_id": job_id})
        record_completed_date(day)
        save()
        # Private lab crash injection: a stopped client leaves the lease alone.
        crash = os.environ.get("DATAFORGE_M4_CRASH_AFTER_PARTITIONS")
        if crash and index + 1 == int(crash):
            result["status"] = "INJECTED_PARTIAL_STOP"
            save()
            raise RuntimeError("INJECTED_PARTIAL_STOP; retain lease until recovery")
    after = values(
        f"SELECT {FIELDS} FROM `{target}` WHERE business_date BETWEEN DATE '2024-01-01' AND DATE '2025-12-31'"
    )
    untouched_after = [row for row in after if row.business_date.isoformat() not in outside_dates]
    if rows_hash(untouched_after) != result["untouched_before_hash"]:
        raise ValueError("untouched partitions changed")
    query(f"""ASSERT {lease_guard} AS 'lost writer';
      UPDATE `{lock}` SET owner=NULL,active_job=NULL,
      lease=TIMESTAMP '1970-01-01' WHERE owner='{owner}' AND fence={fence};""")
    result["status"] = "COMPLETE"
    result["overall_watermark_advanced"] = True
    result["untouched_after_hash"] = rows_hash(untouched_after)
    save()
    return result
