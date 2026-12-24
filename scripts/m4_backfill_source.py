"""Register one exact synthetic M4-only immutable source snapshot for backfill."""

from __future__ import annotations

import argparse
import json
from datetime import datetime, timezone
from pathlib import Path

from dataforge.incremental.backfill import build_plan


def main() -> None:
    import pyarrow.parquet as pq  # type: ignore[import-untyped]
    from google.api_core.exceptions import NotFound
    from google.cloud import bigquery

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, required=True)
    parser.add_argument("--provenance", type=Path, required=True)
    parser.add_argument("--execute", action="store_true")
    args = parser.parse_args()
    allowed_root = Path(".local/m4/backfill_cases").resolve()
    if args.source.resolve().parent != allowed_root or args.source.name not in {
        "corrected.parquet",
        "moved.parquet",
        "empty.parquet",
    }:
        raise ValueError("this lane registers only the frozen local M4 correction cases")
    from datetime import date

    plan = build_plan(
        args.source,
        date(2024, 1, 1),
        date(2024, 1, 30),
        dataset="m3_dev",
        entity="m4_backfill_payments",
    )
    project = json.loads(Path("docs/cloud/target.json").read_text(encoding="utf-8"))["project_id"]
    name = project + ".m3_dev.m4_backfill_source_" + plan["source_sha256"][:24]
    deadline = datetime(2027, 1, 2, tzinfo=timezone.utc)
    if datetime.now(timezone.utc) >= deadline:
        raise ValueError("approved retention expired")
    labels = {
        "team": "dataforge",
        "phase": "m4",
        "managed_by": "dataforge",
        "purpose": "backfill-source",
        "ttl": "2027-01-02",
    }
    planned = {
        "exact_source_table": name,
        "source_sha256": plan["source_sha256"],
        "row_hash": plan["source_row_hash"],
        "deadline": deadline.isoformat(),
    }
    args.provenance.with_suffix(".source-plan.json").write_text(
        json.dumps(planned, indent=2), encoding="utf-8"
    )
    if not args.execute:
        return
    registry = json.loads(args.provenance.read_text(encoding="utf-8"))
    sources = registry.setdefault("sources", {})
    bq = bigquery.Client(project=project, location="us-central1")
    creation = json.loads(Path("codex/runs/M3/creation_record.json").read_text(encoding="utf-8"))
    dataset = bq.get_dataset(project + ".m3_dev")
    if creation["dataset"][
        "id"
    ] != project + ":m3_dev" or dataset.created != datetime.fromisoformat(
        creation["dataset"]["created"]
    ):
        raise ValueError("approved M3 destination provenance changed")
    try:
        item = bq.get_table(name)
        expected = sources.get(plan["source_sha256"])
        if (
            not expected
            or item.created.isoformat() != expected["created"]
            or item.expires != deadline
            or item.labels != labels
        ):
            raise ValueError("source identity collision")
    except NotFound:
        if plan["source_sha256"] in sources:
            raise ValueError("recorded source disappeared; do not replace") from None
        schema = [
            bigquery.SchemaField("pk", "STRING"),
            bigquery.SchemaField("updated_at", "TIMESTAMP"),
            bigquery.SchemaField("business_date", "DATE"),
            bigquery.SchemaField("amount", "NUMERIC"),
            bigquery.SchemaField("status", "STRING"),
            bigquery.SchemaField("is_deleted", "BOOL"),
        ]
        item = bigquery.Table(name, schema=schema)
        item.expires = deadline
        item.labels = labels
        item = bq.create_table(item)
        sources[plan["source_sha256"]] = {
            "table": name,
            "created": item.created.isoformat(),
            "expires": deadline.isoformat(),
            "row_hash": plan["source_row_hash"],
        }
        args.provenance.write_text(json.dumps(registry, indent=2), encoding="utf-8")
    job_id = "m4_backfill_source_load_" + plan["source_sha256"]
    try:
        job = bq.get_job(job_id)
    except NotFound:
        with args.source.open("rb") as stream:
            job = bq.load_table_from_file(
                stream,
                name,
                job_id=job_id,
                job_config=bigquery.LoadJobConfig(
                    source_format="PARQUET",
                    write_disposition="WRITE_EMPTY",
                    schema=item.schema,
                    labels=labels,
                ),
            )
    if (
        not isinstance(job, bigquery.LoadJob)
        or str(job.destination) != name
        or job.labels != labels
    ):
        raise ValueError("source load job collision")
    job.result(timeout=900)
    if bq.get_table(name).num_rows != pq.read_metadata(args.source).num_rows:
        raise ValueError("source load row count mismatch")
    print(json.dumps({**planned, "job_id": job.job_id, "status": "REGISTERED"}))


if __name__ == "__main__":
    main()
