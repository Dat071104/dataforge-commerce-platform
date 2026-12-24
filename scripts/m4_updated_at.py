"""Publish one verified VM Parquet extraction into provenance-bound M4 objects."""
from __future__ import annotations

import argparse
import hashlib
import json
import subprocess
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any

from dataforge.incremental.updated_at import SourceRow, rows_hash

DEADLINE = datetime(2027, 1, 2, tzinfo=timezone.utc)
LABELS = {"team": "dataforge", "phase": "m4", "managed_by": "dataforge",
          "purpose": "updated-at", "ttl": "2027-01-02"}
FIELDS = "pk,updated_at,business_date,amount,status,is_deleted"


def verify_recorded_object(blob: Any, expected: dict[str, Any], payload: bytes) -> None:
    """Read-only replay check; missing recorded objects never gain new provenance."""
    from google.api_core.exceptions import NotFound

    try:
        blob.reload()
    except NotFound as exc:
        raise ValueError("recorded transport object disappeared; refusing recreation") from exc
    if (str(blob.generation) != expected["generation"]
            or blob.time_created.isoformat() != expected["created"]
            or blob.download_as_bytes(if_generation_match=int(blob.generation)) != payload):
        raise ValueError("recorded immutable object provenance/content changed")


def main() -> None:
    import pyarrow.parquet as pq  # type: ignore[import-untyped]
    from google.api_core.exceptions import NotFound, PreconditionFailed
    from google.cloud import bigquery
    from google.cloud.storage import Client as StorageClient  # type: ignore[import-untyped]

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--parquet", type=Path, required=True)
    parser.add_argument("--provenance", type=Path, required=True)
    parser.add_argument("--receipt", type=Path, required=True)
    parser.add_argument("--execute", action="store_true")
    parser.add_argument("--fail-after", choices=["upload", "load", "publish"])
    args = parser.parse_args()
    code_sha = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
    if args.execute and subprocess.run(
        ["git", "diff", "HEAD", "--quiet", "--", "scripts/m4_updated_at.py",
         "src/dataforge/incremental/updated_at.py"], check=False,
    ).returncode:
        raise ValueError("commit reviewed controller/core before live execution")
    record = json.loads(args.parquet.with_suffix(".json").read_text(encoding="utf-8"))
    parquet_bytes = args.parquet.read_bytes()
    if hashlib.sha256(parquet_bytes).hexdigest() != record["parquet_sha256"]:
        raise ValueError("Parquet bytes differ from extraction receipt")
    extracted = [SourceRow(**row) for row in pq.read_table(args.parquet).to_pylist()]
    if rows_hash(extracted) != record["row_hash"] or len(extracted) != record["row_count"]:
        raise ValueError("typed Parquet controls differ")
    if record["source_identity"] != "dataforge-m4-payments-v1":
        raise ValueError("unapproved source")
    if any(not (datetime(2024, 1, 1).date() <= row.business_date
                <= datetime(2025, 12, 31).date()) for row in extracted):
        raise ValueError("business date outside approved fixture")
    identity = hashlib.sha256(json.dumps(record, sort_keys=True,
                                        separators=(",", ":")).encode()).hexdigest()
    target = json.loads(Path("docs/cloud/target.json").read_text(encoding="utf-8"))
    creation = json.loads(Path("codex/runs/M3/creation_record.json").read_text(encoding="utf-8"))
    project = target["project_id"]
    dataset = f"{project}.m3_dev"
    bucket_name = creation["bucket"]["id"]
    current = f"{dataset}.m4_payments_current"
    checkpoint = f"{dataset}.m4_payments_checkpoint"
    stage = f"{dataset}.m4_payments_stage_{identity[:24]}"
    extraction_day = datetime.fromisoformat(record["extraction_day"]).date().isoformat()
    prefix = f"m4/m4-20261203/{identity}/dt={extraction_day}"
    # Persist the exact write plan before the first mutation; the plan alone is
    # not adoption authority for objects which already exist.
    plan = {"source_identity": record["source_identity"], "tables": [current, checkpoint, stage],
            "bucket": bucket_name, "objects": [f"{prefix}/batch.parquet",
                                                   f"{prefix}/manifest.json"],
            "deadline": DEADLINE.isoformat(), "identity": identity}
    args.receipt.parent.mkdir(parents=True, exist_ok=True)
    args.receipt.with_suffix(".plan.json").write_text(json.dumps(plan, indent=2), encoding="utf-8")
    if not args.execute:
        return
    if datetime.now(timezone.utc) >= DEADLINE:
        raise ValueError("approved retention deadline expired")
    provenance: dict[str, Any] = {"tables": {}, "objects": {}}
    if args.provenance.exists():
        provenance = json.loads(args.provenance.read_text(encoding="utf-8"))
    bq = bigquery.Client(project=project, location="us-central1")
    st = StorageClient(project=project)
    ds = bq.get_dataset(dataset)
    bucket = st.get_bucket(bucket_name)
    if ds.created != datetime.fromisoformat(creation["dataset"]["created"]):
        raise ValueError("M3 dataset creation provenance mismatch")
    if bucket.time_created != datetime.fromisoformat(creation["bucket"]["created"]):
        raise ValueError("M3 bucket creation provenance mismatch")

    def save() -> None:
        args.provenance.write_text(json.dumps(provenance, indent=2), encoding="utf-8")

    schema = [bigquery.SchemaField("pk", "STRING", mode="REQUIRED"),
              bigquery.SchemaField("updated_at", "TIMESTAMP", mode="REQUIRED"),
              bigquery.SchemaField("business_date", "DATE", mode="REQUIRED"),
              bigquery.SchemaField("amount", "NUMERIC"),
              bigquery.SchemaField("status", "STRING"),
              bigquery.SchemaField("is_deleted", "BOOL", mode="REQUIRED")]

    def table(name: str, fields: list[Any]) -> Any:
        try:
            existing = bq.get_table(name)
        except NotFound:
            if name in provenance["tables"]:
                raise ValueError("recorded table disappeared; refuse replacement") from None
            item = bigquery.Table(name, schema=fields)
            item.expires = DEADLINE
            item.labels = LABELS
            item.description = "Synthetic isolated M4 timestamp lab; no original M3 output."
            existing = bq.create_table(item)
            provenance["tables"][name] = {"created": existing.created.isoformat(),
                                            "expires": existing.expires.isoformat()}
            save()
        expected = provenance["tables"].get(name)
        if (not expected or existing.created.isoformat() != expected["created"]
                or existing.expires != DEADLINE or existing.labels != LABELS):
            raise ValueError("table collision or changed original provenance")
        return existing

    table(current, schema)
    table(checkpoint, [bigquery.SchemaField("batch_id", "STRING"),
                       bigquery.SchemaField("upper_timestamp", "TIMESTAMP"),
                       bigquery.SchemaField("cursor_pk", "STRING"),
                       bigquery.SchemaField("row_hash", "STRING")])
    table(stage, schema)
    for name, payload in [(plan["objects"][0], parquet_bytes),
                          (plan["objects"][1], json.dumps(record, sort_keys=True).encode())]:
        blob = bucket.blob(name)
        expected = provenance["objects"].get(name)
        if expected is not None:
            verify_recorded_object(blob, expected, payload)
            continue
        try:
            blob.upload_from_string(payload, if_generation_match=0)
            blob.reload()
            provenance["objects"][name] = {"generation": str(blob.generation),
                                             "created": blob.time_created.isoformat()}
            save()
        except PreconditionFailed:
            blob.reload()
            expected = provenance["objects"].get(name)
            if (not expected or str(blob.generation) != expected["generation"]
                    or blob.download_as_bytes(if_generation_match=int(blob.generation)) != payload):
                raise ValueError("GCS collision or conflicting immutable content") from None
    if args.fail_after == "upload":
        raise RuntimeError("INJECTED_AFTER_UPLOAD")
    load_id = f"m4_updated_at_load_{identity}"
    try:
        load = bq.get_job(load_id)
    except NotFound:
        config = bigquery.LoadJobConfig(schema=schema, source_format="PARQUET",
                                        write_disposition="WRITE_EMPTY", labels=LABELS)
        load = bq.load_table_from_uri(f"gs://{bucket_name}/{plan['objects'][0]}", stage,
                                      job_id=load_id, job_config=config)
    if (not isinstance(load, bigquery.LoadJob) or load.destination is None
            or str(load.destination) != stage or load.labels != LABELS
            or load.source_uris != [f"gs://{bucket_name}/{plan['objects'][0]}"]):
        raise ValueError("load job identity collision")
    load.result(timeout=900)
    if args.fail_after == "load":
        raise RuntimeError("INJECTED_AFTER_LOAD")
    jobs: list[dict[str, Any]] = []

    def query(sql: str, job_id: str | None = None) -> list[Any]:
        config = bigquery.QueryJobConfig(maximum_bytes_billed=50 * 1024**3, labels=LABELS)
        if job_id:
            try:
                job = bq.get_job(job_id)
            except NotFound:
                job = bq.query(sql, job_id=job_id, job_config=config, job_retry=None)
        else:
            job = bq.query(sql, job_config=config)
        if not isinstance(job, bigquery.QueryJob) or job.query != sql or job.labels != LABELS:
            raise ValueError("query job identity collision")
        output = list(job.result(timeout=900))
        jobs.append({"job_id": job.job_id, "processed": job.total_bytes_processed,
                     "billed": job.total_bytes_billed, "slot_ms": job.slot_millis})
        return output

    merge_sql = f"""BEGIN TRANSACTION;
    ASSERT NOT EXISTS(SELECT pk FROM `{stage}` GROUP BY pk HAVING COUNT(*)>1)
      AS 'duplicate stage keys';
    ASSERT NOT EXISTS(SELECT 1 FROM `{stage}` s JOIN `{current}` t USING(pk)
      WHERE s.updated_at=t.updated_at AND TO_JSON_STRING(s)!=TO_JSON_STRING(t))
      AS 'conflicting equal versions';
    MERGE `{current}` t USING `{stage}` s ON t.pk=s.pk
    WHEN MATCHED AND s.updated_at>t.updated_at THEN UPDATE SET
      updated_at=s.updated_at,business_date=s.business_date,amount=s.amount,
      status=s.status,is_deleted=s.is_deleted
    WHEN NOT MATCHED THEN INSERT ({FIELDS}) VALUES
      (s.pk,s.updated_at,s.business_date,s.amount,s.status,s.is_deleted);
    COMMIT TRANSACTION;"""
    query(merge_sql, f"m4_updated_at_publish_{identity}")
    warehouse_rows = query(
        f"SELECT {FIELDS} FROM `{current}` WHERE business_date "
        "BETWEEN DATE '2024-01-01' AND DATE '2025-12-31'")
    final = []
    for warehouse_row in warehouse_rows:
        values = dict(warehouse_row.items())
        amount = values["amount"]
        if amount is not None:
            # BigQuery's NUMERIC wire representation can have scale nine.
            # Reject fractional-cent loss before restoring the source scale.
            normalized = amount.quantize(Decimal("0.01"))
            if normalized != amount:
                raise ValueError("warehouse value would lose fractional cents")
            values["amount"] = normalized
        final.append(SourceRow(**values))
    if len({row.pk for row in final}) != len(final):
        raise ValueError("duplicate published current keys")
    final_hash = rows_hash(final)
    if len(final) != record["full_count"] or final_hash != record["full_hash"]:
        raise ValueError("full source/published typed controls mismatch")
    if args.fail_after == "publish":
        raise RuntimeError("INJECTED_AFTER_PUBLISH_BEFORE_CHECKPOINT")
    # Inputs are generated locally and normalized before interpolation. The
    # cursor key below is hex-encoded to avoid accepting SQL from source values.
    last = max(extracted, key=lambda row: (row.updated_at, row.pk)) if extracted else None
    if last:
        pk_hex = last.pk.encode().hex()
        query(f"""MERGE `{checkpoint}` t USING (SELECT '{identity}' batch_id,
          TIMESTAMP('{last.updated_at.isoformat()}') upper_timestamp,
          CAST(FROM_HEX('{pk_hex}') AS STRING) cursor_pk,'{final_hash}' row_hash) s
          ON t.batch_id=s.batch_id WHEN NOT MATCHED THEN INSERT ROW""",
              f"m4_updated_at_checkpoint_{identity}")
    receipt = {"status": "VERIFIED", "batch_id": identity, "rows": len(final),
               "headSha": code_sha, "source_receipt": record,
               "controller_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
               "row_hash": final_hash, "load_job": load_id, "jobs": jobs,
               "cursor": None if last is None else {"updated_at": last.updated_at.isoformat(),
                                                      "pk": last.pk}}
    args.receipt.write_text(json.dumps(receipt, indent=2), encoding="utf-8")


if __name__ == "__main__":
    main()
