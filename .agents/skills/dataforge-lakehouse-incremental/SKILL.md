---
name: dataforge-lakehouse-incremental
description: Build or review DataForge incremental extraction (updated_at and change_seq watermarks), partitioned bronze with manifests, partition-scoped backfills, late, duplicate and out-of-order data, and the Parquet/Avro/ORC/Delta/Iceberg format lab.
---

# Incremental loads, backfill and table formats

1. Read `src/dataforge/incremental/*`, `docs/cloud/week5/*` and the PR #13 same-timestamp counterexample (`tests/learning/test_change_cursor_counterexample.py`) before changing any watermark semantics. Spark work runs only in Docker (local Java 23 is unsupported by Spark 3.5.x).
2. An `updated_at` extractor uses a composite watermark `(updated_at, pk)` with strict ordering, a lookback window for clock skew and late commits, and dedupe at merge on `(pk, updated_at[, change_seq])`. It must pass the PR #13 counterexample. `change_seq` stays the recommended path; document guarantees, failure modes and cost for both.
3. Bronze layout: `gs://<bucket>/<source>/<table>/dt=YYYY-MM-DD/part-*.parquet` plus a manifest (row count, sha256 per file, watermark range, run_id, generator profile and seed). Write files to a temp prefix and write the manifest last, so readers never see a half-written partition.
4. Idempotency: rerunning the same window produces identical manifests and identical per-partition row hashes (NO_OP). This is a test, not a claim.
5. Backfill CLI: `dataforge backfill --from --to [--dry-run]`. Partition-scoped overwrite, bounded concurrency, resumable through a checkpoint. Dry-run prints partitions and estimated bytes. The receipt records partitions touched, bytes billed and duration. A concurrency guard (Airflow pool, `max_active_runs=1` or a partition lock) prevents the backfill and the daily DAG from writing the same partitions at the same time; a test proves a concurrent write is refused.
6. Mandatory fixtures: late update (D-3), exact duplicate, same timestamp with different values, out-of-order arrival, delete tombstone, and a schema-additive column.
7. Format lab: the existing Spark lab image has Delta but no Iceberg or Avro jars; extend it with pinned `iceberg-spark-runtime` and `spark-avro` versions matching the Spark/Scala build. Write the same slice to Parquet, Avro, ORC, Delta and Iceberg. Measure file size, write time, read time and predicate pushdown. Show schema evolution (add a column; Iceberg rename by column ID), time travel (Delta `versionAsOf`, Iceberg snapshot) and compaction before/after. Iceberg uses a local Hadoop catalog unless the owner approves BigLake.
8. Numbers follow `dataforge-perf-finops`: method, n runs, median, hardware. No speedup claim without a measured baseline.
9. Cloud writes follow `dataforge-gcp-guardrails` (preflight, labels, bytes cap, TTL).
