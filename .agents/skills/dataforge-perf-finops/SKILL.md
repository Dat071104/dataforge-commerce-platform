---
name: dataforge-perf-finops
description: Measure and report DataForge performance and cost honestly - benchmark protocol, Postgres EXPLAIN ANALYZE, Spark UI, skew, AQE, salting, caching and compaction, BigQuery bytes and slot metrics, unit costs and actual-vs-forecast tracking.
---

# Performance and FinOps evidence

1. Protocol: write the hypothesis first. Fix the dataset (generator profile + manifest SHA), hardware and configuration. Discard one warm-up run, then n >= 5 runs. Report median and p95 plus spread. Same data for baseline and treatment, one variable changed at a time.
2. Postgres: `VACUUM ANALYZE` before measuring. Save `EXPLAIN (ANALYZE, BUFFERS, SETTINGS)` output verbatim before and after each change (B-tree, partial, covering index, declarative partitioning). Note cache state (cold or warm).
3. Spark runs only in Docker (local Java 23 is unsupported by Spark 3.5.x). Enable event logs and run Spark History Server in Docker for real UI captures (`*_REAL.png`): jobs, stages, SQL plan, executors and the skewed task. Record shuffle read/write, spill, number of tasks and the max/median task time.
4. Skew study: compare default vs AQE `skewJoin` vs manual salting vs broadcast on the same skewed join. Explain each result from plans and metrics. W6 found broadcast 19.8% slower by median: state a hypothesis and test it, do not assert it.
5. Files and caching: target about 128 MB files. Measure the small-file effect and compaction (Delta `OPTIMIZE` + `ZORDER`, Iceberg `rewrite_data_files`). Measure cache vs no cache on iterative reuse and record the memory cost.
6. BigQuery: dry-run bytes, plus actual `total_bytes_billed` and `total_slot_ms` from `INFORMATION_SCHEMA.JOBS_BY_PROJECT` filtered by job labels. Compare unpartitioned, partitioned, and partitioned + clustered. Compare dbt incremental vs full refresh.
7. FinOps: unit cost = cost / 1M rows processed; cost per daily run; cost per backfill; actual vs forecast. Cite every unit price (official pricing page or Cloud Billing Catalog API, with the date). Label estimates until a billing export or invoice exists.
8. Report template (`docs/perf/*.md`, `docs/finops/*.md`): question, method, environment, results table, interpretation, limits, exact reproduce command.
9. Benchmark verifier subagent: re-run one benchmark from the written method only. Tolerance is ±15% on the median; otherwise explain the difference or fix the method.
10. Never publish an optimization percentage, throughput or cost figure that has no linked measurement.
