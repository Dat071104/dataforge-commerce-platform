# BigQuery partitioning, clustering, and dbt refresh

## Question

For the same 20.2 million row fact table, how do date partitioning and product/customer clustering affect billed bytes and query runtime? How does a bounded `insert_overwrite` dbt run compare with a full refresh?

## Method

The read-only source was `m3_dev.fct_order_line` (20,202,632 rows; 9,726,158,758 logical bytes). Three copies were materialized in `m6_perf`: unpartitioned; partitioned by `order_date`; and partitioned by `order_date` and clustered by `product_id, customer_id`. The clustering order puts the predicate used by the cluster-filter query first. The customer and product dimensions were read only by the join query.

Five representative queries cover a point lookup, seven-day date range, 90-day product filter, 30-day monthly aggregate, and 14-day dimension join. Each ran three times with query cache disabled, job label `phase=m6`, and `maximum_bytes_billed=20 GiB`. Results below come from `region-us-central1.INFORMATION_SCHEMA.JOBS_BY_PROJECT` and the dry-run plan. Values are MiB (1,048,576 bytes), slot-ms, and elapsed milliseconds. With three repetitions, reported p95 is the maximum observed value.

## Environment

The dataset is in `us-central1`, has labels including `phase=m6`, and uses a 14-day default table expiration. dbt 1.11.17 / dbt-bigquery 1.11.3 ran only from `D:\DATA_ENGINEER\_tools\dbtenv`. Its isolated OAuth profile routes writes to `m6_perf`, caps each query at 20 GiB, and sets the M6 job labels. The source remains in `m3_dev` and is not modified.

## Results

### Query cells

| Table layout | Query | Dry-run MiB | Billed MiB median / p95 | Slot-ms median / p95 | Elapsed-ms median / p95 |
|---|---|---:|---:|---:|---:|
| Unpartitioned | Point lookup | 924.80 | 925 / 925 | 4,129 / 4,188 | 706 / 771 |
| Unpartitioned | Date range | 546.41 | 547 / 547 | 2,727 / 4,023 | 278 / 634 |
| Unpartitioned | Product filter | 635.80 | 636 / 636 | 3,342 / 3,652 | 234 / 340 |
| Unpartitioned | Monthly aggregate | 675.69 | 676 / 676 | 2,299 / 2,416 | 263 / 290 |
| Unpartitioned | Dimension join | 3,040.18 | 3,041 / 3,041 | 49,528 / 49,733 | 993 / 1,073 |
| Partitioned | Point lookup | 1.13 | 10 / 10 | 11 / 12 | 116 / 141 |
| Partitioned | Date range | 6.05 | 10 / 10 | 57 / 74 | 167 / 187 |
| Partitioned | Product filter | 78.06 | 79 / 79 | 759 / 1,200 | 342 / 1,101 |
| Partitioned | Monthly aggregate | 27.73 | 28 / 28 | 255 / 324 | 152 / 164 |
| Partitioned | Dimension join | 95.04 | 96 / 96 | 692 / 762 | 258 / 284 |
| Partitioned + clustered | Point lookup | 1.13 | 10 / 10 | 12 / 12 | 111 / 153 |
| Partitioned + clustered | Date range | 6.05 | 10 / 10 | 78 / 103 | 148 / 158 |
| Partitioned + clustered | Product filter | 78.06 | 71 / 71 | 1,203 / 1,633 | 341 / 394 |
| Partitioned + clustered | Monthly aggregate | 27.73 | 28 / 28 | 251 / 340 | 178 / 183 |
| Partitioned + clustered | Dimension join | 95.04 | 96 / 96 | 600 / 819 | 334 / 400 |

For the dbt model, the median full-refresh run billed 4,675,600,384 bytes and used 871,708 slot-ms. The median incremental run billed 75,497,472 bytes and used 11,965 slot-ms. Summed job elapsed was 7,339 ms vs 2,809 ms; dbt CLI wall time was 27,022 ms vs 17,400 ms. Each result is `n=3`; the full-refresh p95/max billed bytes, slot-ms, summed job elapsed, and CLI wall time were 4,675,600,384; 947,153; 7,801 ms; and 42,303 ms. Incremental p95/max values were 75,497,472; 13,183; 2,908 ms; and 18,098 ms. The full per-run receipts and SQL are in the [results JSON](../evidence/m6/bigquery_partition_cluster_results.json), [query and CTAS SQL](sql/), and [dbt profile template](../../labs/bq_perf_dbt/profiles.yml.example).

The incremental model uses `insert_overwrite` on a fixed three-day `order_date` window (2025-12-29 through 2025-12-31). Its 75.5 MB per-run total includes the dbt-generated CTAS, SELECT, MERGE, and DROP statements; full refresh is a single CTAS. The incremental statement total is about 98.4% lower in billed bytes for this bounded window.

## Interpretation

Partitioning reduced billed bytes in all five queries. The point lookup and date-range query reached the observed 10 MiB billed floor even though their dry-run estimates were lower. The join fell from 3,041 MiB to 96 MiB billed. Clustering changed only the product-filter scan: 79 MiB to 71 MiB billed. Its median elapsed time was effectively unchanged (342 ms to 341 ms); the partitioned p95/max of 1,101 ms came from one slow sample, so the three-run sample does not establish a stable latency improvement.

The dbt comparison confirms lower job bytes and slot use for this three-day incremental slice. It does not establish correctness or savings for changed source data, a larger incremental window, or a production schedule. The SQL fixes the date range so the measured workload is repeatable.

## Cost and accounting

The private bytes ledger records 63,208,161,280 bytes billed (58.867 GiB) against the 200 GiB phase cap; the largest individual job billed 9,726,590,976 bytes, below the 20 GiB per-query limit. The InfoSchema result contains 72 completed job rows. The private ledger has 73 entries because it also retains one failed metadata-collection attempt billed at zero; this does not change the total.

At the official on-demand rate of $6.25/TiB, measured query usage is a **$0.359 gross estimate** before free tier, discounts, credits, and tax. The four retained tables total 33,853,977,032 logical bytes (31.529 GiB); at the active logical-storage rate of $0.000031507/GiB-hour for the 14-day TTL, storage is a **$0.334 forecast**. Combined query and storage estimate: **$0.693**. This is not invoice-settled. No free-tier credit is assumed because shared monthly usage is unknown. The input-normalized query estimate is $0.0178 per million source rows for this full experiment, not a production-run rate. See the [cost estimate receipt](../evidence/m6/bigquery_cost_estimate.json) and [M-plan cost ledger](../finops/cost_ledger.md). Rates checked 2026-12-09 on the [Google Cloud BigQuery pricing page](https://cloud.google.com/bigquery/pricing).

One duplicate metadata read was made while collecting the first full-refresh receipt; it is included in the ledger and did not rerun the dbt model. The collector now recognizes an identical captured run and avoids resubmitting its metadata query. A separate failed metadata attempt is recorded at zero billed bytes.

The owner later reported a separate follow-up `INFORMATION_SCHEMA` read failed for lack of permission. No IAM change was requested or made, and no replacement metadata query was run. This report uses the saved 72-row job-metrics receipt from the completed experiment. The known zero-billed metadata attempt was checked with `bq show -j`; it was an invalid timestamp parameter, not that separate permission failure. The missing permission limits any new post-run InfoSchema refresh, not the saved run-level measurements.

## Limits

- Part B specifies three repetitions; p95 is therefore the maximum of three samples, and latency percentiles are not stable estimates.
- The test covers one day, region, dataset, data snapshot, and query shape. It does not measure concurrency, cold starts, reservations, or long-running production workloads.
- The incremental run overwrites a fixed three-day window against an unchanged source snapshot; no new or corrected source rows were injected.
- Cost uses published on-demand and active logical-storage rates and table metadata, not a billing export. Shared free-tier use and invoice adjustments are unknown.
- `m6_perf` is retained with its 14-day table expiration until the owner accepts the M6 PR. Do not rerun CTAS into these tables or remove the dataset to reproduce this test.

## Reproduce

Use a fresh M6 worktree and an approved empty `m6_perf` scratch dataset after the current retained dataset lifecycle is complete. Never clear an existing dataset just to rerun the test. The runner reads its project and region from the configured target; no project identifier is embedded in the commands.

```powershell
. .\scripts\enter_dataforge_cloud.ps1
$python = '.\.venv\Scripts\python.exe'
& $python -m labs.bq_perf_m6.runner preflight
& $python -m labs.bq_perf_m6.runner create-dataset
& $python -m labs.bq_perf_m6.runner dryrun-ctas
& $python -m labs.bq_perf_m6.runner ctas
& $python -m labs.bq_perf_m6.runner sample
& $python -m labs.bq_perf_m6.runner dryrun-queries
& $python -m labs.bq_perf_m6.runner run-queries
foreach ($i in 1..3) { & .\scripts\run_m6_2_dbt.ps1 -RunType full_refresh -RunIndex $i }
foreach ($i in 1..3) { & .\scripts\run_m6_2_dbt.ps1 -RunType incremental -RunIndex $i }
& $python -m labs.bq_perf_m6.runner collect-stats
```

Each dbt command uses only `D:\DATA_ENGINEER\_tools\dbtenv\Scripts\dbt.exe`; the wrapper applies the `m6_perf`-only OAuth profile, 20 GiB query cap, labels, and per-run ledger reconciliation. Keep the 08:55–10:15 ICT no-job window and stop before the 200 GiB cumulative cap.
