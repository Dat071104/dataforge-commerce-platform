# Unit costs from measured workloads

## Question and method

What do the observed soak runs, a bounded backfill and the performance experiments cost at list prices? These are gross **estimates**, not invoices. Usage observations and calculations are in the [receipt](../evidence/m6/unit_costs.json); source experiments are linked below. Prices and usage have different observation dates. Free allowances, credits, taxes and shared workloads are excluded. On-demand analysis is assumed, not verified against billing export.

## Daily soak: D0 and D1

For each scheduled run, join its `job_ids_json` in `m_soak_dq.run_metadata` to regional `INFORMATION_SCHEMA.JOBS_BY_PROJECT`, excluding SCRIPT parents; children are counted only if their IDs appear in the metadata. Both metadata rows report SUCCESS. Their recorded 262,144,000 billed bytes each differ from the 178,257,920 bytes matched to non-SCRIPT jobs (19 matching job IDs per run, including non-query jobs); 0 of the 19 carries `phase=m5`. A phase-label-only query finds no linked jobs, so using that filter would undercount. The matched jobs are run-attributed by explicit metadata IDs, not by project-wide traffic. Unmatched child jobs or jobs not recorded in metadata may exist; the figures are partial, not reconciled billing. Known structural sources of the 262,144,000 vs 178,257,920 B/day gap include unlabeled M5 query jobs, upstream propagation of only a single job ID per upstream, exclusion of the SCRIPT transaction parent, and unrecorded metadata/checkpoint reads; both figures remain partial and unreconciled. A separate M5-labelled daily-check query on D1 is operational overhead, not attributed to the DAG run.

| Component, USD estimate | D0, 2026-12-10 | D1, 2026-12-11 | Basis |
|---|---:|---:|---|
| BigQuery matched jobs | 0.001013 | 0.001013 | 178,257,920 bytes × $6.25/TiB |
| VM compute | 0.201034 | 0.201034 | Scheduled three-hour window, not measured uptime |
| Cloud Run | 0.002571 | 0.002099 | 1 vCPU, 1 GiB; execution start-to-completion proxy 128.529 s / 104.938 s, not metered container lifetime |
| Disk | 0.197260 | 0.197260 | 60 GiB provisioned for 24 h, 730 h/month |
| NAT gateway and one IP | 0.153600 | 0.153600 | Forecast assumes one assigned VM and one IP for 24 h; actual assignment hours unknown |
| **Known/proxy subtotal** | **0.555478** | **0.555007** | Not a complete daily bill |

D2–D13: **pending**, not extrapolated actuals. Execution timestamps and job counts are observed; compute window, disk and NAT are modeled allocations. No traffic, logging, artifact/storage, API or other unmeasured costs are included. Cloud Run execution wall time is only a proxy and can differ from billable instance time. The [$0.85–$0.95/day forecast](cost_design.md) includes ~$0.15 miscellaneous and assumes 20 GiB/day BigQuery; partial subtotals above are lower but are not like-for-like actuals. The separate $2–$4 setup forecast is not allocated here.

## Backfill and input-normalized experiments

| Unit | Estimate | Scope and limitation |
|---|---:|---|
| One 30-day backfill | $0.021458 | 30 distinct successful SCRIPT parents, 3,774,873,600 billed bytes, 2,827 published rows in [M4 receipt](../evidence/m4/backfill_receipt.json). Parent totals include children; do not add child totals again. Excludes retries, setup, control queries, VM and storage. M4's whole-phase measured-component estimate was $1.189029, not the cost of this one backfill. Scope caveat: historical fix1 30-day execution; fix2 recheck was a minimal two-date validation, not a repeated 30-day run (historical estimate, not a fix2 thirty-day certification). |
| Spark default join / 1M input rows | $0.000073 | 12.760 s median, 20,222,836 input rows; provisioned VM + disk + IP rate, prorated to elapsed time. Excludes setup, warmups, other cells and minimum/rounding effects; [Spark results](../perf/spark_skew_and_tuning.md). |
| BigQuery experiment / 1M source rows | $0.017785 | $0.359297 query cost / 20.202632 million source rows; the **whole experiment**, including repeated scans and setup queries, not a production per-run price. Excludes 14-day storage forecast $0.333777. [Results](../perf/bigquery_partition_cluster.md). |

The forecast for all M6 was $0.936. M6.1 measured-component estimate $1.886080 plus M6.2 query estimate $0.359297 and M6.3 query estimate $0.000417 = $2.245794, plus M6.2 storage forecast $0.333777, or $2.579571 combined. This exceeds the original forecast by $1.643571, but mixes measured-usage estimates with a future storage forecast; omitted costs and invoice adjustments remain unknown. Five Spark VMs and multiple benchmark runs explain the changed scope; it is not a like-for-like variance analysis. M4's $1.189029 is the revised whole-phase estimate already reflected in the design, not a separate original forecast.

## Price basis

- BigQuery on-demand analysis $6.25/TiB, [pricing](https://cloud.google.com/bigquery/pricing), checked 2026-12-11; storage $0.000031507/GiB-hour, same source checked 2026-12-09.
- E2 standard 2 $0.06701142/hour, [Compute](https://cloud.google.com/products/compute/pricing/general-purpose), checked 2026-12-04 in the design. N2 standard 8 $0.388472/hour, [Compute](https://cloud.google.com/products/compute/pricing/general-purpose), checked 2026-12-09.
- Balanced disk $0.10/GiB-month (730 h/month), [disk pricing](https://cloud.google.com/compute/disks-image-pricing), checked 2026-12-04; SSD $0.000232877/GiB-hour, same source checked 2026-12-09; external IPv4 $0.005/hour, [VPC pricing](https://cloud.google.com/vpc/pricing), checked 2026-12-09.
- NAT $0.0014/assigned VM-hour, $0.005/IP-hour and $0.045/GiB, [NAT pricing](https://cloud.google.com/nat/pricing), checked 2026-12-11. Traffic is unmeasured and excluded.
- Cloud Run Jobs $0.000018/vCPU-second and $0.000002/GiB-second, [pricing](https://cloud.google.com/run/pricing), checked 2026-12-11.

## Reproduce

The receipt records inputs and formulas. For the observation query, after configuring the approved cloud session, run the read-only SQL in [unit_costs.sql](../perf/sql/unit_costs.sql) using Standard SQL, `maximum_bytes_billed=21474836480`, labels `team=dataforge,phase=m6,purpose=m6-unit-costs`, and location `us-central1`. Reconcile the job's own billed bytes to the M6 ledger. Respect the 08:55–10:15 ICT no-job window and 200 GiB cumulative cap. Do not rerun the independent M6.2 benchmark as part of this calculation.

```powershell
. .\scripts\enter_dataforge_cloud.ps1
Get-Content -Raw docs/perf/sql/unit_costs.sql | bq --location=us-central1 query --use_legacy_sql=false --maximum_bytes_billed=21474836480 --label=team:dataforge --label=phase:m6 --label=purpose:m6-unit-costs --format=prettyjson
```
