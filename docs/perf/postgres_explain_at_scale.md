# PostgreSQL EXPLAIN at commerce scale

Status: **COMPLETE**. [Machine-readable summary](../evidence/m2/pg_explain_summary.json).

Two VM instances of the same n2-standard-8 shape are separate measurement environments. VM1 finished V0-V2; its V3 stopped after two queries and V4 never started at the deadline. Those incomplete samples are excluded. VM2 reran V0 and completed V3/V4. VM2 V0 is materially faster for several queries, so cross-machine speedups would be misleading. Each median uses five samples from one instance. Every speedup below uses the V0 baseline measured on that same instance. No VM1/VM2 samples are pooled.

Dataset: synthetic seed42,64,489,240 logical raw rows,4,000,000 orders,20,202,632 item lines; manifest `3912c87f93595bd775eaa6728260962ef375e898c59c08441a7962f451074ae1`. [Generator receipts](../evidence/m2/generator_runs.json).

## Environment and method

Both machines:8vCPU,32GiB RAM,Debian12,200GiB pd-ssd,PostgreSQL16.14 pinned image. Default shared_buffers128MB,work_mem4MB,effective_cache_size4GB,max_parallel_workers_per_gather2,jit=on. Container shm8GiB is a runtime limit, documented in [ADR0012](../adr/0012-postgres-container-shared-memory.md).

VACUUM ANALYZE before measurement; warm cache,no flush;2warmups,n=5 EXPLAIN(ANALYZE,BUFFERS,FORMAT JSON). Independent result query hash must equal the same-machine V0.900s timeout is retained and censors exact median/speedup; a correctness timeout fails closed. Raw plans are retained; planned and executed partition names are derived separately, Actual Loops>0 means executed. Subplans Removed is summed across plan nodes.

V0 baseline,V1 customer B-tree,V2 delivered partial index,V3 sales covering index,V4 monthly order-item partitioning. [Design SQL](../../sql/performance/m2/).

## Legacy queries: median ms (min-max)

An incomplete state has no published median, even if some queries finished. Legacy q10 filters January2022 and returns0rows on the v2 range; it supports no speedup claim. Supplementary q10b below filters November2024 including11/11 and must return rows.

### VM1 - separate V0 baseline

| Query | V0 | V1 | V2 |
|---|---:|---:|---:|
| q01_monthly_growth | 3333.00 (3322.39-3349.12); 1.000x | 3350.84 (3340.04-3361.34); 0.995x | 3381.12 (3352.57-3389.43); 0.986x |
| q02_category_top_products | 4878.31 (4856.31-4906.36); 1.000x | 4904.70 (4897.86-4969.88); 0.995x | 4952.03 (4915.91-5219.65); 0.985x |
| q03_new_vs_returning | 41053.04 (40148.31-41591.06); 1.000x | 128712.02 (128556.94-133830.15); 0.319x | 119780.10 (117944.91-120498.64); 0.343x |
| q04_return_rates | 7329.20 (7221.90-7563.65); 1.000x | 7066.20 (6982.09-7205.06); 1.037x | 7138.11 (7012.27-7195.27); 1.027x |
| q05_delivery_p90 | 3577.34 (3515.32-3660.78); 1.000x | 3440.48 (3412.30-3458.98); 1.040x | 3423.55 (3413.03-3434.03); 1.045x |
| q06_customer_lifetime | 27853.81 (27665.36-28866.25); 1.000x | 100349.60 (97170.15-101709.31); 0.278x | 28019.83 (27470.29-28808.07); 0.994x |
| q07_cohort_retention | 35343.89 (35275.86-37164.82); 1.000x | 38835.13 (37350.71-39297.54); 0.910x | 31480.47 (31392.26-32113.03); 1.123x |
| q08_order_payment_reconciliation | 34986.77 (34720.64-36795.72); 1.000x | 35859.47 (35305.96-36477.44); 0.976x | 34917.54 (33992.51-35217.04); 1.002x |
| q09_inventory_stock_risk | 2067.72 (2052.82-2082.79); 1.000x | 2101.30 (2073.96-2108.87); 0.984x | 2063.92 (2046.19-2082.39); 1.002x |
| q10_explain_performance | 0 rows; no speed-up claim | 0 rows; no speed-up claim | 0 rows; no speed-up claim |

Cells show median ms (min-max); ratio uses this table's own V0 only.

### VM2 - separate V0 baseline

| Query | V0 | V3 | V4 |
|---|---:|---:|---:|
| q01_monthly_growth | 3134.31 (3120.83-3163.41); 1.000x | 3143.88 (3135.01-3159.60); 0.997x | 3520.14 (3508.33-3533.49); 0.890x |
| q02_category_top_products | 4004.38 (3997.86-4025.33); 1.000x | 3982.55 (3977.96-3993.46); 1.005x | 4456.81 (4436.30-4470.09); 0.898x |
| q03_new_vs_returning | 32354.10 (32026.07-32967.17); 1.000x | 33510.14 (33100.04-34049.20); 0.966x | 35840.84 (34533.18-36982.17); 0.903x |
| q04_return_rates | 5619.74 (5607.44-5657.66); 1.000x | 6201.37 (6099.07-6320.79); 0.906x | 6900.01 (6674.73-6907.10); 0.814x |
| q05_delivery_p90 | 2753.89 (2742.64-2768.12); 1.000x | 2812.11 (2807.82-2827.59); 0.979x | 2774.41 (2755.06-2802.34); 0.993x |
| q06_customer_lifetime | 23494.79 (23456.93-23564.94); 1.000x | 24316.79 (23968.74-24683.32); 0.966x | 24305.97 (24203.20-24312.13); 0.967x |
| q07_cohort_retention | 28670.64 (28303.64-29390.77); 1.000x | 29398.64 (29296.89-29709.99); 0.975x | 30007.59 (29828.35-30389.99); 0.955x |
| q08_order_payment_reconciliation | 25385.91 (25218.80-26077.72); 1.000x | 25306.74 (25215.76-25873.94); 1.003x | 34209.20 (34082.80-34456.92); 0.742x |
| q09_inventory_stock_risk | 1657.75 (1655.01-1661.82); 1.000x | 1655.94 (1651.62-1679.68); 1.001x | 2467.91 (2451.10-2476.40); 0.672x |
| q10_explain_performance | 0 rows; no speed-up claim | 0 rows; no speed-up claim | 0 rows; no speed-up claim |

Cells show median ms (min-max); ratio uses this table's own V0 only.

## Supplementary q10b: all samples and baselines on VM2

| State | Rows | Median ms (min-max) | Speedup vs VM2 V0 | Planned / executed partitions |
|---|---:|---:|---:|---|
| V0 | 10 | 150.54 (149.45-152.77) | 1.000x | 0 / 0 |
| V1 | 10 | 150.26 (149.56-151.01) | 1.002x | 0 / 0 |
| V2 | 10 | 150.41 (147.79-150.89) | 1.001x | 0 / 0 |
| V3 | 10 | 109.61 (108.86-109.76) | 1.373x | 0 / 0 |
| V4 | 10 | 117.70 (117.46-118.23) | 1.279x | 1 / 1 |

## Plan notes and storage costs

### V0 (VM1)

- q01_monthly_growth: WindowAgg, Subquery Scan.
- q02_category_top_products: Incremental Sort, WindowAgg.
- q03_new_vs_returning: Aggregate, Gather Merge.
- q04_return_rates: Sort, Aggregate.
- q05_delivery_p90: Sort, Aggregate.
- q06_customer_lifetime: Limit, Sort.
- q07_cohort_retention: Aggregate, Sort.
- q08_order_payment_reconciliation: Limit, Gather Merge.
- q09_inventory_stock_risk: Limit, Sort.
- q10_explain_performance: Limit, Sort.

### V1 (VM1)

- q01_monthly_growth: WindowAgg, Subquery Scan.
- q02_category_top_products: Incremental Sort, WindowAgg.
- q03_new_vs_returning: Aggregate, Sort.
- q04_return_rates: Sort, Aggregate.
- q05_delivery_p90: Sort, Aggregate.
- q06_customer_lifetime: Limit, Sort.
- q07_cohort_retention: Aggregate, Sort.
- q08_order_payment_reconciliation: Limit, Gather Merge.
- q09_inventory_stock_risk: Limit, Sort.
- q10_explain_performance: Limit, Sort.

Index bytes: 142499840; build seconds: 9.491.

### V2 (VM1)

- q01_monthly_growth: WindowAgg, Subquery Scan.
- q02_category_top_products: Incremental Sort, WindowAgg.
- q03_new_vs_returning: Aggregate, Sort.
- q04_return_rates: Sort, Aggregate.
- q05_delivery_p90: Sort, Aggregate.
- q06_customer_lifetime: Limit, Sort.
- q07_cohort_retention: Aggregate, Sort.
- q08_order_payment_reconciliation: Limit, Gather Merge.
- q09_inventory_stock_risk: Limit, Sort.
- q10_explain_performance: Limit, Sort.

Index bytes: 203866112; build seconds: 10.267.

### V3 (VM2)

- q01_monthly_growth: WindowAgg, Subquery Scan.
- q02_category_top_products: Incremental Sort, WindowAgg.
- q03_new_vs_returning: Aggregate, Gather Merge.
- q04_return_rates: Sort, Aggregate.
- q05_delivery_p90: Sort, Aggregate.
- q06_customer_lifetime: Limit, Sort.
- q07_cohort_retention: Aggregate, Sort.
- q08_order_payment_reconciliation: Limit, Gather Merge.
- q09_inventory_stock_risk: Limit, Sort.
- q10_explain_performance: Limit, Sort.

Index bytes: 637157376; build seconds: 11.032.

### V4 (VM2)

- q01_monthly_growth: WindowAgg, Subquery Scan.
- q02_category_top_products: Incremental Sort, WindowAgg.
- q03_new_vs_returning: Aggregate, Gather Merge.
- q04_return_rates: Sort, Aggregate.
- q05_delivery_p90: Sort, Aggregate.
- q06_customer_lifetime: Limit, Sort.
- q07_cohort_retention: Aggregate, Sort.
- q08_order_payment_reconciliation: Limit, Gather Merge.
- q09_inventory_stock_risk: Limit, Sort.
- q10_explain_performance: Limit, Sort.

baseline_inventory:

- Index fct_item_order_date_idx: CREATE INDEX fct_item_order_date_idx ON dw.fct_order_item USING btree (order_date_key).
- Index fct_item_order_idx: CREATE INDEX fct_item_order_idx ON dw.fct_order_item USING btree (order_id).
- Index fct_item_product_idx: CREATE INDEX fct_item_product_idx ON dw.fct_order_item USING btree (product_key).
- Index fct_order_item_pkey: CREATE UNIQUE INDEX fct_order_item_pkey ON dw.fct_order_item USING btree (order_item_id).
- Constraint fct_order_item_pkey: PRIMARY KEY (order_item_id).

partitioned_inventory:

- Index fct_order_item_m2_v4_pkey: CREATE UNIQUE INDEX fct_order_item_m2_v4_pkey ON ONLY dw.fct_order_item USING btree (order_item_id, order_date_key).
- Index m2_v4_fct_item_order_date_idx: CREATE INDEX m2_v4_fct_item_order_date_idx ON ONLY dw.fct_order_item USING btree (order_date_key).
- Index m2_v4_fct_item_order_idx: CREATE INDEX m2_v4_fct_item_order_idx ON ONLY dw.fct_order_item USING btree (order_id).
- Index m2_v4_fct_item_product_idx: CREATE INDEX m2_v4_fct_item_product_idx ON ONLY dw.fct_order_item USING btree (product_key).
- Constraint fct_order_item_m2_v4_pkey: PRIMARY KEY (order_item_id, order_date_key).

Partition build and relation sizes are in the summary; before/after count and fulfilled-sales totals are reconciled. The composite PK(order_item_id,order_date_key) preserves the ID-leading path but is weaker than the baseline ID-only uniqueness constraint. Global count(DISTINCT order_item_id)=count(*) is checked on the copy before swap.


### VM2 baseline inventory

- CREATE INDEX fct_item_order_date_idx ON dw.fct_order_item USING btree (order_date_key).
- CREATE INDEX fct_item_order_idx ON dw.fct_order_item USING btree (order_id).
- CREATE INDEX fct_item_product_idx ON dw.fct_order_item USING btree (product_key).
- CREATE UNIQUE INDEX fct_order_item_pkey ON dw.fct_order_item USING btree (order_item_id).
- PRIMARY KEY (order_item_id).

## Load and checks

VM1 original validation+load approximately3736.77s from launcher to receipt; COPY inner sum62.26s,dedupe1608.22s. These scopes differ. Raw relation/index bytes7,792,640,000. After the shm failure,the original successful load was reused on the same volume only after exact counts of all18tables matched manifest and load receipt. The failed mart/check transaction rolled back. Rebuilt marts377.046s; applicable checks passed. Direct-COPY audit checks are explicitly inapplicable because no ingestion load-run records are written. VM2 load/mart timings are reported separately in its receipts.


VM2 validation+load wall time: 2,804 seconds (02:25:52-03:12:36 ICT); mart rebuild: 321.58 seconds. Every table count in VM2 load receipt equals VM1 and the manifest.

| Table | Rows | VM1 COPY / dedupe s | VM2 COPY / dedupe s | VM2 relation+index bytes |
|---|---:|---:|---:|---:|
| customer_changes | 480,000 | 0.781 / 29.845 | 0.589 / 21.683 | 51,945,472 |
| customer_segments | 480,000 | 0.529 / 3.437 | 0.398 / 2.588 | 44,277,760 |
| customers | 400,000 | 0.331 / 2.869 | 0.249 / 2.108 | 39,337,984 |
| geography | 8 | 0.001 / 0.007 | 0.001 / 0.004 | 32,768 |
| inventory | 3,655,000 | 2.596 / 21.301 | 1.986 / 17.407 | 340,779,008 |
| order_changes | 8,028,091 | 13.614 / 56.746 | 11.145 / 49.527 | 909,516,800 |
| order_items | 20,202,632 | 19.884 / 177.238 | 14.955 / 142.537 | 2,510,225,408 |
| order_promotions | 477,797 | 0.293 / 30.403 | 0.210 / 22.418 | 59,506,688 |
| orders | 4,000,000 | 3.858 / 32.469 | 2.904 / 26.926 | 470,867,968 |
| payments | 4,955,618 | 6.194 / 38.589 | 4.708 / 31.300 | 634,118,144 |
| product_sellers | 10,000 | 0.008 / 0.648 | 0.006 / 0.471 | 1,335,296 |
| products | 5,000 | 0.008 / 0.027 | 0.006 / 0.021 | 598,016 |
| promotions | 30 | 0.020 / 0.062 | 0.010 / 0.036 | 32,768 |
| returns | 696,005 | 0.859 / 4.097 | 0.651 / 3.188 | 85,893,120 |
| sellers | 50 | 0.001 / 0.003 | 0.001 / 0.002 | 32,768 |
| shipment_items | 17,377,405 | 8.304 / 1184.189 | 6.062 / 927.252 | 2,162,737,152 |
| shipments | 3,715,756 | 4.945 / 26.175 | 3.713 / 21.391 | 480,813,056 |
| weather_daily | 5,848 | 0.033 / 0.111 | 0.019 / 0.072 | 589,824 |


### Supplementary scan paths and measured storage

| State | Scan nodes in measured run 1 | Heap fetches | Shared hit / read median | Added index bytes / build s |
|---|---|---:|---:|---|
| V0 | Bitmap Heap Scan, Bitmap Index Scan | N/A | 13,978 / 0 | baseline |
| V1 | Bitmap Heap Scan, Bitmap Index Scan | N/A | 13,978 / 0 | 142,499,840 / 7.358 |
| V2 | Bitmap Heap Scan, Bitmap Index Scan | N/A | 13,978 / 0 | 203,866,112 / 7.862 |
| V3 | Index Only Scan | 0 | 230,000 / 0 | 637,157,376 / 11.536 |
| V4 | Seq Scan | N/A | 544 / 12,653 | partition rebuild |

The q10b V4 copy/swap built in 193.034s, with 33.523s for secondary index creation. Total partition relation+index storage is 4,264,394,752 bytes versus 4,019,871,744 at its VM2 baseline. V4 executed only the November2024 partition. Its measured reads were nonzero despite warm-ups: warm-cache procedure does not imply every page stays in shared buffers. Index-only eligibility does not guarantee heap-free execution; the table reports actual heap fetches only when the node exposes that field. Other scans show N/A; the V0 bitmap scan instead reports 4,940 exact heap blocks in measured run 1. Secondary-index state storage receipts were taken after dropping the experimental index, so add its separately recorded bytes to estimate treatment storage.

## Interpretation and limits

For the nonempty q10b window, V3 median is 109.611 ms versus VM2 baseline 150.542 ms (1.373x), and V4 is 117.705 ms (1.279x). This bounded query improvement does not carry over to the complete workload: the V1/V2 indexes caused large regressions on some analytical joins. Index maintenance increases write and storage cost; only build latency/size were measured, not steady-state ingestion overhead. A targeted index can worsen other queries by changing join/access paths; keep all-query measurements, including regressions. Partition pruning helps only with usable date constraints. An empty legacy predicate cannot establish either covering-index or partition benefit. Inspect q10b execution paths and heap/buffer activity before attributing causality.

The [100K-order baseline](../performance_benchmark.md) uses different hardware,data and cardinality; absolute timing comparison is contextual, not a controlled scaling experiment. For M3,retain correctness guards and select indexes for actual predicates. For M6,measure scan/cost on the chosen engine before adding distributed processing.

## Reproduce

```bash
.venv/bin/python scripts/m2_load_postgres.py --source .local/m2/data/large-seed42 --database m2_scale
.venv/bin/python scripts/m2_pg_scale.py --action build-marts --output marts.json
.venv/bin/python scripts/m2_pg_scale.py --action matrix --output matrix_results.json
.venv/bin/python scripts/m2_pg_scale.py --action matrix --supplementary-only --output q10b/matrix_results.json
```

Loader requires empty raw tables. Recovery uses --states V0 plus only incomplete variants; supplementary mode always requires all five states. Follow default server settings,pinned image and shm limit.

## Teardown and cost

Both batch databases were dropped and both VMs, auto-delete disks and two temporary firewall rules were removed. Final listings were empty; project SSH keys were absent. The 12-hour DELETE TTL was a backstop, not the cleanup mechanism.

The two runs total 13.6392 hours. Estimated VM+SSD+IPv4 subtotal is $6.00 USD; actual billing is unverified. Network transfer, taxes, credits and discounts are excluded. See the [cost ledger](../finops/cost_ledger.md) for rates, timestamps and calculation.
