# DataForge in Three Minutes

A guided path through what was built, what you can run yourself, and what is recorded evidence. The cloud runtime was torn down after the 14-day soak ended on 2026-12-24, so live results are shown as recorded results with links to their source. All data is synthetic.

## 1. System boundary

| Part | What it does | Status |
|---|---|---|
| **Batch core** | Airflow loads PostgreSQL and weather data into BigQuery, dbt builds the star schema, quality gates decide whether the new version is published, and Power BI reads the result | Ran on a daily schedule for 14 days: [14/14 good days](../ops/soak/slo_report.md). Now retired |
| **Dual-Source Lakehouse & Streaming CDC Extension** | Debezium and Kafka stream PostgreSQL changes into Delta tables on GCS, exposed to BigQuery through BigLake | Verified end to end on [separate GCP infrastructure](../benchmarks/lakehouse_reliability.md). Now retired |

The two parts meet at Gold `dim_customer`. The batch source is the default; the dbt variable `customer_scd2_source=lakehouse` switches it to the streaming source. The Airflow DAG for the extension is a manual, single-run wrapper, not a scheduled pipeline.

## 2. Terminal walkthrough

### Run it yourself (no cloud credentials)

After `python -m pip install -e .`, these print a plan or check local files. `make contract-check`, `make backfill` and `make replay-late-facts` wrap the same script.

```console
$ python scripts/day2_ops.py contract-check
  "contracts_checked": 22,
  "errors": [],
  "status": "PASS"

$ python scripts/day2_ops.py backfill --start 2025-12-20 --end 2025-12-31 --max-bytes-billed 1073741824 --dry-run
  "chunk_count": 2,
  "inclusive_days": 12,
  "maximum_bytes_billed": 1073741824,
  "mode": "dry_run",
  "strategy": "insert_overwrite"

$ python scripts/day2_ops.py replay-late-facts --dates 2025-12-01,2025-12-02 --max-bytes-billed 1073741824 --dry-run
  "date_count": 2,
  "lookback_window_days": 14,
  "mode": "dry_run",
  "model": "fct_order_lifecycle_daily"
```

Output is trimmed to the key fields. The backfill is split into 7-day chunks, and each query has a 1 GiB billing cap.

### Recorded on GCP

| Operation | Recorded result | Source |
|---|---|---|
| Live backfill, same 12 days | 2 chunks, 18.69 MiB processed, 140 MiB billed | [Day-2 operations](../benchmarks/blocking_dq_and_day2_ops.md) |
| Kill Spark after the Delta commit but before its checkpoint | `SIGKILL` (exit 137), then a clean resume | [Reliability drills](../benchmarks/lakehouse_reliability.md) |
| Bad events, live `ALTER TABLE`, replication-slot lag | All passed; 4/4 drills in total | [Reliability drills](../benchmarks/lakehouse_reliability.md) |
| Delta `OPTIMIZE` | 35 to 7 files (−80.0%) in 7.06s | [Scale benchmark](../benchmarks/lakehouse_cdc_scale.md) |
| dbt `state:modified+` selection | Exactly 7 affected nodes, 0 unrelated models | [Scale benchmark](../benchmarks/lakehouse_cdc_scale.md) |

**Capacity and cost.** One `e2-standard-4` VM drained 30,000 events in 355.51s, a ceiling of about **84 events/s**. At that rate the cost is **$0.44 per 1M events** for compute and GCS, or about $0.46 with the boot disk, excluding ad-hoc BigQuery scans. The 100 events/s test was a burst: the drain took longer than the load window, so its $0.37 projection is not sustainable.

## 3. BigQuery, BigLake and safe publication

| Proof | Result | Source |
|---|---|---|
| Incremental refactor of `fct_order_line` | −83.8% bytes scanned, −92.2% slot time | [Incremental benchmark](../benchmarks/bigquery_incremental_refactor.md) |
| BigLake partition pruning on Delta | −96.7% (1.92 MB to 64 KB) | [BigLake spike](../benchmarks/biglake_delta_spike.md) |
| Mart total deliberately wrong by 1,000 VND | Publication blocked, 195-byte quarantine record written, consumers kept the previous version | [Blocking gates](../benchmarks/blocking_dq_and_day2_ops.md) |

New data is first written to a candidate table. Seven P1 gates check schema, keys and reconciliation, and **a P1 failure blocks publication in every mode**. Two P2 gates compare delivered volume with the day's expected controls: they warn by default (`enforce`) and block only in the strict `block` mode. When the gates allow it, the consumer mart is replaced by one table copy, and then a BigQuery transaction advances the version pointer. If a run stops between those two steps, a retry repeats the copy and moves the pointer.

## 4. Power BI, row-level security and lineage

**Executive page, all provinces.** Six headline measures from the imported semantic model.

![Power BI Desktop executive page with six headline measures](../screenshots/m3/m3_executive_sales_REAL.png)

**Viewing as `HCM_Province_Viewer`.** The banner confirms the active role. Inventory stays at 1.26M (exactly 1,261,195) because that measure is global by design.

![Power BI Desktop inventory page viewed as the HCM province role](../screenshots/m3/m3_rls_hcm_view_as_REAL.png)

**Gold controls.** A DAX query compares each measure with its expected value; this capture shows the all-provinces run. Across both scopes, [24/24 controls match exactly](../evidence/m3/powerbi_h5_desktop_receipt.json).

![DAX query results with expected value, actual value and PASS status](../screenshots/m3/m3_dax_gold_controls_REAL.png)

**Semantic model.** 15 tables and 32 relationships.

![Power BI model view](../screenshots/m3/m3_model_view_REAL.png)

**Lineage.** OpenLineage events for the daily DAG shown in Marquez. This capture comes from a CI fixture on local PostgreSQL, not from the GCP runtime.

![Marquez lineage graph from the CI fixture](../evidence/m8/marquez-ci-fixture-lineage.png)

## Where to look next

- [README](../../README.md): full results and architecture diagram
- [Day-2 runbook](../ops/day2_runbook.md): backfill, replay and incident triage
- [Engineering decisions](../ENGINEERING_DECISIONS.md): trade-offs and alternatives
