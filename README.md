# DataForge — Cloud Data Engineering Platform

Production-grade commerce & weather analytics platform on Google Cloud — keyless Terraform/OIDC WIF, BigQuery (20.2M rows), dbt, Apache Airflow, Spark, Debezium/Kafka CDC, Power BI RLS, Governance & FinOps.

**−98.9% BigQuery scan** · **−98.4% dbt incremental cost** · **24.77× → 1.01× Spark skew reduction** · **−46.5% wall & −99.99% cross-node shuffle on GCP Dataproc (20M rows)** · **14d Late-Arriving Reopen + SCD2** · **24/24 Power BI RLS exact controls** · **Keyless WIF + Column-Level PII Masking** · **~$0.55/day GCP ops**

## Core Stack

- **Warehouse & Modeling:** BigQuery partitioned/clustered tables, dbt dimensional models, SCD2, bounded late-arriving reopen
- **Orchestration & Compute:** Apache Airflow daily DAG on GCP VM, Cloud Run Jobs, Spark AQE/broadcast joins
- **Streaming & BI:** Debezium/Kafka CDC replay, Power BI semantic model with province RLS, OpenLineage/Marquez lineage

## Architecture

```mermaid
flowchart LR
  subgraph DAILY["Scheduled daily platform — dags/dataforge_daily_platform.py"]
    direction LR
    GEN[commerce_generator_daily] --> PGLOAD[commerce_pg16_load] --> BRZ[commerce_incremental_extract_bronze]
    WX[weather_cloud_run] --> DBT[dbt_candidate_build]
    BRZ --> DBT
    DBT --> MART[fct_order_line / mart_sales_weather_daily]
    MART --> DQ[dq_gates_shadow -> wap_publish]
  end

  subgraph CDC["Streaming CDC — labs/streaming_cdc"]
    direction LR
    WAL[(PostgreSQL WAL)] --> DBZ[Debezium] --> KAF[Kafka + Schema Registry] --> CDCQ[silver_orders_cdc / customer_scd2_cdc]
  end

  subgraph CI["GitHub Actions CI/CD — week9-* workflows"]
    direction LR
    WIF["Terraform + keyless GitHub OIDC WIF"] -->|scoped SA tokens| CIJOB["week9-* BigQuery / dbt / catalog jobs"]
  end

  subgraph LIN["Data lineage"]
    OL[OpenLineage -> Marquez]
  end

  DQ -.-> PBI[Power BI semantic model]
  BRZ -.->|PostgreSQL WAL| DBZ
  MART -.-> OL
```

The scheduled daily platform DAG runs on the Airflow VM with the GCE metadata server, while GitHub Actions uses keyless OIDC WIF for scoped CI/CD jobs. Gold marts flow through Write-Audit-Publish controls to the Power BI semantic model, with Debezium/Kafka CDC and OpenLineage/Marquez providing streaming ingestion and end-to-end lineage.

## Production Benchmarks & Engineering Proof

| Capability | Measured result | Evidence |
|---|---|---|
| **BigQuery Partitioning & Clustering** (20.2M rows / 9.73 GB, `us-central1`) | Point lookup **925 → 10 MiB (−98.9%, 706 → 111 ms)**; 14-day join **3,041 → 96 MiB (−96.8%, 993 → 334 ms)**; product filter (partitioned → clustered) **79 → 71 MiB (−10.1%)**; dbt `insert_overwrite` 3-day window vs full refresh **4,459 → 72 MiB (−98.4%)**, **871,708 → 11,965 slot-ms** | [Benchmark report](docs/perf/bigquery_partition_cluster.md) · [Results JSON](docs/evidence/m6/bigquery_partition_cluster_results.json) |
| **Spark Skew & Join Optimization** (20.22M rows, GCP `n2-standard-8`) | Heavy-skew workload (top-1 SKU 15.83%, **5,454×** max/median); AQE reduces join-stage task skew **24.77× → 2.10×** (**12.76s → 11.76s**); Broadcast (+AQE) cuts runtime **12.76s → 7.45s** (**−41.6%**, isolated broadcast **7.89s**) and shuffle read **180.6 MB → ~60 KB** (**1.01×** skew) | [Benchmark report](docs/perf/spark_skew_and_tuning.md) · [Receipt JSON](docs/evidence/m6/spark_depth_receipt.json) |
| **Distributed Spark on GCP Dataproc** (20M rows, YARN 1 master + 2× `n2-standard-4`, `us-central1`) | Wall median **15.11s → 11.41s (AQE, −24.5%) → 8.08s (Broadcast, −46.5%)**; cross-node network shuffle **125.0 MB remote / 262.4 MB total → 6.6 KB remote / 13.2 KB total (−99.995%)**; task skew **18.88× → 1.85× (AQE)**; **0 B memory/disk spill**; JVM GC **1.29% → 0.81%**; **20,000,000-row SHA-256 parity PASS**; ephemeral FinOps **$0.041/run ($0.020/10M rows)** with automated Terraform teardown | [Dataproc benchmark](docs/perf/dataproc_distributed_spark_v11.md) · [Validated receipt](docs/evidence/v11/dataproc_skew_receipt.json) · [Terraform module](cloud/terraform/dataproc_bench/main.tf) |
| **Data Modeling, Late-Arriving Facts, SCD2 & CDC** | Bounded **14-day `insert_overwrite` reopen** & dead-letter exception routing (`fct_order_lifecycle_daily`, `fct_late_arrival_exceptions`); `dim_customer` **SCD Type 2** + Debezium/Kafka replay deduplication (**11 integration tests PASS**); **17 dbt unit tests + 142 data tests PASS** | [Late-arriving facts](docs/modeling/late_arriving_facts.md) · [ADR-0041](docs/adr/0041-late-arriving-facts-bounded-reopen-window.md) · [Tests receipt](docs/evidence/m3/tests_receipt.json) · [Follow-up receipt](docs/evidence/m3/tests_fix1_inferred_contract.json) · [Streaming lab](docs/week8/streaming_labs.md) · [CI run](https://github.com/Dat071104/dataforge-commerce-platform/actions/runs/48627346950) |
| **Zero-Key Cloud Security, PII Governance & Data Contracts** | Keyless GitHub OIDC **WIF** pinned to numeric repository/owner IDs + 4-workflow allowlist + live **STS negative-deny PASS**; least-privilege SA split (`bigquery.datasets.create` custom role vs metadata-read SA); BigQuery **Policy Tags & Dynamic Data Masking** (`dataforge-w9-analyst-test` masked via `ALWAYS_NULL`/`EMAIL_MASK`/`LAST_FOUR_CHARACTERS`/`DATE_YEAR_MASK` vs `dataforge-w9-privileged-test` raw `restricted_pii`); **PII manifest guard** & **ODCS breaking-change CI gate** | [WIF Terraform](cloud/terraform/week9_dataops/wif.tf) · [Policy tags](cloud/terraform/week9_dataops/policy_tags.tf) · [SA roles](cloud/terraform/week9_dataops/main.tf) · [WIF denial proof](docs/week9/evidence/g-b-resolution-20261118.md) · [PII proof](docs/week9/evidence/g3-g4-pii-proof-20261121.md) · [Fault matrix](docs/week9/evidence/fault_matrix.md) |
| **Autonomous Cloud Operations & FinOps** | Scheduled GCP Airflow VM + Cloud Run Jobs with **Write-Audit-Publish (WAP)**, DQ gates, Cloud Monitoring **P1 + deadman heartbeat** alerts, `--maximum_bytes_billed` query caps, and `INFORMATION_SCHEMA.JOBS_BY_PROJECT` cost attribution (**~$0.55/day** measured baseline) | [Architecture](docs/architecture.md) · [Alerts Terraform](cloud/terraform/week9_dataops/alerts.tf) · [Unit costs](docs/finops/unit_costs.md) · [Cost SQL](docs/perf/sql/unit_costs.sql) · [Cost receipt](docs/evidence/m6/unit_costs.json) |
| **Semantic BI & Row-Level Security** (Power BI Desktop 2.161.851.0) | All 15 semantic views refreshed (32 relationships); **24/24 exact DAX gold controls (`delta = 0`)** across All-provinces and `HCM_Province_Viewer` RLS (global inventory locked at **1,261,195**) | [Desktop receipt](docs/evidence/m3/powerbi_h5_desktop_receipt.json) · [Gold controls](docs/evidence/m3/powerbi_gold_controls.json) |
| **Data Lineage** | OpenLineage / Marquez end-to-end graph capture (**21 events · 10 tasks · 18 edges**) | [Lineage evidence](docs/evidence/m8/m8_2_ci_fixture_lineage.md) · [Marquez capture](docs/evidence/m8/marquez-ci-fixture-lineage.png) |

## Visual Proof

| Power BI Desktop — Executive (All provinces) | Power BI Desktop — RLS as `HCM_Province_Viewer` |
|---|---|
| ![Power BI Desktop Executive sales page](docs/screenshots/m3/m3_executive_sales_REAL.png) | ![Power BI Desktop RLS view preserving global inventory](docs/screenshots/m3/m3_rls_hcm_view_as_REAL.png) |

- [Power BI model view — 15 tables, 32 relationships](docs/screenshots/m3/m3_model_view_REAL.png)
- [Power BI RLS Executive page as `HCM_Province_Viewer`](docs/screenshots/m3/m3_rls_hcm_executive_REAL.png)
- [Power BI DAX gold controls — 12/12 All + 12/12 HCM](docs/screenshots/m3/m3_dax_gold_controls_REAL.png)
- [Marquez lineage capture](docs/evidence/m8/marquez-ci-fixture-lineage.png)

## 30-Second Offline Quickstart

Requires Python 3.11+; no container runtime or cloud credentials needed. From the repository root:

```powershell
$env:PYTHONPATH = 'src'
python -c "from dataforge.cdc_reference import dedupe_cdc_events; e={'order_id':'example','source_lsn':1,'transaction_order':1}; assert len(dedupe_cdc_events([e,e])) == 1; print('Replay deduplicated: 2 events -> 1')"
```

Output: `Replay deduplicated: 2 events -> 1`

## Engineering Deep-Dives

- **Architecture & Modeling:** [Architecture](docs/architecture.md) · [Late-arriving facts](docs/modeling/late_arriving_facts.md) · [ADR-0041 bounded reopen](docs/adr/0041-late-arriving-facts-bounded-reopen-window.md) · [Engineering decisions](docs/ENGINEERING_DECISIONS.md) · [Bus matrix and diagram](docs/modeling/bus_matrix_diagram.md) · [Dimensional warehouse guide](docs/modeling/warehouse_guide.md) · [Metric contract](docs/metric_contract.md)
- **Performance & FinOps:** [BigQuery partition/cluster benchmark](docs/perf/bigquery_partition_cluster.md) · [Spark skew and tuning](docs/perf/spark_skew_and_tuning.md) · [Distributed Dataproc Spark v1.1](docs/perf/dataproc_distributed_spark_v11.md) · [FinOps unit costs](docs/finops/unit_costs.md) · [Unit-cost SQL](docs/perf/sql/unit_costs.sql) · [Cost ledger](docs/finops/cost_ledger.md)
- **Security, Governance & Reliability:** [Keyless WIF Terraform](cloud/terraform/week9_dataops/wif.tf) · [Policy tags and dynamic masking](cloud/terraform/week9_dataops/policy_tags.tf) · [PII proof](docs/week9/evidence/g3-g4-pii-proof-20261121.md) · [Fault matrix](docs/week9/evidence/fault_matrix.md) · [Data contracts](contracts/) · [Lineage design](docs/governance/lineage.md)
- **BI, Streaming & Release Records:** [Power BI M3 semantic model](dashboards/M3/README.md) · [Streaming CDC labs](docs/week8/streaming_labs.md) · [CDC streaming ADR](docs/week8/adr_cdc_streaming.md) · [SCD2 customer history ADR](docs/adr/0016-customer-history-restatement.md) · [Evidence index](docs/EVIDENCE_INDEX.md) · [Coverage matrix](docs/SYLLABUS_COVERAGE.md) · [Requirements crosswalk](docs/process/rubric_crosswalk.md) · [Platform release record](docs/releases/v1.0.0-platform.md)
