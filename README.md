# DataForge — Cloud Data Engineering Platform

Production-grade commerce & weather analytics platform on Google Cloud — keyless Terraform/OIDC WIF, BigQuery (20.2M rows), dbt, Apache Airflow, Spark, Debezium/Kafka CDC, Power BI RLS, Governance & FinOps.

**−98.9% BigQuery scan** · **−98.4% dbt incremental cost** · **24.77× → 1.01× Spark skew reduction** · **−46.5% wall & −99.995% cross-node shuffle at $0.041/run on GCP Dataproc (20M rows)** · **Unified Delta Lake on GCS + BigLake + Debezium/Kafka/Spark Streaming CDC (100 ev/s, 80% Delta `OPTIMIZE` file reduction, $0.37/1M events, Gold SCD2 + dbt Slim CI)** · **14d Late-Arriving Reopen + SCD2** · **24/24 Power BI RLS exact controls** · **Keyless WIF + Policy Tags Masking** · **Clean 118-line Airflow DAG + Blocking P1 DQ (Decimal mart reconciliation, GCS quarantine, fail-closed atomic WAP)** · **14-day autonomous soak: 14/14 GOOD · 0 BAD · 100%** · **~$0.55/day GCP ops**

## Core Stack

- **Unified Lakehouse & Streaming CDC (`v2.0.0`):** PostgreSQL 16 logical replication (`pgoutput`), Debezium 3.1 + KRaft Kafka + Confluent Schema Registry (`BACKWARD`), PySpark 3.5 + Delta Lake 3.3 on GCS (`availableNow`), BigLake `DELTA_LAKE` external tables, Gold `dim_customer` SCD2, fail-closed DLQ/replay, dbt Slim CI (`state:modified+`)
- **Warehouse & Modeling:** BigQuery partitioned/clustered tables, dbt dimensional models, SCD2, bounded late-arriving reopen
- **Orchestration & Compute:** Apache Airflow DAGs on GCP VM, Cloud Run Jobs, Spark AQE/broadcast joins, GCP Dataproc YARN
- **BI & Governance:** Power BI semantic model with province RLS, Keyless OIDC WIF, BigQuery Policy Tags dynamic masking, OpenLineage/Marquez lineage

## Architecture — System Boundary

```mermaid
flowchart TB
  subgraph BLOCK_A["Block A — Live GCP Production Core (Scheduled Daily)"]
    direction LR
    AF["Airflow VM (GCE metadata server)"] --> PGL["commerce_pg16_load"] --> BRZ["commerce_incremental_extract_bronze"]
    AF --> CR["Cloud Run Jobs (weather)"] --> DBT["dbt_candidate_build"]
    BRZ --> DBT
    DBT --> WH["BigQuery Medallion + Kimball Star Schema + SCD2"]
    WH --> LATE["14-day Late-Arriving Reopen / DLQ"]
    LATE --> WAP["WAP DQ Gates"]
    WAP --> MASK["Policy Tags Dynamic Masking"]
    MASK --> PBI["Power BI Semantic Model (15 views, 32 rels, 24/24 RLS)"]
    WAP --> OBS["Cloud Monitoring P1 / Deadman + INFORMATION_SCHEMA FinOps (~$0.55/day)"]
  end

  subgraph BLOCK_B["Block B — Isolated Engineering Benchmarks & Integration Labs"]
    direction TB
    DP["Ephemeral GCP Dataproc YARN: 20M rows, 1 master + 2x n2-standard-4, $0.041/run, Terraform teardown"]
    BQ["BigQuery 20.2M Partition/Cluster + dbt insert_overwrite Benchmark (us-central1)"]
    SK["Single-Node GCP Spark Skew Lab (n2-standard-8)"]
    CDC["Debezium/Kafka Streaming CDC Replay Lab (containerized CI, 11 integration tests)"]
    OL["OpenLineage / Marquez Lineage Capture (CI fixture, 21 events / 10 tasks / 18 edges)"]
  end

  subgraph CI["CI/CD Security Plane (Keyless OIDC WIF)"]
    WIF["GitHub Actions OIDC WIF -> week9-* workflows"] --> CIJ["Scoped SA tokens for Terraform / dbt / BigQuery CI jobs"]
  end
```

**Block A** is the scheduled daily platform: the Airflow VM authenticates through the GCE metadata server and Cloud Run Jobs feed the BigQuery medallion, Kimball star, SCD2 history, bounded 14-day late-arriving reopen/DLQ, and WAP DQ gates, then Policy Tags dynamic masking into the Power BI semantic model, with Cloud Monitoring P1/Deadman alerts and `INFORMATION_SCHEMA` FinOps. **Block B** contains ephemeral engineering proofs: GCP Dataproc YARN (20M rows, 1 master + 2× `n2-standard-4`, `$0.041/run`, automated Terraform teardown), the BigQuery 20.2M-row partition/cluster and dbt `insert_overwrite` benchmark (`us-central1`), the single-node GCP Spark skew lab (`n2-standard-8`), the containerized Debezium/Kafka CDC replay lab (11 integration tests), and the OpenLineage/Marquez CI fixture (21 events / 10 tasks / 18 edges). The **CI/CD Security Plane** is keyless GitHub OIDC WIF used by the `week9-*` DataOps workflows (plus the legacy `week7-ci.yml` dbt-compile pool); the scheduled daily DAG uses the Airflow VM service account via the GCE metadata server.

## Production Benchmarks & Engineering Proof

### Table A — Live GCP Production Core

| Capability | Measured result | Evidence |
|---|---|---|
| **Data Modeling, Late-Arriving Facts & SCD2** | Bounded **14-day `insert_overwrite` reopen** & dead-letter exception routing (`fct_order_lifecycle_daily`, `fct_late_arrival_exceptions`); incremental refactor cut **`fct_order_line` scan −83.8% / billed −63.2% / slot-ms −92.2%** and **all 5 facts −75.6% scan / −87.4% slot-ms** (CTE pushdown cut lifecycle scan **−80.1%** & slot-ms **−92.5%** vs full refresh, verified through `2027+`); `dim_customer` **SCD Type 2**; **17 dbt unit tests + 142 data tests PASS** | [Incremental benchmark](docs/benchmarks/bigquery_incremental_refactor.md) · [Late-arriving facts](docs/modeling/late_arriving_facts.md) · [ADR-0041](docs/adr/0041-late-arriving-facts-bounded-reopen-window.md) · [Tests receipt](docs/evidence/m3/tests_receipt.json) · [Follow-up receipt](docs/evidence/m3/tests_fix1_inferred_contract.json) |
| **Zero-Key Cloud Security, PII Governance & Data Contracts** | Keyless GitHub OIDC **WIF** pinned to numeric repository/owner IDs + 4-workflow allowlist + live **STS negative-deny PASS**; least-privilege SA split (`bigquery.datasets.create` custom role vs metadata-read SA); BigQuery **Policy Tags & Dynamic Data Masking** (`dataforge-w9-analyst-test` masked via `ALWAYS_NULL`/`EMAIL_MASK`/`LAST_FOUR_CHARACTERS`/`DATE_YEAR_MASK` vs `dataforge-w9-privileged-test` raw `restricted_pii`); **PII manifest guard** & **ODCS breaking-change CI gate** | [WIF Terraform](cloud/terraform/week9_dataops/wif.tf) · [Policy tags](cloud/terraform/week9_dataops/policy_tags.tf) · [SA roles](cloud/terraform/week9_dataops/main.tf) · [WIF denial proof](docs/week9/evidence/g-b-resolution-20261118.md) · [PII proof](docs/week9/evidence/g3-g4-pii-proof-20261121.md) · [Fault matrix](docs/week9/evidence/fault_matrix.md) |
| **Autonomous Cloud Operations & FinOps** | Clean **118-line production Airflow DAG**; **blocking P1 DQ** (`Decimal` mart reconciliation + raw schema contract + GCS quarantine + fail-closed atomic WAP pointer swap, default `dq_mode='enforce'`); live **Day-2 7-day chunked backfill** (`2025-12-20..2025-12-31`, 2 chunks, 18.69 MiB processed / 140 MiB billed) and **late-fact replay** (`2025-12-01,2025-12-02`, 9.01 MiB / 70 MiB billed) under a **1 GiB `DBT_DATAFORGE_MAX_BYTES_BILLED` cap** with max single job 40 MiB; Cloud Monitoring **P1 + deadman heartbeat** alerts, `--maximum_bytes_billed` query caps, and `INFORMATION_SCHEMA.JOBS_BY_PROJECT` cost attribution (**~$0.55/day** measured baseline); executable Day-2 runbook targets; **14-day autonomous soak SLO: 14/14 GOOD, 0 BAD vs ≥13/14 target, 126/126 daily checks PASS, error budget unused (0 of 1 consumed)** | [Blocking DQ & Day-2 ops](docs/benchmarks/blocking_dq_and_day2_ops.md) · [Architecture](docs/architecture.md) · [Alerts Terraform](cloud/terraform/week9_dataops/alerts.tf) · [Unit costs](docs/finops/unit_costs.md) · [Cost SQL](docs/perf/sql/unit_costs.sql) · [Cost receipt](docs/evidence/m6/unit_costs.json) · [Day-2 runbook](docs/ops/day2_runbook.md) · [Makefile](Makefile) · [Soak SLO report](docs/ops/soak/slo_report.md) · [Soak daily log](docs/ops/soak/daily_log.md) |
| **Semantic BI & Row-Level Security** (Power BI Desktop 2.161.851.0) | All 15 semantic views refreshed (32 relationships); **24/24 exact DAX gold controls (`delta = 0`)** across All-provinces and `HCM_Province_Viewer` RLS (global inventory locked at **1,261,195**) | [Desktop receipt](docs/evidence/m3/powerbi_h5_desktop_receipt.json) · [Gold controls](docs/evidence/m3/powerbi_gold_controls.json) |

> **Infrastructure lifecycle:** Finite 14-day soak runtime retired on 2026-12-24 via verified Terraform closeout (`0 added / 0 changed / 53 destroyed`, 7 retained no-op, 12/12 Artifact Registry images pre-cleaned, 47/47 exact-name NotFound and preservation checks PASS, follow-up Terraform plan `No changes`).

### Table B — Isolated Engineering Benchmarks & Integration Labs

| Capability | Measured result | Evidence |
|---|---|---|
| **Unified Cloud Lakehouse & Streaming CDC** (`v2.0.0`, GCP `e2-standard-4`, Delta 3.3 on GCS + BigLake, `us-central1`) | **5-layer SHA-256 parity PASS** (`PostgreSQL == Spark Bronze == Spark Silver/SCD2 == BigLake == dbt`, `0` dups); BigLake Delta partition pruning **−96.7%** (`64 KB` vs `1.92 MB`) + zero-DDL schema evolution; **4/4 live reliability drills PASS** (post-commit/pre-checkpoint `SIGKILL` recovery, DLQ quarantine + idempotent `make replay-cdc-dlq`, live `ALTER TABLE` + Avro `BACKWARD` to BigLake, WAL `make slot-lag` alert/recovery); **Gold `dim_customer` SCD2** from CDC (`PASS=12/12`, late out-of-order fail-closed `OutOfOrderEventError` DLQ) + **dbt Slim CI** (`state:modified+` selected `7` impacted nodes); **10x scale benchmark (`100 ev/s`, `30,000` events)** + Delta **`OPTIMIZE` (`35 → 7` files, −80.0% in `7.06s`)** at **`$0.37 / 1M events` (`$3.22/day`)** with verified Terraform teardown | [BigLake spike](docs/benchmarks/biglake_delta_spike.md) · [CDC reliability](docs/benchmarks/lakehouse_reliability.md) · [10x scale & SCD2](docs/benchmarks/lakehouse_cdc_scale.md) · [Operations runbook](docs/runbooks/lakehouse_operations.md) · [Lakehouse IaC](cloud/terraform/lakehouse/main.tf) |
| **Distributed Spark on GCP Dataproc** (20M rows, YARN 1 master + 2× `n2-standard-4`, `us-central1`) | Wall median **15.11s → 11.41s (AQE, −24.5%) → 8.08s (Broadcast, −46.5%)**; cross-node network shuffle **125.0 MB remote / 262.4 MB total → 6.6 KB remote / 13.2 KB total (−99.995%)**; task skew **18.88× → 1.85× (AQE)**; **0 B memory/disk spill**; JVM GC **1.29% → 0.81% (AQE)**; **20,000,000-row SHA-256 parity PASS**; ephemeral FinOps **$0.041/run ($0.020/10M rows)** with automated Terraform teardown | [Dataproc benchmark](docs/perf/dataproc_distributed_spark_v11.md) · [Validated receipt](docs/evidence/v11/dataproc_skew_receipt.json) · [Terraform module](cloud/terraform/dataproc_bench/main.tf) |
| **BigQuery Partitioning & Clustering** (20.2M rows / 9.73 GB, `us-central1`) | Point lookup **925 → 10 MiB (−98.9%, 706 → 111 ms)**; 14-day join **3,041 → 96 MiB (−96.8%, 993 → 334 ms)**; product filter (partitioned → clustered) **79 → 71 MiB (−10.1%)**; dbt `insert_overwrite` 3-day window vs full refresh **4,459 → 72 MiB (−98.4%)**, **871,708 → 11,965 slot-ms** | [Benchmark report](docs/perf/bigquery_partition_cluster.md) · [Results JSON](docs/evidence/m6/bigquery_partition_cluster_results.json) |
| **Spark Skew & Join Optimization** (20.22M rows, GCP `n2-standard-8`) | Heavy-skew workload (top-1 SKU 15.83%, **5,454×** max/median); AQE reduces join-stage task skew **24.77× → 2.10×** (**12.76s → 11.76s**); Broadcast (+AQE) cuts runtime **12.76s → 7.45s** (**−41.6%**, isolated broadcast **7.89s**) and shuffle read **180.6 MB → ~60 KB** (**1.01×** skew) | [Benchmark report](docs/perf/spark_skew_and_tuning.md) · [Receipt JSON](docs/evidence/m6/spark_depth_receipt.json) |
| **Streaming CDC Replay Lab** (Debezium/Kafka, containerized CI) | Debezium/Kafka replay deduplication with schema evolution; **11 integration tests PASS** | [Streaming lab](docs/week8/streaming_labs.md) · [CI run](https://github.com/Dat071104/dataforge-commerce-platform/actions/runs/48627346950) |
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

### Day-2 Operations

Runbook: [Day-2 operations runbook](docs/ops/day2_runbook.md) · [Makefile](Makefile)

```make
make contract-check
make backfill START=YYYY-MM-DD END=YYYY-MM-DD MAX_BYTES_BILLED=1073741824 DRY_RUN=1
make replay-late-facts DATES=YYYY-MM-DD,... DRY_RUN=1
make incident-triage LOOKBACK_HOURS=24 DRY_RUN=1
```

## Engineering Deep-Dives

- **Unified Lakehouse & Streaming CDC (`v2.0.0`):** [BigLake + Delta spike](docs/benchmarks/biglake_delta_spike.md) · [CDC parity & reliability drills](docs/benchmarks/lakehouse_reliability.md) · [10x scale, Delta OPTIMIZE & Gold SCD2](docs/benchmarks/lakehouse_cdc_scale.md) · [Lakehouse operations runbook](docs/runbooks/lakehouse_operations.md) · [Lakehouse Terraform](cloud/terraform/lakehouse/main.tf)
- **Architecture & Modeling:** [Architecture](docs/architecture.md) · [Late-arriving facts](docs/modeling/late_arriving_facts.md) · [ADR-0041 bounded reopen](docs/adr/0041-late-arriving-facts-bounded-reopen-window.md) · [Engineering decisions](docs/ENGINEERING_DECISIONS.md) · [Bus matrix and diagram](docs/modeling/bus_matrix_diagram.md) · [Dimensional warehouse guide](docs/modeling/warehouse_guide.md) · [Metric contract](docs/metric_contract.md)
- **Performance & FinOps:** [BigQuery incremental refactor benchmark](docs/benchmarks/bigquery_incremental_refactor.md) · [Blocking DQ & Day-2 ops benchmark](docs/benchmarks/blocking_dq_and_day2_ops.md) · [BigQuery partition/cluster benchmark](docs/perf/bigquery_partition_cluster.md) · [Spark skew and tuning](docs/perf/spark_skew_and_tuning.md) · [Distributed Dataproc Spark v1.1](docs/perf/dataproc_distributed_spark_v11.md) · [FinOps unit costs](docs/finops/unit_costs.md) · [Unit-cost SQL](docs/perf/sql/unit_costs.sql) · [Cost ledger](docs/finops/cost_ledger.md)
- **Security, Governance & Reliability:** [Keyless WIF Terraform](cloud/terraform/week9_dataops/wif.tf) · [Policy tags and dynamic masking](cloud/terraform/week9_dataops/policy_tags.tf) · [PII proof](docs/week9/evidence/g3-g4-pii-proof-20261121.md) · [Fault matrix](docs/week9/evidence/fault_matrix.md) · [Data contracts](contracts/) · [Lineage design](docs/governance/lineage.md) · [Blocking DQ, quarantine & atomic WAP proof](docs/benchmarks/blocking_dq_and_day2_ops.md)
- **BI, Streaming & Release Records:** [Power BI M3 semantic model](dashboards/M3/README.md) · [Streaming CDC labs](docs/week8/streaming_labs.md) · [CDC streaming ADR](docs/week8/adr_cdc_streaming.md) · [SCD2 customer history ADR](docs/adr/0016-customer-history-restatement.md) · [Evidence index](docs/EVIDENCE_INDEX.md) · [Coverage matrix](docs/SYLLABUS_COVERAGE.md) · [Requirements crosswalk](docs/process/rubric_crosswalk.md) · [Platform release record](docs/releases/v1.0.0-platform.md)
- **Day-2 Operations:** [Day-2 operations runbook](docs/ops/day2_runbook.md) · [Makefile](Makefile)

---

Source commerce and weather datasets are produced by deterministic synthetic generators; no real customer, retail, or weather-provider data is included. The Google Cloud infrastructure, Terraform IaC, BigQuery warehouse, ephemeral Dataproc benchmarks, and security controls execute live on GCP.
