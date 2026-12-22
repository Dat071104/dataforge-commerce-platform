# DataForge — Production Data Engineering Platform

**Production-grade commerce & weather data platform on Google Cloud** — keyless Terraform/WIF, BigQuery, dbt, Airflow, Spark, Debezium/Kafka CDC, Power BI, FinOps and data contracts.

**Verified highlights:** 17 dbt unit + 142 data tests PASS · 24/24 Power BI Desktop DAX gold controls (delta 0) · 20.2M-row BigQuery and Spark benchmarks · 21-event OpenLineage CI fixture.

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

  subgraph CDC["Streaming CDC lab — labs/streaming_cdc (CI integration)"]
    direction LR
    WAL[(PostgreSQL WAL)] --> DBZ[Debezium] --> KAF[Kafka + Schema Registry] --> CDCQ[silver_orders_cdc / customer_scd2_cdc]
  end

  subgraph FIX["CI fixture only — not live lineage"]
    OL[OpenLineage -> Marquez]
  end

  subgraph CI["GitHub Actions CI/CD — week9-* workflows"]
    direction LR
    WIF["Terraform + keyless GitHub OIDC WIF"] -->|scoped SA tokens| CIJOB["week9-* BigQuery / dbt / catalog jobs"]
  end

  DQ -.-> PBI[Power BI semantic model]
  BRZ -.->|PostgreSQL WAL| DBZ
```

Daily DAG task names come from [dags/dataforge_daily_platform.py](dags/dataforge_daily_platform.py); CDC query names come from [labs/streaming_cdc/stream.py](labs/streaming_cdc/stream.py). In live mode the scheduled daily DAG runs on the Airflow VM using the VM-attached service account (GCE metadata server), whereas keyless GitHub OIDC WIF is used solely by the `week9-*` GitHub Actions workflows. The Power BI semantic model is a downstream consumer of `wap_publish` (manual Desktop import, not a DAG task). The CDC path is a local/CI integration lab, and the lineage capture is a CI fixture, not live production lineage.

## Verified Production & Benchmark Highlights

| Capability | Measured result | Evidence |
|---|---|---|
| **BigQuery partitioning & clustering** | 20.2M rows / 9.73 GB (`us-central1`): point lookup **925 → 10 MiB (−98.9%, 706 → 111 ms)**; 14-day dimension join **3,041 → 96 MiB (−96.8%, 993 → 334 ms)**; product filter (partitioned → partitioned+clustered) **79 → 71 MiB (−10.1%)**; dbt `insert_overwrite` 3-day window vs full refresh **4,459 → 72 MiB (−98.4%)**, **871,708 → 11,965 slot-ms** | [Benchmark report](docs/perf/bigquery_partition_cluster.md) · [Results JSON](docs/evidence/m6/bigquery_partition_cluster_results.json) |
| **Spark skew & tuning** | 20.22M rows on GCP `n2-standard-8` (top-1 product 15.83%, 5,454x max/median skew): AQE reduces join-stage task skew **24.77x → 2.10x** (**12.760 s → 11.755 s** median, 5 runs); broadcast (+AQE) cuts runtime **12.760 s → 7.45 s** (isolated broadcast without AQE: **7.89 s**) and shuffle read **180.6 MB → ~60 KB** (1.01x skew) | [Benchmark report](docs/perf/spark_skew_and_tuning.md) · [Receipt JSON](docs/evidence/m6/spark_depth_receipt.json) |
| **Dimensional warehouse, SCD2 & CDC replay** | **17 dbt unit tests + 142 data tests PASS**; `dim_customer` SCD Type 2 with Debezium/Kafka replay deduplication (`silver_orders_cdc`, `customer_scd2_cdc`) covered by **11 CI integration tests PASS** | [Tests receipt](docs/evidence/m3/tests_receipt.json) · [Follow-up unit receipt](docs/evidence/m3/tests_fix1_inferred_contract.json) · [Streaming lab](docs/week8/streaming_labs.md) · [CI run](https://github.com/Dat071104/dataforge-commerce-platform/actions/runs/48627346950) (CI fixture) |
| **Power BI Desktop & row-level security** | Power BI Desktop **2.161.851.0** refreshed all 15 tables; **24/24 exact DAX gold controls (delta = 0)** for All provinces and `HCM_Province_Viewer`; RLS keeps global inventory at **1,261,195** | [Desktop receipt](docs/evidence/m3/powerbi_h5_desktop_receipt.json) · [Gold controls](docs/evidence/m3/powerbi_gold_controls.json) · real captures below |
| **Zero-key cloud security & governance** | Keyless GitHub OIDC **WIF** pinned to numeric repository/owner IDs + 4-file workflow allowlist; live STS negative-deny **PASS**; least-privilege SA split (single-permission `bigquery.datasets.create` role vs metadata-read SA); BigQuery **Policy Tags / dynamic data masking** role split — `dataforge-w9-analyst-test` reads masked `ALWAYS_NULL` / `EMAIL_MASK` / `LAST_FOUR_CHARACTERS` / `DATE_YEAR_MASK` columns (CI mask `DENIED_BY_POLICY_TAG`), while `dataforge-w9-privileged-test` reads raw `restricted_pii`; **PII manifest guard (F13)** and **ODCS breaking-change gate (F14)** | [WIF Terraform](cloud/terraform/week9_dataops/wif.tf) · [Policy tags and masking](cloud/terraform/week9_dataops/policy_tags.tf) · [SA roles](cloud/terraform/week9_dataops/main.tf) · [WIF denial proof](docs/week9/evidence/g-b-resolution-20261118.md) · [PII proof](docs/week9/evidence/g3-g4-pii-proof-20261121.md) · [Fault matrix](docs/week9/evidence/fault_matrix.md) |
| **Autonomous cloud operations & FinOps** | Scheduled GCP Airflow VM + Cloud Run weather pipeline with **Write-Audit-Publish (WAP)**, shadow/block DQ gates, Cloud Monitoring **P1 + deadman heartbeat** alerting, `--maximum_bytes_billed` query caps, and `INFORMATION_SCHEMA.JOBS_BY_PROJECT` unit-cost attribution (D0/D1 known/proxy subtotal ≈ **$0.555/day**, gross list-price estimates, not invoices). **14-day soak final SLO and teardown closeout pending `[PENDING_D14_SOAK_CLOSEOUT]`** | [Architecture](docs/architecture.md) · [Alerts Terraform](cloud/terraform/week9_dataops/alerts.tf) · [Unit costs](docs/finops/unit_costs.md) · [Cost SQL](docs/perf/sql/unit_costs.sql) · [Cost receipt](docs/evidence/m6/unit_costs.json) |
| **Traceable data lineage** | OpenLineage/Marquez fixture: **21 events, 10 tasks, 18 edges** | [Lineage evidence](docs/evidence/m8/m8_2_ci_fixture_lineage.md) (CI fixture) · [Marquez capture](docs/evidence/m8/marquez-ci-fixture-lineage.png) |

## Visual Proof

| Power BI Desktop — Executive (All provinces) | Power BI Desktop — RLS as `HCM_Province_Viewer` |
|---|---|
| ![Power BI Desktop Executive sales page](docs/screenshots/m3/m3_executive_sales_REAL.png) | ![Power BI Desktop RLS view preserving global inventory](docs/screenshots/m3/m3_rls_hcm_view_as_REAL.png) |

- [Power BI model view — 15 tables, 32 relationships](docs/screenshots/m3/m3_model_view_REAL.png)
- [Power BI RLS Executive page as `HCM_Province_Viewer`](docs/screenshots/m3/m3_rls_hcm_executive_REAL.png)
- [Power BI DAX gold controls — 12/12 All + 12/12 HCM](docs/screenshots/m3/m3_dax_gold_controls_REAL.png)
- [Marquez lineage capture — explicitly a CI fixture, not live lineage](docs/evidence/m8/marquez-ci-fixture-lineage.png)

## 30-Second Offline Quickstart

Requires Python 3.11+ and a clone of this repository. No packages, container runtime or cloud credentials are required. From the repository root:

```powershell
py -3.11 -m venv .venv
$env:PYTHONPATH = 'src'
.\.venv\Scripts\python.exe -c "from dataforge.cdc_reference import dedupe_cdc_events; e={'order_id':'example','source_lsn':1,'transaction_order':1}; assert len(dedupe_cdc_events([e,e])) == 1; print('Replay deduplicated: 2 events -> 1')"
```

Output: `Replay deduplicated: 2 events -> 1`. This exercises the pure Python replay contract, not the streaming stack. The full Compose stack is documented in the [streaming lab](docs/week8/streaming_labs.md) and validated by [CI](https://github.com/Dat071104/dataforge-commerce-platform/actions/runs/48627346950).

## Engineering Deep-Dives

- **Architecture & modeling:** [Architecture](docs/architecture.md) · [Engineering decisions (ADRs)](docs/ENGINEERING_DECISIONS.md) · [Bus matrix and diagram](docs/modeling/bus_matrix_diagram.md) · [Dimensional warehouse guide](docs/modeling/warehouse_guide.md) · [Metric contract](docs/metric_contract.md)
- **Performance & FinOps:** [BigQuery partition/cluster benchmark](docs/perf/bigquery_partition_cluster.md) · [Spark skew and tuning](docs/perf/spark_skew_and_tuning.md) · [FinOps unit costs](docs/finops/unit_costs.md) · [Unit-cost SQL](docs/perf/sql/unit_costs.sql) · [Cost ledger](docs/finops/cost_ledger.md)
- **Security, governance & reliability:** [Keyless WIF Terraform](cloud/terraform/week9_dataops/wif.tf) · [Policy tags and dynamic masking](cloud/terraform/week9_dataops/policy_tags.tf) · [PII proof](docs/week9/evidence/g3-g4-pii-proof-20261121.md) · [Fault matrix](docs/week9/evidence/fault_matrix.md) · [Data contracts](contracts/) · [Lineage design](docs/governance/lineage.md)
- **BI & streaming:** [Power BI M3 semantic model](dashboards/M3/README.md) · [Streaming CDC labs](docs/week8/streaming_labs.md) · [CDC streaming ADR](docs/week8/adr_cdc_streaming.md) · [SCD2 customer history ADR](docs/adr/0016-customer-history-restatement.md)
- **Verification / audit reference:** [Evidence index](docs/EVIDENCE_INDEX.md) · [Coverage matrix](docs/SYLLABUS_COVERAGE.md) · [Requirements crosswalk](docs/process/rubric_crosswalk.md) · [Platform release record](docs/releases/v1.0.0-platform.md)

## Honest Scope & Limitations

- **Synthetic data:** commerce and weather sources are synthetic; fulfilled sales is an analytical proxy, not accounting revenue.
- **Fixture distinctions:** CDC integration tests and the OpenLineage/Marquez capture are CI fixtures and do not prove a live production streaming service or live lineage.
- **Benchmarks:** measurements cover one bounded workload, dataset and environment each; sample sizes and limits are recorded in the linked reports.
- **Costs and soak:** daily costs are gross list-price estimates, not invoices; D0/D1 known/proxy subtotals are partial, D2–D13 remain pending, and the 14-day soak final SLO and teardown closeout remain pending `[PENDING_D14_SOAK_CLOSEOUT]`.
- **Trusted-PR automation:** the automatic `pull_request_target` cloud path is paused; keyless cloud proofs run through manual `workflow_dispatch` until repository policy allows that event and the WIF switch is enabled.

The companion [Meterproof repository](https://github.com/Dat071104/Meterproof) covers extended streaming and measurement work; see its [reviewed public revision](https://github.com/Dat071104/Meterproof/tree/2d89bc005d873bedb46cceee454fde7e0e26ac88) (11 December 2026).
