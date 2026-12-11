# DataForge

An evidence-backed data engineering portfolio for synthetic commerce and weather, from ingestion to tested warehouse models and recovery.

```mermaid
flowchart LR
  A[Synthetic commerce] --> B[commerce_incremental_extract_bronze]
  B --> C[Parquet and manifests]
  C --> D[dbt_candidate_build]
  W[weather_cloud_run] --> D
  D --> E[fct_order_line and mart_sales_weather_daily]
  E --> F[dq_gates_shadow then wap_publish]
  F --> G[Power BI source pack]
  A --> H[Debezium and Kafka lab]
  H --> I[silver_orders_cdc and customer_scd2_cdc]
```

Task names are from the [daily platform DAG](dags/dataforge_daily_platform.py); CDC query names belong to the [streaming lab](labs/streaming_cdc/stream.py). The lineage capture below is a CI fixture, not proof of live lineage.

| What this proves | Measured result and evidence | Scope |
|---|---|---|
| Dimensional controls | [15 unit and 142 data tests passed](docs/evidence/m3/tests_receipt.json) | Synthetic warehouse receipt |
| Skew and performance | [12.760 s default vs 11.755 s AQE median](docs/perf/spark_skew_and_tuning.md), five runs each | Historical VM run; one workload |
| Partition and cluster trade-offs | [79 vs 71 MiB billed median](docs/perf/bigquery_partition_cluster.md), product filter, three runs | Historical bounded queries |
| Replay and CDC semantics | [11 integration tests passed](https://github.com/Dat071104/dataforge-commerce-platform/actions/runs/48627346950) | CI fixture |
| Traceable data lineage | [21 events, 10 tasks, 18 edges](docs/evidence/m8/m8_2_ci_fixture_lineage.md); [capture](docs/evidence/m8/marquez-ci-fixture-lineage.png) | CI fixture, not live lineage |

**Stack:** Python, PostgreSQL, Parquet, dbt, BigQuery, Airflow, Kafka, Debezium, Spark, Delta and Power BI.

## Offline quickstart

Requires Python 3.11 and a clone of this repository. No packages, container runtime or cloud credentials are required. From the repository root:

```powershell
py -3.11 -m venv .venv
$env:PYTHONPATH = 'src'
.\.venv\Scripts\python.exe -c "from dataforge.cdc_reference import dedupe_cdc_events; e={'order_id':'example','source_lsn':1,'transaction_order':1}; assert len(dedupe_cdc_events([e,e])) == 1; print('Replay deduplicated: 2 events -> 1')"
```

This exercises the pure Python replay contract, not the streaming stack. The optional full stack is described in the [streaming lab](docs/week8/streaming_labs.md); its execution is covered by [CI](https://github.com/Dat071104/dataforge-commerce-platform/actions/runs/48627346950).

## Explore

[Bus matrix and diagram](docs/modeling/bus_matrix_diagram.md) · [Engineering decisions](docs/ENGINEERING_DECISIONS.md) · [Evidence index](docs/EVIDENCE_INDEX.md) · [Syllabus coverage](docs/SYLLABUS_COVERAGE.md) · [Metric contract](docs/metric_contract.md) · [Rubric crosswalk](docs/process/rubric_crosswalk.md)

## Limits

Commerce data is synthetic; fulfilled sales is a proxy rather than accounting revenue. Fixture captures do not prove live operation. Daily unit costs and final soak reliability remain pending independent acceptance. Human reviews and course completions are recorded only when evidenced.

The companion [Meterproof repository](https://github.com/Dat071104/Meterproof) is responsible for the later streaming and AI scope; see its [reviewed public revision](https://github.com/Dat071104/Meterproof/tree/2d89bc005d873bedb46cceee454fde7e0e26ac88) (11 December 2026) for its current evidence.
