# DataForge

An evidence-backed data engineering portfolio for synthetic commerce and weather, from ingestion to tested warehouse models and recovery.

```mermaid
flowchart LR
  A[Synthetic commerce] --> B[Incremental extraction]
  B --> C[Parquet and manifests]
  C --> D[BigQuery and dbt]
  W[Synthetic weather] --> D
  D --> E[Dimensional facts and marts]
  E --> F[Quality checks and publication]
  F --> G[Power BI source pack]
  A --> H[Debezium and Kafka lab]
  H --> I[Spark CDC and SCD2]
```

| What this proves | Evidence | Scope |
|---|---|---|
| Dimensional models and controls | [Warehouse build and test receipts](docs/evidence/m3/tests_receipt.json) | Synthetic warehouse |
| Skew and performance measurement | [Spark benchmark and UI](docs/perf/spark_skew_and_tuning.md) | Historical VM run |
| Partition and cluster trade-offs | [BigQuery measurements](docs/perf/bigquery_partition_cluster.md) | Historical bounded queries |
| Replay and CDC semantics | [Integration tests](tests/streaming_cdc/integration/) | CI fixture |
| Traceable data lineage | [Marquez capture](docs/evidence/m8/marquez-ci-fixture-lineage.png) and [provenance](docs/evidence/m8/m8_2_ci_fixture_lineage.md) | CI fixture; not a live capture |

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
