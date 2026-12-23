# M8.2 lineage evidence boundary

## Scope

M8.2 adds a **CI_FIXTURE lineage** demonstration for the existing `dataforge_daily_platform` DAG. It does not claim observed lineage from the live M5 soak. The daily DAG and task IDs remain unchanged. CI selects an explicit, cloud-free boundary implementation that seeds and transforms synthetic rows in a local PostgreSQL schema and supplies deterministic local weather and warehouse substitutes.

The fixture is opt-in through `DATAFORGE_M8_CI_FIXTURE=1`. It refuses authorized VM mode, an enabled live schedule, a missing local Postgres DSN, or `dry_run=false`. The ordinary `MockSoakBoundaries` remains a DAG skeleton; it is not treated as data lineage.

## Dataset edges

| Existing task | Fixture inputs | Fixture outputs |
| --- | --- | --- |
| `resolve_soak_run` | — | `run_spec` |
| `commerce_generator_daily` | — | `generated_orders` |
| `commerce_pg16_load` | `generated_orders` | `commerce_orders` |
| `commerce_incremental_extract_bronze` | `commerce_orders` | `bronze_orders` |
| `weather_cloud_run` | — | `weather_daily` |
| `dbt_candidate_build` | `bronze_orders`, `weather_daily` | `candidate_daily` |
| `dq_gates_enforce` (historical fixture: `dq_gates_shadow`) | `candidate_daily` | `dq_results` |
| `wap_publish` | `candidate_daily`, `dq_results` | `mart_daily` |
| `write_run_metadata` | `mart_daily` | `run_metadata` |
| `notify_soak_status` | `run_metadata` | — |

Every fixture dataset uses the namespace `urn:dataforge:m8:ci_fixture`. A custom OpenLineage extractor attaches these edges to the existing Airflow TaskFlow operators; the CI verifier requires one consistent DAG-run ID and START/COMPLETE events for all ten task IDs, plus every expected input/output edge.

Airflow's `dags test` starts the DAG run in the running state and emits a DAG COMPLETE event but no DAG START in this fixture. The verifier requires that DAG COMPLETE and both lifecycle events for every task; it does not manufacture a DAG START.

The verifier binds each task facet to its expected OpenLineage job namespace and name, requires a unique run ID per task, and compares the DAG run ID against the CI fixture database. The committed capture predates this verifier-only strengthening; the events and image were not replaced.

## Isolated image and workflow

The separate CI image uses the reviewed Airflow 3.4.0 / Python 3.11 base digest. The OpenLineage provider lock pins provider 2.21.0 and the versions aligned to the Airflow 3.4.0 Python 3.11 constraints. The image runs `pip check` and import/runtime assertions. It does not modify or deploy the M5 image.

The `m8-lineage.yml` workflow has `contents: read` only. It does not request `id-token`, configure ADC or WIF, authenticate to GCP, ingest cloud metadata, or send notifications. Postgres, Marquez API, and Marquez UI images are pinned by digest. OpenLineage events are written to a local file, reduced to the fields needed for the fixture lineage, and posted to the ephemeral Marquez service. The headless browser captures the actual Marquez lineage UI with an overlay that identifies it as **CI_FIXTURE lineage**.

The workflow uploads sanitized events, a verifier summary, and the screenshot as an artifact. The [reviewed CI fixture evidence](../evidence/m8/m8_2_ci_fixture_lineage.md) records the successful image, Airflow, Marquez and browser run.

## Evidence and sources

- Airflow custom extractors and extraction precedence: [OpenLineage provider 2.21.0 developer guide](https://airflow.apache.org/docs/apache-airflow-providers-openlineage/2.21.0/guides/developer.html).
- Provider and file transport configuration: [OpenLineage provider 2.21.0 configuration reference](https://airflow.apache.org/docs/apache-airflow-providers-openlineage/2.21.0/configurations-ref.html).
- Dependency versions: [Apache Airflow 3.4.0 / Python 3.11 constraints](https://raw.githubusercontent.com/apache/airflow/constraints-3.4.0/constraints-3.11.txt), retrieved 2026-12-10.
- UI/API behavior: [Marquez quickstart](https://marquezproject.ai/docs/quickstart/), [Marquez lineage API](https://marquezproject.ai/docs/api/get-lineage/), and [Marquez 0.50.0 release](https://github.com/MarquezProject/marquez/releases/tag/0.50.0).

The captured result is CI fixture evidence; it is not a record of the live M5 soak.
