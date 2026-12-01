# Data roles and the modern stack

## Roles and handoffs

| Role | Main responsibility | Typical output | Typical tools | DataForge touchpoints | Handoff contract |
|---|---|---|---|---|---|
| Data Engineer (DE) | Acquire, validate, and deliver reliable data; operate ingestion and recovery. | Versioned datasets, manifests, pipeline status, and freshness evidence. | Python, SQL, Cloud Storage, BigQuery, Cloud Run Jobs, Workflows. | `configs/sources.csv`, `src/dataforge/ingestion.py`, `src/dataforge/weather.py`, `src/dataforge/dq/`, `cloud/jobs/week5/`. | Give the next role a schema, keys, event time, correction rules, freshness target, and known quality limits. |
| Data Analyst (DA) | Turn a business question into a defined metric, query, and explanation. | Reconciled SQL analysis, metric definition, or report. | SQL, BigQuery, Power BI, spreadsheets, visualization. | `docs/metric_contract.md`, `dbt/dataforge/models/marts/`, `dashboards/P5/DataForge/DataForge.SemanticModel/definition/model.tmdl`. | State the population, grain, time window, filters, exclusions, and acceptance result. |
| Data Scientist (DS) | Frame analytical questions and test statistical or predictive ideas with reproducible data. | Analysis, experiment record, and measured model or hypothesis limits. | Python, SQL, statistics, notebooks, local Spark when scale requires it. | `labs/spark_nyc_taxi/`, `labs/learning/`, `docs/expected_fixture_metrics.json`. | Give DE or MLE the target definition, input population, label timing, assumptions, evaluation split, and failure cases. |
| Machine Learning Engineer (MLE) | Package and operate a model as a dependable software component. | Versioned model, inference interface, deployment, monitoring, and rollback plan. | Python, containers, APIs, CI, model registry and serving services. | `docs/cloud/syllabus_mapping.md` documents the service boundary; DataForge has no deployed model-serving path. | Document the input schema, freshness needs, latency target, monitoring thresholds, and rollback behavior for consuming teams. |
| Analytics Engineer (AE) | Turn validated source data into tested, documented analytical models. | Staging, intermediate, and mart models with tests and grain definitions. | SQL, dbt, Git, CI, semantic models. | `dbt/dataforge/models/`, `dbt/dataforge/dbt_project.yml`, `dashboards/P5/DataForge/DataForge.SemanticModel/definition/model.tmdl`. | Give DA and BI owners model grain, keys, metric logic, tests, freshness, and breaking-change notes. |

The handoffs make assumptions explicit. A downstream role should not have to infer a field's meaning, time zone, or treatment of corrections from a query.

## Modern stack map

| Layer | DataForge path | GCP service or pattern | Azure or Fabric counterpart |
|---|---|---|---|
| Sources | `configs/sources.csv`; `contracts/weather_landing.v1.yaml` | External HTTP or file source; Cloud Storage when a file is staged | External source; ADLS Gen2 when a file is staged |
| Ingestion | `src/dataforge/ingestion.py`; `src/dataforge/weather.py`; `cloud/jobs/week7_weather/weather_job.py` | Cloud Run Jobs with Workflows for finite jobs | Data Factory or Fabric pipelines; similar orchestration goals, different service boundaries |
| Lake | `cloud/jobs/week5/`; `cloud/terraform/week7_ops/` | Cloud Storage; BigLake can support interoperability with BigQuery | ADLS Gen2; OneLake is a unified Fabric surface, while GCS and BigQuery remain separate services |
| Warehouse | `dbt/dataforge/models/`; `cloud/sql_bigquery/week5/` | BigQuery analytics warehouse | Fabric Warehouse |
| Transform | `dbt/dataforge/models/staging/`; `dbt/dataforge/models/marts/` | BigQuery SQL models, commonly run with dbt | Fabric Warehouse SQL and Fabric pipelines; SQL behavior and capacity model differ |
| Orchestration | `cloud/workflows/week7_workflow.yaml`; `cloud/workflows/week7_weather_workflow.yaml` | Workflows, Cloud Run Jobs, and Cloud Scheduler when a trigger is needed | Data Factory or Fabric pipelines; not a feature-for-feature replacement |
| Quality and observability | `src/dataforge/dq/`; `quality/gx/`; `cloud/terraform/week9_dataops/metrics.tf` | Data quality checks, Cloud Logging, and Cloud Monitoring | Fabric pipeline monitoring and Azure Monitor |
| Governance | `governance/classification.yml`; `docs/cloud/iam_matrix.md`; `docs/cloud/week7/security_iam.md` | Cloud IAM and Secret Manager | Microsoft Entra ID and Azure RBAC; Key Vault is a nearby Secret Manager concept, not an exact match |
| BI | `dashboards/P5/DataForge/DataForge.SemanticModel/definition/model.tmdl`; `scripts/export_powerbi_gold.py` | BigQuery as a source; Looker or Looker Studio for GCP reporting | Power BI and Fabric semantic models; the checked-in DataForge model is local, not a published service |
| ML | `docs/cloud/syllabus_mapping.md` records this boundary | Vertex AI is a possible service, not used by this project | Azure Machine Learning is a possible service, not used by this project |

The map describes nearby capabilities, not portability or deployment claims. In particular, Cloud Storage is object storage rather than an ADLS filesystem, and a bucket plus BigQuery does not provide Fabric Lakehouse transaction behavior. Workflows and Cloud Run Jobs are an assembled choice for finite runs, not a complete Data Factory clone. DataForge has no trained or served ML model, and its Power BI artifacts are not published to a Power BI service.

## Explain-back

**Why are sources, ingestion, a lake, and a warehouse separate layers?** Sources describe where data starts; ingestion validates and records it; the lake keeps file-oriented data; the warehouse supports analytical queries and models.

**What should a DE hand to an AE?** A schema and contract that identify keys, grain, event time, correction behavior, freshness, and known quality limits.

**What makes an analytics model useful to a DA?** Its grain, metric logic, filters, tests, and freshness are documented so the analyst can answer a question without rebuilding the data rules.

**When does a DS need help from a DE?** When experiments depend on stable event definitions, reproducible history, late corrections, or features whose availability must be known at prediction time.

**What changes when an experiment moves to MLE work?** The model gains a versioned interface, deployment and monitoring behavior, operational limits, and a rollback path.

**Why are Workflows plus Cloud Run not the same as Data Factory?** They can orchestrate finite jobs, but they use different services, integrations, identity boundaries, and operating models.

**Does the stack map mean every cloud service is deployed?** No. It distinguishes implemented paths from nearby service concepts and says when a model or service is not used.
