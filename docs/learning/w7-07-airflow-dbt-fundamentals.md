# W7-07 — Airflow and dbt fundamentals

## Resources
- [Astronomer Academy — Airflow 101](https://academy.astronomer.io/) — accessed 2026-12-01. The page retrieval succeeded, but the required curl HEAD check returned HTTP 403; the link could not be verified on 2026-12-01 and is retained. No course completion is asserted.
- [dbt Fundamentals](https://learn.getdbt.com/) — accessed 2026-12-01; the course catalog was reachable, but no learner progress was inspected.

Completion: not confirmed by the owner

## What this week asks
Separate workflow orchestration from transformation logic. An orchestrator schedules and coordinates tasks with dependencies and failure handling; dbt expresses SQL transformations, tests, and model dependencies. The two tools have different responsibilities even when one DAG invokes dbt.

## Concept → DataForge map
| Concept | DataForge path | How it connects |
|---|---|---|
| Finite job orchestration | `cloud/workflows/week7_workflow.yaml` | Defines workflow steps for the repository's GCP batch path. |
| Weather workflow contract | `cloud/workflows/week7_weather_workflow.yaml`, `tests/cloud/week7/test_workflow_client.py` | Keeps workflow inputs and expected orchestration behavior reviewable. |
| SQL model dependency chain | `dbt/dataforge/models/weather/staging/stg_weather_mini3_landing.sql`, `dbt/dataforge/models/weather/intermediate/int_weather_daily.sql`, `dbt/dataforge/models/weather/marts/mart_weather_province_daily.sql` | Separates source staging, intermediate aggregation, and published mart. |

## Exercises on DataForge
Run these from the repository root in PowerShell.
```powershell
.\.venv\Scripts\python.exe -m pytest tests/cloud/week7/test_workflow_client.py -q
rg --files dbt/dataforge/models/weather
rg -n "tasks|arguments|service_account" cloud/workflows/week7_weather_workflow.yaml
```
Expected results: workflow-client tests pass, the three dbt layers are listed, and the workflow search shows task wiring. An orchestration task should pass explicit inputs and produce evidence that its dependency completed.

## Explain-back
1. What belongs in the DAG or workflow layer?
2. What belongs in a dbt model?
3. Why should a task's retry policy match its side effects?
4. What does a model dependency graph help an operator understand?
5. Why is a workflow's green status not by itself proof of correct business totals?

## Where DataForge goes deeper
M5 develops the orchestration path with SLOs and recovery evidence. M3 and M4 strengthen model contracts and incremental correctness.
