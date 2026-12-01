# W3-08 — SQL, Power BI, and dimensional modeling

## Resources
- [SQL Full Course — Data with Baraa](https://youtu.be/SSKVgrwhzus) — accessed 2026-12-01.
- [Power BI Data Modeling Full Course — Data with Baraa](https://www.youtube.com/watch?v=pQSMbRA3O6g) — accessed 2026-12-01. This note does not describe individual video sections.
- *The Data Warehouse Toolkit: The Definitive Guide to Dimensional Modeling*, 3rd edition — Ralph Kimball and Margy Ross.
- [PostgreSQL tutorial](https://www.postgresql.org/docs/current/tutorial.html) and [Microsoft Learn: Power BI](https://learn.microsoft.com/en-us/training/powerplatform/power-bi) — official supplemental references, accessed 2026-12-01.

Completion: not confirmed by the owner

## What this week asks
Read and write analytical SQL, choose a fact-table grain before adding measures, model dimensions around business questions, and trace a semantic model into a report. The book supplies the dimensional-modeling reference; the repository examples below show which concepts are already implemented.

## Concept → DataForge map
| Concept | DataForge path | How it connects |
|---|---|---|
| Relational transformations | `dbt/dataforge/models/staging/stg_week5_orders.sql` | Starts from landed order data and names the fields used downstream. |
| Business-process fact | `dbt/dataforge/models/marts/fct_week7_order_reconciliation.sql` | Produces a reconciliation grain and explicit measures. |
| Book Ch. 1 — dimensional primer | `dashboards/P5/DataForge/DataForge.SemanticModel/definition/tables/dim_date.tmdl`, `dashboards/P5/DataForge/DataForge.SemanticModel/definition/tables/fct_order_item.tmdl` | Compare the primer's grain/fact/dimension framing with the semantic model. |
| Book Ch. 3 — retail sales case | `dashboards/P5/DataForge/DataForge.SemanticModel/definition/tables/fct_order_item.tmdl`, `dashboards/P5/DataForge/DataForge.SemanticModel/definition/tables/dim_product.tmdl` | Map the retail case-study pattern to the closest order-item reporting model; the business domains are not identical. |
| Book Ch. 6 — order management | `dbt/dataforge/models/marts/fct_week7_order_reconciliation.sql` | Compare order lifecycle events with the repository's reconciliation fact. |
| Book Ch. 19 — ETL subsystems | `src/dataforge/ingestion.py`, `dbt/dataforge/models/staging/stg_week5_orders.sql` | Connect ETL stages to the ingestion boundary and warehouse staging layer. |
| Star-schema dimensions and fact tables | `dashboards/P5/DataForge/DataForge.SemanticModel/definition/tables/dim_date.tmdl`, `dashboards/P5/DataForge/DataForge.SemanticModel/definition/tables/dim_customer.tmdl`, `dashboards/P5/DataForge/DataForge.SemanticModel/definition/tables/fct_order_item.tmdl` | Makes date, customer, and order-item relationships visible in the semantic model. |
| Report relationships | `dashboards/P5/RELATIONSHIPS.csv` | Records the report model's relationship edges for review. |

## Exercises on DataForge
Run these from the repository root in PowerShell.
```powershell
rg --files dashboards/P5/DataForge/DataForge.SemanticModel/definition/tables
.\.venv\Scripts\python.exe -m pytest tests/test_powerbi_export.py -q
rg -n "." dashboards/P5/RELATIONSHIPS.csv
```
Expected results: the first command lists the semantic-model tables, the export tests pass, and the last command prints the relationship rows. Before adding a measure, state the grain in one sentence and identify the dimensions that can filter it.

## Explain-back
1. What business event does one row in a fact table represent?
2. Why should a measure not change meaning when a dimension is added?
3. What is the job of a dimension table in a star schema?
4. How can a relationship direction change a report result?
5. Why check totals in SQL before trusting a visual?

## Where DataForge goes deeper
M3 builds a governed warehouse and adds stronger model tests. M9 packages the model and review evidence for another engineer.
