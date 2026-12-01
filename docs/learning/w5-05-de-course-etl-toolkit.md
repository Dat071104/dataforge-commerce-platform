# W5-05 — Data-engineering workflow and ETL design

## Resources
- [Data Engineering Course for Beginners — freeCodeCamp](https://www.freecodecamp.org/news/learn-the-essentials-of-data-engineering) — accessed 2026-12-01. This note does not describe individual course-video sections.
- *The Data Warehouse ETL Toolkit: Practical Techniques for Extracting, Cleaning, Conforming, and Delivering Data*, 1st edition — Ralph Kimball and Joe Caserta.

Completion: not confirmed by the owner

## What this week asks
Trace data from extraction through validation, staging, transformation, and delivery. Keep source facts available, make each step rerunnable, and separate operational metadata from business data. The ETL Toolkit is the assigned book reference; this note maps its broad ETL concerns to repository code without asserting course completion.

## Concept → DataForge map
| Concept | DataForge path | How it connects |
|---|---|---|
| Extract and validate | `src/dataforge/ingestion.py` | Handles source records and validates the local ingestion boundary. |
| Incremental batch state | `src/dataforge/incremental/batch.py` | Tracks batch execution and safe replay behavior. |
| Source events and checkpoints | `dbt/dataforge/models/staging/stg_week5_run_events.sql` | Shapes landed operational events for downstream SQL. |
| Business transformations | `dbt/dataforge/models/intermediate/int_week5_active_orders.sql`, `dbt/dataforge/models/marts/fct_week7_order_reconciliation.sql` | Keeps intermediate logic separate from the published business fact. |

## Exercises on DataForge
Run these from the repository root in PowerShell.
```powershell
.\.venv\Scripts\python.exe -m pytest tests/test_ingestion.py -q
.\.venv\Scripts\python.exe -m pytest tests/incremental/test_batch_runtime.py -q
rg -n "def |class " src/dataforge/ingestion.py
```
Expected results: both focused test modules pass, and the final command lists the ingestion module's public structures. For every pipeline step, write down its input, output, retry behavior, and the evidence that the output is complete.

## Explain-back
1. What is the difference between a source event and a warehouse row?
2. Which transformation should be safe to rerun, and why?
3. Why keep pipeline checkpoints separate from business facts?
4. What belongs in a staging model?
5. How can a row count fail to prove data quality?

## Where DataForge goes deeper
M2 scales the generator and modeling patterns. M3 expands warehouse layers and tests, while M4 adds controlled backfill and updated-at behavior.
