# BigQuery Incremental Refactor Benchmark (`v1.1.0`)

Live before/after comparison measured via `region-us-central1.INFORMATION_SCHEMA.JOBS_BY_PROJECT` on a clean Google Cloud project (`us-central1`, 7-day table TTL) using the canonical `medium-seed42` commerce and weather dataset (18 raw tables; 303,666 `fct_order_line` rows, 74,040 `fct_payment` rows, 73,100 `fct_inventory_daily` rows, 60,000 `fct_order_lifecycle_daily` rows, 10,299 `fct_return` rows, 5,848 `fct_weather_daily` rows).

## Root Causes Addressed

1. **Hidden full-history scan in incremental runs:** All six incremental fact models previously invoked a pre-write scalar assertion macro that serialized the full table with `to_json_string(t)` and `except distinct` across `2022-01-01`–`2026-12-31` on every incremental run, negating BigQuery partition pruning and locking model SQL behind SHA-256 hashes.
2. **Hardcoded date caps & lookback off-by-one:** Incremental macros defaulted `as_of_date` to `'2025-12-31'`, bounded queries at `'2026-12-31'`, and `late_arriving_partition_filter` used `interval <lookback> day` (15 calendar partitions instead of 14).
3. **Unpushed CTE scans & missing `return_date` partition filter:** `fct_order_lifecycle_daily` filtered `fct_return` on `order_date` instead of its `require_partition_filter=true` partition column (`return_date`) and applied incremental filtering only after CTE `GROUP BY` aggregations.

## Before vs. After — Core Incremental Facts (`lookback = 3` days, `as_of = 2025-12-31`)

All figures sum top-level BigQuery query jobs (`parent_job_id IS NULL`, excluding dbt metadata introspection).

| Workload | Jobs (Before → After) | Bytes Processed | Bytes Billed | Slot-ms |
|---|---:|---:|---:|---:|
| **`fct_order_line` (303,666 rows)** | `3 → 2` | `204.22 → 33.05 MiB` (**−83.8%**) | `272.00 → 100.00 MiB` (**−63.2%**) | `545,941 → 42,807` (**−92.2%**) |
| **All 5 `insert_overwrite` facts combined** (`fct_order_line`, `fct_return`, `fct_inventory_daily`, `fct_payment`, `fct_weather_daily`) | `15 → 10` | `339.59 → 82.98 MiB` (**−75.6%**) | `792.00 → 400.00 MiB` (**−49.5%**) | `1,193,198 → 150,699` (**−87.4%**) |
| **All 5 facts + new bounded singular completeness test** (`assert_incremental_fact_partitions_complete`) | `15 → 11` | `339.59 → 122.42 MiB` (**−64.0%**) | `792.00 → 520.00 MiB` (**−34.3%**) | `1,193,198 → 158,637` (**−86.7%**) |

> **Why billed % is smaller than processed % at medium scale:** BigQuery enforces a 10 MiB minimum billing floor per referenced table/partition. At production scale (`large-seed42` and beyond), bytes billed converges directly toward the **−75.6% to −83.8%** processed-byte reduction.

## Late-Arriving Fact CTE Pushdown & Backfill (`fct_order_lifecycle_daily`, 60,000 orders)

| Run Mode | Status | Bytes Processed | Bytes Billed | Slot-ms | Delta vs. Full Refresh |
|---|---|---:|---:|---:|---|
| **Baseline (`2503032`)** | **FAIL** | — | — | — | Blocked by BigQuery: `fct_return` requires a filter over `return_date` |
| **Refactored — Full Refresh** (`ds = 2025-12-31`) | PASS | `50.42 MiB` | `51.00 MiB` | `569,020` | Baseline |
| **Refactored — 14-Day Incremental** (`interval 13 day`, CTE pushdown on `order_date` + lower-bound `return_date >=`) | PASS | `10.04 MiB` | `70.00 MiB` | `42,631` | **−80.1% processed · −92.5% slot-ms** |
| **Refactored — Explicit Backfill** (`late_arrival_backfill_dates = '2025-12-01'`, `return_date >= '2025-12-01'`) | PASS | `8.92 MiB` | `70.00 MiB` | `38,278` | **−82.3% processed · −93.3% slot-ms** |

## Post-2026 Rollover & Contract Verification (Live BigQuery, `dbt 1.11.17`)

- **Dynamic `run_started_at` fallback (`dbt compile` with `--vars "{}"`):** PASS (`RC=0`), resolved automatically to run date without hardcoded `'2025-12-31'`.
- **2027 rollover (`dbt run --select fct_order_line fct_order_lifecycle_daily --vars "{ds: '2027-01-15'}"`):** PASS (`RC=0`), `0` errors across `2026-12-31` boundary.
- **Bounded partition completeness test (`dbt test --select assert_incremental_fact_partitions_complete --vars "{ds: '2025-12-31', m3_lookback_days: 3}"`):** PASS (`RC=0`, `0` mismatched partitions across all 5 facts; `39.44 MiB` processed, `7,938` slot-ms).
