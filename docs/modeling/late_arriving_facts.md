# Late-arriving facts: bounded 7–14 day partition reopen (v1.1.0)

## Problem

Cancellations and refunds can land 7–14 days after `order_date`. Appending
only new partitions loses the correction; rebuilding the whole fact wastes
compute and delays close-out. ADR-0041 bounds the reopen to a declared
14-day window and makes anything later an explicit, auditable backfill.

## Architecture

| Piece | Location | Role |
|---|---|---|
| dbt macro | `dbt/dataforge/macros/late_arriving_window.sql` | Renders the partition filter: bounded window or explicit backfill list |
| Incremental mart | `dbt/dataforge/models/marts/commerce/fct_order_lifecycle_daily.sql` | Per-order lifecycle (`gross_amount`, `refund_amount`, `net_revenue`, `is_late_adjusted`, `arrival_lag_days`, `last_event_ts`, `last_source_lsn`), `insert_overwrite` by `order_date` |
| Exception view | `dbt/dataforge/models/marts/commerce/fct_late_arrival_exceptions.sql` | Out-of-window dead-letter surface with `recommended_backfill_partition` |
| Python reference engine | `src/dataforge/warehouse/late_arriving.py` | Zero-cloud simulator of the same semantics; counts partitions touched per run |
| Vars | `dbt/dataforge/dbt_project.yml` | `late_arrival_lookback_days: 14`, `late_arrival_as_of_date`, `late_arrival_backfill_dates: ""` |

Semantics (identical in SQL and Python):

- Lines (`fct_order_line`) and refunds (`fct_return`) are aggregated
  independently per order before joining — fact grains are never joined
  directly. Existing `fct_order_line` contracts are untouched.
- `recorded_at` vs `order_date` gives `arrival_lag_days`; the latest
  `(event_ts, source_lsn)` wins, stale replays are no-ops.
- Lag `0..14` days → reopen only the affected `order_date` partition(s).
- Lag `> 14` days → dead-letter (`LateArrivalException` in Python,
  `fct_late_arrival_exceptions` in dbt); the partition is left untouched
  until an operator runs explicit backfill for
  `recommended_backfill_partition`.
- BigQuery is targeted by the SQL (matching the existing M3 models);
  nothing in v1.1.0 runs against a live warehouse in CI — the Python
  engine is the executable specification.

## Cost trade-offs vs full refresh

| Strategy | Partitions rewritten per late event | Failure mode |
|---|---|---|
| Full refresh | all | correct but cost grows with table size |
| Bounded reopen (this ADR) | only affected `order_date`s inside the window | bounded, predictable; >14d needs explicit backfill |
| Unbounded reopen | only affected partitions, any lag | no close-out guarantee; history never settles |

With `require_partition_filter=true` and the macro-rendered filter, a
D+7 cancellation rewrites one partition and prunes the rest — the Python
engine's `RunReceipt.partitions_touched` proves this exactly in tests.

## Out-of-window backfill protocol

1. Query `fct_late_arrival_exceptions` (or engine `dead_letter`) for
   `recommended_backfill_partition` values.
2. Re-run with `--vars "{late_arrival_backfill_dates: 'YYYY-MM-DD,...}'"`
   listing exactly those partitions.
3. Verify the restated partitions reconcile against a full-refresh
   oracle (the Python tests demonstrate this equality).

## CI coverage (`tests/test_v11_late_arriving_facts.py`)

1. D+7 cancellation: only partition `D` touched, status/net zeroed,
   `is_late_adjusted`, lag 7, no duplicates.
2. D+14 boundary partial/full refunds: exact-boundary success, 100%
   equality with the full-refresh oracle across partitions.
3. D+15 event: explicit `LateArrivalException`, partition byte-identical.
4. Explicit backfill: resolves the exception, matches oracle.
5. Replay/out-of-order: byte-for-byte identical partitions, no regression.
6. SQL static verification: macro Jinja render (window + backfill modes,
   invalid lookback rejected), model config checks, classification-meta
   checks for every new column, and `dbt parse --target offline` when dbt
   is installed in the venv (skipped otherwise).
