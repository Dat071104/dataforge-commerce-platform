# Late-arriving facts: bounded 14-day partition reopen (v1.1.0)

## Problem

Cancellations and refunds can land several days after `order_date`.
Within the declared 14-partition reopen window they reconcile in place;
later arrivals dead-letter for explicit backfill. Appending only new
partitions loses corrections, while rebuilding the whole fact wastes
compute and delays close-out. ADR-0041 bounds the reopen to a declared
14-day window and makes anything later an explicit, auditable backfill.

## Architecture

| Piece | Location | Role |
|---|---|---|
| dbt macro | `dbt/dataforge/macros/late_arriving_window.sql` | Renders the partition filter: bounded window or explicit backfill list; validates lookback and ISO dates at compile time |
| Incremental mart | `dbt/dataforge/models/marts/commerce/fct_order_lifecycle_daily.sql` | Per-order lifecycle (`gross_amount`, `net_order_amount`, `refund_amount`, `net_revenue`, `is_late_adjusted`, `arrival_lag_days`, `last_event_ts`, `last_source_lsn`), `insert_overwrite` by `order_date` |
| Exception view | `dbt/dataforge/models/marts/commerce/fct_late_arrival_exceptions.sql` | Out-of-window dead-letter surface with `recommended_backfill_partition` |
| Python reference engine | `src/dataforge/warehouse/late_arriving.py` | Zero-cloud simulator of the same semantics; counts partitions touched per run |
| Vars | `dbt/dataforge/dbt_project.yml` | `late_arrival_lookback_days: 14`, `late_arrival_as_of_date`, `late_arrival_backfill_dates: ""` |

Semantics (identical in SQL and Python for in-domain inputs):

- Lines (`fct_order_line`) and refunds (`fct_return`) are aggregated
  independently per order before joining — fact grains are never joined
  directly. Existing `fct_order_line` contracts are untouched.
- `refund_agg` prunes `fct_return` on its `return_date` partition with a
  lower bound only (`return_date >=` window start in normal mode,
  `>= min(backfill_dates)` in explicit backfill mode) plus the reopened
  `order_date` window predicate, so refunds whose `return_date` is after
  `order_date` are never dropped while `require_partition_filter=true` is
  satisfied on the actual partition column.
- Financial basis is coherent and post-discount: `gross_amount` is
  `sum(gross_item_value)` (pre-discount, informational), `net_order_amount`
  is `sum(net_order_value)`, and `refund_amount` is
  `sum(completed_refund_amount)` from `fct_return` (completed returns only,
  not raw `refund_amount`). `net_revenue` is
  `greatest(net_order_amount - completed_refund_amount, 0)` for
  non-cancelled orders, so a fully refunded discounted order
  (gross 100.00, 10% discount → net 90.00, completed refund 90.00) nets
  `0.00`, not the 10.00 discount amount.
- A cancelled order records its actual completed `refund_amount`
  (default `0` when cancelled without a separate return, or the explicit
  refund when supplied) while `net_revenue` is forced to `0`; cancelling
  alone never invents a refund in either implementation. The Python
  engine additionally rejects out-of-domain refund events (see below)
  where the SQL `greatest(...)` clamps anomalous upstream refunds to 0.
- `arrival_lag_days`, `last_event_ts` and `last_source_lsn` all come from
  ONE latest-change row per order
  (`qualify row_number() over (partition by order_id
  order by recorded_at desc, change_seq desc) = 1`) — never from
  independent maxima over different change rows.
- The latest `(event_ts, source_lsn)` wins, stale replays are no-ops.
  `is_late_adjusted = arrival_lag_days > 0` in both SQL and Python
  (lag 0 → `False`). `fct_late_arrival_exceptions.late_event_count`
  counts only late changes (`lag > 0`), not initial inserts.
- Reopen/dead-letter window is run-date based and covers exactly
  `lookback_days` calendar partitions inclusive:
  `[as_of - (lookback_days - 1), as_of]` (default `14`; for
  `as_of = 2027-01-14` this is `2027-01-01` through `2027-01-14`).
  `as_of` resolves from var `late_arrival_as_of_date`, then var `ds`,
  then dbt `run_started_at`, and fails closed when no date is available.
  A late event is out-of-window when `arrival_lag_days >= lookback_days`
  or when it is a post-order change (`lag > 0`) whose
  `order_date < as_of - (lookback_days - 1)` — for example, a lag-14
  event is dead-lettered because the last in-window lag is 13 for
  `lookback_days = 14`. Out-of-window events are surfaced in
  `fct_late_arrival_exceptions` with
  `recommended_backfill_partition = order_date`, never silently dropped.
  Python expresses the same predicate via
  `apply_events(..., as_of_date=...)`. Explicit backfill
  (`late_arrival_backfill_dates` / `backfill()`) reopens exactly the
  listed partitions.
- Python-only input validation (SQL sources are constrained upstream):
  negative lag (`event_ts.date() < order_date`) raises `ValueError` in
  both `apply_events` and `full_refresh_oracle` before the stale check;
  refunds must satisfy
  `0 <= refund_amount <= net_order_amount` (post-discount basis);
  partial-refund postimages are cumulative and must not regress the
  stored refund (delta-shaped partials raise instead of silently
  regressing); `lookback_days=True` (bool) is rejected; duplicate
  `(key, event_ts, source_lsn)` versions with conflicting payloads are
  rejected deterministically instead of resolving by input order.
- Dead-letter handling is replay-idempotent: appends are deduplicated by
  `(key, event_ts, source_lsn, event_kind)`, and applying a backfill
  event clears every dead-letter entry for that key superseded by the
  applied `(event_ts, source_lsn)` (older entries included).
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
   `is_late_adjusted`, lag 7, no duplicates; refund records the actual
   completed refund (0 without a return, explicit amount when supplied).
2. D+13 boundary partial/full refunds: exact in-window boundary success
   (lag 13 is the last in-window day of 14 partitions), 100% equality
   with the full-refresh oracle across partitions; D+14 dead-letters.
3. D+15 event: explicit `LateArrivalException`, partition byte-identical;
   replaying it twice leaves exactly one dead-letter entry.
4. Explicit backfill: resolves the exception (a superseding newer event
   clears older dead-letters), matches oracle.
5. Replay/out-of-order: byte-for-byte identical partitions, no regression.
6. Discounted full-return parity: gross 100.00, 10% discount → net basis
   90.00, completed refund 90.00 → `net_revenue` 0.00.
7. Multi-event batches: partial at D+5 then cancellation at D+7 in
   reversed input order matches the oracle.
8. Boundary/validation: lag −1 rejected (engine and oracle), lag 0 →
   `is_late_adjusted=False`, lag 14 applies, lag 15 dead-letters;
   `refund > net_order_amount` and negative refunds rejected; successive
   cumulative partials apply, regressing partials rejected;
   `lookback_days=True` rejected; conflicting same-`(ts, lsn)` duplicates
   rejected.
9. `as_of = D+21` with an event at D+14 dead-letters instead of being
   silently dropped outside the reopen window.
10. SQL static verification: macro Jinja render (window + backfill modes,
    invalid lookback/ISO dates rejected, `ds`/`run_started_at` fallback
    and fail-closed resolution, `2027-01-01` and `2027-06-15` windows),
    `QUALIFY ROW_NUMBER()` latest row,
    `completed_refund_amount`/`net_order_value` basis, `as_of`
    exception predicate, model config checks, rendered lifecycle CTE
    partition-pushdown verification, classification-meta checks for every
    new column, and `dbt parse --target offline` when dbt is installed in
    the venv (skipped otherwise).
