# ADR 0041: Late-arriving facts use a bounded 14-day partition-reopen window

**Status:** Accepted for v1.1.0.

## Context

Order cancellations and refunds can arrive 7–14 days after the original
`order_date`. A daily incremental run that only appends new partitions
silently loses those corrections; a full-table rebuild on every arrival
rewrites every partition. The existing M3 facts (`fct_order_line`,
`fct_return`) already use `insert_overwrite` partitioned by date, and
ADR-0019 established the bounded-reopen pattern ("only handles a declared
lateness bound") for the updated-at lab. This decision applies the same
bounded contract to order lifecycle facts. Number 0041 is used because
0040 is allocated on `m8.3/soak-close-prep` and 0026–0039 are reserved.

## Decision

- Add `fct_order_lifecycle_daily` (per-order grain, `marts/commerce`):
  incremental `insert_overwrite`, partitioned by `order_date` (day),
  `require_partition_filter=true`, `on_schema_change='fail'`. Existing
  `fct_order_line` columns and contracts are unchanged; lines and refunds
  are aggregated independently per order before joining.
- A dbt macro `late_arriving_partition_filter` renders the reopen filter
  from vars: normal mode restates
  `order_date between date_sub(as_of, interval late_arrival_lookback_days day) and as_of`
  (default lookback 14), so only partitions inside the window are
  rewritten. Explicit backfill mode (`late_arrival_backfill_dates`,
  comma-separated ISO dates) restates exactly the listed partitions.
- Events arriving after the window are never silently dropped or applied:
  `fct_late_arrival_exceptions` surfaces each affected order with
  `recommended_backfill_partition = order_date` for an explicit backfill.
- Conflict resolution is deterministic: latest `(event_ts, source_lsn)`
  wins; stale replays are no-ops. The pure-Python reference engine in
  `src/dataforge/warehouse/late_arriving.py` mirrors these semantics and
  counts exact partitions touched per run.
- New columns (`is_late_adjusted`, `arrival_lag_days`, `last_event_ts`,
  `last_source_lsn`, exception fields) are classified in
  `dbt/dataforge/models/marts/commerce/_m3_late_facts.yml` following the
  existing M3 `config.meta` convention. They are deliberately not added
  to the legacy Week-9 schema files, so the central classification
  registry and its 55-column Gold coverage contract are unchanged.

## Alternatives considered

Full refresh on every late arrival (correct but rewrites all partitions,
defeating partition pruning); unbounded reopen (any lag rewrites history,
no cost bound, close-out becomes impossible); `merge` on a unique key
(rows can move partitions on late corrections, and partition-overwrite
cost accounting is lost); silently dropping out-of-window events
(unrecoverable revenue drift). All were rejected.

## Consequences

Normal late arrivals cost one partition rewrite per affected
`order_date`; cost grows with affected partitions, not table size.
Arrivals beyond 14 days require an explicit, auditable backfill — an
operator action, not a silent job. The bound is a declared contract: if
a source's real lateness exceeds 14 days, raise
`late_arrival_lookback_days` deliberately rather than reopening
unbounded history. Evidence: `tests/test_v11_late_arriving_facts.py`
(Day+7 rewrite, Day+14 boundary vs full-refresh oracle, Day+15
dead-letter, explicit backfill, replay idempotency, SQL static checks)
and `docs/modeling/late_arriving_facts.md`.
