# ADR 0041: Late-arriving facts use a bounded 14-day partition-reopen window

**Status:** Accepted for v1.1.0.

## Context

Order cancellations and refunds can arrive after the original
`order_date` within or beyond the declared lookback window. A daily
incremental run that only appends new partitions silently loses those
corrections; a full-table rebuild on every arrival rewrites every
partition. The existing M3 facts (`fct_order_line`,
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
- Financial basis is post-discount and coherent: `gross_amount =
  sum(gross_item_value)` (pre-discount, informational), `net_order_amount
  = sum(net_order_value)`, `refund_amount = sum(completed_refund_amount)`
  (completed returns only). `net_revenue =
  greatest(net_order_amount - completed_refund_amount, 0)` for
  non-cancelled orders, and `0` for cancelled orders — which still record
  their actual completed refund (default 0 without a return), in both the
  SQL model and the Python engine. A fully refunded discounted order
  (gross 100.00, 10% discount, completed refund 90.00) therefore nets
  `0.00`, never the discount amount.
- A dbt macro `late_arriving_partition_filter` renders the reopen filter
  from vars: normal mode restates the inclusive window of exactly
  `late_arrival_lookback_days` calendar partitions,
  `order_date between date_sub(as_of, interval (lookback_days - 1) day) and as_of`
  (default 14, so `as_of = 2027-01-14` reopens `2027-01-01` through
  `2027-01-14`; canonical-integer and ISO-date validated at compile
  time), so only partitions inside the window are rewritten. `as_of`
  resolves from var `late_arrival_as_of_date`, then var `ds`, then
  `run_started_at`, and fails closed when none is available. Explicit
  backfill mode (`late_arrival_backfill_dates`, comma-separated ISO
  dates) restates exactly the listed partitions.
- The lifecycle model's `refund_agg` CTE prunes `fct_return` on its
  `return_date` partition with a lower bound only
  (`late_arriving_partition_lower_bound`: normal mode
  `return_date >= date_sub(as_of, interval (lookback_days - 1) day)`,
  explicit backfill `return_date >= min(backfill_dates)`) combined with
  the reopened `order_date` window predicate. Refunds occurring after
  `order_date` (including during explicit backfill) are therefore never
  dropped, while `fct_return`'s `require_partition_filter=true` remains
  satisfied.
- Events arriving after the window are never silently dropped or applied:
  `fct_late_arrival_exceptions` surfaces each affected order with
  `recommended_backfill_partition = order_date` for an explicit backfill.
  "After the window" is the union of `arrival_lag_days >= lookback_days`
  (the last in-window lag is 13 for `lookback_days = 14`) and any
  post-order change (`lag > 0`) whose `order_date` partition lies before
  `date_sub(as_of, interval (lookback_days - 1) day)` — e.g. a lag-14
  event processed at `as_of = order_date + 21` dead-letters instead of
  falling between the lag rule and the run-date window. The Python engine
  expresses the identical predicate with `apply_events(as_of_date=...)`.
- Conflict resolution is deterministic: latest `(event_ts, source_lsn)`
  wins; stale replays are no-ops. `arrival_lag_days`, `last_event_ts` and
  `last_source_lsn` come from ONE latest-change row per order
  (`qualify row_number() ... = 1`); `is_late_adjusted = lag > 0` in both
  implementations; `late_event_count` counts only late changes. The
  pure-Python reference engine in `src/dataforge/warehouse/late_arriving.py`
  mirrors these semantics and counts exact partitions touched per run. It
  also rejects out-of-domain input the SQL layer cannot see: negative
  lag, refunds outside `0 <= refund_amount <= net_order_amount`,
  regressing cumulative partial-refund postimages, bool
  `lookback_days`, and conflicting duplicate `(key, event_ts, source_lsn)`
  versions.
- Dead-letter handling is replay-idempotent: appends are deduplicated by
  `(key, event_ts, source_lsn, event_kind)`, and a backfill event clears
  every dead-letter entry for its key superseded by the applied
  `(event_ts, source_lsn)`.
- New columns (`net_order_amount`, `is_late_adjusted`, `arrival_lag_days`,
  `last_event_ts`, `last_source_lsn`, exception fields) are classified in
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
(Day+7 rewrite, Day+13 boundary vs full-refresh oracle, Day+14
dead-letter, Day+15 dead-letter, explicit backfill incl. supersede
clearing, replay idempotency, discounted full-return parity,
negative-lag/refund-bounds validation, `as_of` window dead-lettering,
SQL static checks) and `docs/modeling/late_arriving_facts.md`.
