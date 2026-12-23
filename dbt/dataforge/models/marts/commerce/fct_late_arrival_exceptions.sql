{{
    config(
        materialized='view'
    )
}}
{# v1.1.0 out-of-window dead-letter surface (ADR-0041). One row per order
   whose latest recorded change is outside the inclusive reopen window of
   late_arrival_lookback_days calendar partitions: either arrival_lag_days
   >= lookback_days, or a post-order change (lag > 0) whose order_date
   partition lies before date_sub(as_of, interval (lookback_days - 1) day).
   For lookback 14 and as_of 2027-01-14 the reopen window is 2027-01-01
   through 2027-01-14; a lag-14 event processed at as_of = order_date + 21
   is surfaced here instead of being silently dropped.
   recommended_backfill_partition is the exact order_date partition an
   operator must reopen (var late_arrival_backfill_dates) to reconcile.
   Latest-change columns come from ONE latest-change row (qualify
   row_number() ... = 1); late_event_count counts only late changes
   (lag > 0), not inserts. #}

with latest_changes as (
    select
        c.order_id,
        o.order_date,
        c.recorded_at as last_event_ts,
        c.change_seq as last_source_lsn,
        date_diff(date(c.recorded_at), o.order_date, day)
            as arrival_lag_days
    from {{ ref('stg_commerce__order_changes') }} as c
    inner join {{ ref('int_commerce__orders_current') }} as o
        on c.order_id = o.order_id
    qualify row_number() over (
        partition by c.order_id
        order by c.recorded_at desc, c.change_seq desc
    ) = 1
),

latest_change as (
    select
        order_id,
        order_date,
        arrival_lag_days,
        last_event_ts,
        last_source_lsn
    from latest_changes
),

late_counts as (
    select
        c.order_id,
        count(*) as late_event_count
    from {{ ref('stg_commerce__order_changes') }} as c
    inner join {{ ref('int_commerce__orders_current') }} as o
        on c.order_id = o.order_id
    where date_diff(date(c.recorded_at), o.order_date, day) > 0
    group by c.order_id
)

select
    l.order_id,
    l.order_date,
    l.arrival_lag_days,
    l.order_date as recommended_backfill_partition,
    l.last_event_ts,
    l.last_source_lsn,
    coalesce(cnt.late_event_count, 0) as late_event_count
from latest_change as l
left join late_counts as cnt
    on l.order_id = cnt.order_id
where
    l.arrival_lag_days >= {{ late_arrival_lookback_days() | trim }}
    or (
        l.arrival_lag_days > 0
        and l.order_date < date_sub(
            cast('{{ late_arrival_as_of_date() | trim }}' as date),
            interval {{ (late_arrival_lookback_days() | trim | int) - 1 }} day
        )
    )
