{{
    config(
        materialized='view'
    )
}}

{# v1.1.0 out-of-window dead-letter surface (ADR-0041). One row per order
   whose latest recorded change arrived after the bounded lookback window.
   recommended_backfill_partition is the exact order_date partition an
   operator must reopen (var late_arrival_backfill_dates) to reconcile. #}

with late_agg as (
    select
        c.order_id,
        o.order_date,
        max(date_diff(date(c.recorded_at), o.order_date, day))
            as arrival_lag_days,
        max(c.recorded_at) as last_event_ts,
        max(c.change_seq) as last_source_lsn,
        count(*) as late_event_count
    from {{ ref('stg_commerce__order_changes') }} as c
    inner join {{ ref('int_commerce__orders_current') }} as o
        on c.order_id = o.order_id
    group by c.order_id, o.order_date
)

select
    order_id,
    order_date,
    arrival_lag_days,
    order_date as recommended_backfill_partition,
    last_event_ts,
    last_source_lsn,
    late_event_count
from late_agg
where arrival_lag_days > {{ var('late_arrival_lookback_days', 14) | int }}
