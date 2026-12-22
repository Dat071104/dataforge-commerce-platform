{{
    config(
        materialized='incremental',
        incremental_strategy='insert_overwrite',
        partition_by={
            'field': 'order_date',
            'data_type': 'date',
            'granularity': 'day'
        },
        require_partition_filter=true,
        on_schema_change='fail',
        cluster_by=['province_id', 'order_status']
    )
}}

{# v1.1.0 late-arriving lifecycle mart (ADR-0041). Grain: one row per
   order_id. Lines and refunds are aggregated independently before the
   per-order join (fact grains are never joined directly). On incremental
   runs only partitions inside the bounded late_arrival_lookback_days
   window (or the explicit late_arrival_backfill_dates partitions) are
   rewritten via insert_overwrite; all other partitions are untouched. #}

with line_agg as (
    select
        order_id,
        order_date,
        order_date_key,
        any_value(customer_key) as customer_key,
        any_value(province_id) as province_id,
        any_value(order_status) as order_status,
        sum(gross_item_value) as gross_amount
    from {{ ref('fct_order_line') }}
    where order_date between date '2022-01-01' and date '2026-12-31'
    group by order_id, order_date, order_date_key
),

refund_agg as (
    select
        order_id,
        sum(refund_amount) as refund_amount
    from {{ ref('fct_return') }}
    where order_date between date '2022-01-01' and date '2026-12-31'
    group by order_id
),

late_agg as (
    select
        c.order_id,
        max(date_diff(date(c.recorded_at), o.order_date, day))
            as arrival_lag_days,
        max(c.recorded_at) as last_event_ts,
        max(c.change_seq) as last_source_lsn
    from {{ ref('stg_commerce__order_changes') }} as c
    inner join {{ ref('int_commerce__orders_current') }} as o
        on c.order_id = o.order_id
    group by c.order_id
)

select
    l.order_id,
    l.order_date_key,
    l.order_date,
    l.customer_key,
    l.province_id,
    l.order_status,
    a.last_event_ts,
    coalesce(l.gross_amount, numeric '0') as gross_amount,
    coalesce(r.refund_amount, numeric '0') as refund_amount,
    case
        when l.order_status = 'cancelled' then numeric '0'
        else
            coalesce(l.gross_amount, numeric '0')
            - coalesce(r.refund_amount, numeric '0')
    end as net_revenue,
    coalesce(a.arrival_lag_days, 0) > 0 as is_late_adjusted,
    coalesce(a.arrival_lag_days, 0) as arrival_lag_days,
    coalesce(a.last_source_lsn, 0) as last_source_lsn
from line_agg as l
left join refund_agg as r
    on l.order_id = r.order_id
left join late_agg as a
    on l.order_id = a.order_id
where
    l.order_date between date '2022-01-01' and date '2026-12-31'
    {% if is_incremental() %}
        and ({{ late_arriving_partition_filter('l.order_date') }})
    {% endif %}
