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
   per-order join (fact grains are never joined directly). gross_amount
   stays the pre-discount sum(gross_item_value); net_order_amount is the
   coherent post-discount sum(net_order_value) basis that completed
   refunds are measured against, so a fully refunded discounted order
   (gross 100, 10% discount, completed refund 90) nets 0.00, not the
   discount amount. refund_amount is sum(completed_refund_amount) (the
   actual completed refunds; a cancelled order without a return records
   0 here while net_revenue is forced to 0). Late columns come from ONE
   latest-change row (qualify row_number() ... = 1), never from
   independent maxima. On incremental runs only the inclusive
   late_arrival_lookback_days window (or the explicit
   late_arrival_backfill_dates partitions) is scanned and rewritten via
   insert_overwrite, with the partition filter pushed into both source
   CTEs before GROUP BY so BigQuery prunes partitions on fct_order_line
   (order_date) and fct_return (return_date); all other partitions are
   untouched. Full refresh starts at a constant lower bound rather than
   an upper-bounded literal so later years are never truncated. #}

with line_agg as (
    select
        order_id,
        order_date,
        order_date_key,
        any_value(customer_key) as customer_key,
        any_value(province_id) as province_id,
        any_value(order_status) as order_status,
        sum(gross_item_value) as gross_amount,
        sum(net_order_value) as net_order_amount
    from {{ ref('fct_order_line') }}
    {% if is_incremental() %}
        where {{ late_arriving_partition_filter('order_date') }}
    {% else %}
        where order_date >= date '2022-01-01'
    {% endif %}
    group by order_id, order_date, order_date_key
),

refund_agg as (
    select
        order_id,
        sum(completed_refund_amount) as completed_refund_amount
    from {{ ref('fct_return') }}
    {% if is_incremental() %}
        {# fct_return requires a return_date partition filter; the order_date
           window restricts the reopened order cohort so late refunds whose
           return_date is after order_date are never dropped. #}
        where
            {{ late_arriving_partition_lower_bound('return_date') }}
            and ({{ late_arriving_partition_filter('order_date') }})
    {% else %}
        where return_date >= date '2022-01-01'
    {% endif %}
    group by order_id
),

latest_changes as (
    select
        c.order_id,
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

late_agg as (
    select
        order_id,
        arrival_lag_days,
        last_event_ts,
        last_source_lsn
    from latest_changes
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
    coalesce(l.net_order_amount, numeric '0') as net_order_amount,
    coalesce(r.completed_refund_amount, numeric '0') as refund_amount,
    case
        when l.order_status = 'cancelled' then numeric '0'
        else greatest(
            coalesce(l.net_order_amount, numeric '0')
            - coalesce(r.completed_refund_amount, numeric '0'),
            numeric '0'
        )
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
    l.order_date >= date '2022-01-01'
    {% if is_incremental() %}
        and ({{ late_arriving_partition_filter('l.order_date') }})
    {% endif %}
