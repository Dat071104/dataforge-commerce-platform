{{
    config(
        materialized='table',
        partition_by={
            'field': 'order_date',
            'data_type': 'date',
            'granularity': 'day'
        },
        require_partition_filter=true,
        cluster_by=['province_id', 'order_status']
    )
}}

with lines_by_order as (
    select
        order_id,
        sum(net_order_value) as net_ordered_value,
        sum(fulfilled_sales_proxy) as fulfilled_sales_proxy,
        sum(fulfilled_cogs_proxy) as fulfilled_cogs_proxy,
        sum(gross_margin_proxy) as gross_margin_proxy
    from {{ ref('fct_order_line') }}
    where order_date between date '2022-01-01' and date '2026-12-31'
    group by order_id
),

payments_by_order as (
    select
        order_id,
        sum(payment_amount) as attempted_payment_amount,
        sum(collected_amount) as collected_amount,
        sum(attempt_count) as payment_attempt_count
    from {{ ref('fct_payment') }}
    where payment_date between date '2022-01-01' and date '2026-12-31'
    group by order_id
),

returns_by_order as (
    select
        order_id,
        sum(refund_amount) as refund_amount,
        sum(completed_refund_amount) as completed_refund_amount,
        sum(return_count) as return_count
    from {{ ref('fct_return') }}
    where return_date between date '2022-01-01' and date '2026-12-31'
    group by order_id
)

select
    f.order_id,
    f.ordered_date_key as order_date_key,
    f.ordered_date as order_date,
    f.customer_key,
    f.province_key,
    f.province_id,
    f.order_status,
    f.is_deleted,
    coalesce(l.net_ordered_value, numeric '0') as net_ordered_value,
    coalesce(l.fulfilled_sales_proxy, numeric '0') as fulfilled_sales_proxy,
    coalesce(l.fulfilled_cogs_proxy, numeric '0') as fulfilled_cogs_proxy,
    coalesce(l.gross_margin_proxy, numeric '0') as gross_margin_proxy,
    coalesce(p.attempted_payment_amount, numeric '0')
        as attempted_payment_amount,
    coalesce(p.collected_amount, numeric '0') as collected_amount,
    coalesce(p.payment_attempt_count, 0) as payment_attempt_count,
    coalesce(r.refund_amount, numeric '0') as refund_amount,
    coalesce(r.completed_refund_amount, numeric '0')
        as completed_refund_amount,
    coalesce(r.return_count, 0) as return_count,
    case
        when not f.is_deleted
            then
                coalesce(p.collected_amount, numeric '0')
                - coalesce(l.fulfilled_sales_proxy, numeric '0')
    end as collection_variance
from {{ ref('fct_order_fulfillment') }} as f
left join lines_by_order as l
    on f.order_id = l.order_id
left join payments_by_order as p
    on f.order_id = p.order_id
left join returns_by_order as r
    on f.order_id = r.order_id
where f.ordered_date between date '2022-01-01' and date '2026-12-31'
