-- The AOV contract has no persisted column: compare item-context numerator and
-- distinct delivered-order denominator with an order-grain recomputation.
with item_context as (
    select
        product_id,
        sum(fulfilled_sales_proxy) as item_numerator,
        count(distinct order_id) as item_order_denominator
    from {{ ref('fct_order_line') }}
    where
        order_date between date('2022-01-01') and date('2026-12-31')
        and order_status = 'delivered'
        and not is_deleted
    group by product_id
),

order_context as (
    select
        product_id,
        sum(order_sales) as order_numerator,
        count(*) as distinct_delivered_order_denominator
    from (
        select
            product_id,
            order_id,
            sum(fulfilled_sales_proxy) as order_sales
        from {{ ref('fct_order_line') }}
        where
            order_date between date('2022-01-01') and date('2026-12-31')
            and order_status = 'delivered'
            and not is_deleted
        group by product_id, order_id
    ) as order_lines
    group by product_id
)

select
    item_context.product_id,
    item_context.item_numerator,
    order_context.order_numerator,
    item_context.item_order_denominator,
    order_context.distinct_delivered_order_denominator,
    safe_divide(
        item_context.item_numerator, item_context.item_order_denominator
    )
        as aov_from_item_context
from item_context
inner join order_context
    on item_context.product_id = order_context.product_id
where
    item_context.item_numerator != order_context.order_numerator
    or item_context.item_order_denominator
    != order_context.distinct_delivered_order_denominator
