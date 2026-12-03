with conflicting_keys as (
    select
        'orders' as source_model,
        order_id as source_key,
        count(
            distinct to_json_string(
                struct(customer_id, order_date, province_id, status)
            )
        )
            as distinct_payload_count
    from {{ source('commerce_raw', 'raw_orders') }}
    where order_date between date('2022-01-01') and date('2026-12-31')
    group by order_id

    union all

    select
        'order_items' as source_model,
        items.order_item_id as source_key,
        count(
            distinct to_json_string(
                struct(
                    items.order_id,
                    items.product_id,
                    items.quantity,
                    items.unit_price,
                    items.discount_pct
                )
            )
        )
            as distinct_payload_count
    from {{ source('commerce_raw', 'raw_order_items') }} as items
    inner join {{ source('commerce_raw', 'raw_orders') }} as orders
        on items.order_id = orders.order_id
    where orders.order_date between date('2022-01-01') and date('2026-12-31')
    group by items.order_item_id

    union all

    select
        'payments' as source_model,
        payment_id as source_key,
        count(
            distinct to_json_string(
                struct(order_id, payment_date, amount, status, method)
            )
        )
            as distinct_payload_count
    from {{ source('commerce_raw', 'raw_payments') }}
    where payment_date between date('2022-01-01') and date('2026-12-31')
    group by payment_id
)

select
    source_model,
    source_key,
    distinct_payload_count
from conflicting_keys
where distinct_payload_count > 1
