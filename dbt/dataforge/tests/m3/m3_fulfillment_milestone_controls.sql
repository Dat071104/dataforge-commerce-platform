select
    order_id,
    order_item_count,
    delivered_item_count,
    first_shipped_date,
    last_delivered_date,
    days_ship_to_last_delivery
from {{ ref('fct_order_fulfillment') }}
where
    ordered_date between date('2022-01-01') and date('2026-12-31')
    and (
        (
            delivered_item_count < order_item_count
            and last_delivered_date is not null
        )
        or (
            last_delivered_date is not null
            and days_ship_to_last_delivery
            != date_diff(last_delivered_date, first_shipped_date, day)
        )
    )
