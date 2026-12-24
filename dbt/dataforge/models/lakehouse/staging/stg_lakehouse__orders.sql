select
    order_id,
    customer_id,
    order_date,
    province_id,
    status,
    order_net_amount,
    event_time,
    source_lsn,
    transaction_order,
    source_ts_ms
from {{ source('lakehouse_silver', 'orders') }}
where not coalesce(is_deleted, false)
