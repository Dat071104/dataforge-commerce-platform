with src as (
    select
        cast(order_date as date) as order_date,
        trim(cast(province_id as string)) as province_id,
        trim(cast(order_id as string)) as order_id,
        trim(cast(customer_id as string)) as customer_id,
        trim(cast(status as string)) as order_status
    from {{ source('commerce_raw', 'raw_orders') }}
)

select
    order_id,
    customer_id,
    order_date,
    province_id,
    order_status,
    false as is_deleted
from src
{{ m3_dedupe_qualify(
    'order_id',
    ['customer_id', 'order_date', 'province_id', 'order_status'],
    ['order_date', 'customer_id', 'province_id', 'order_status']
) }}
