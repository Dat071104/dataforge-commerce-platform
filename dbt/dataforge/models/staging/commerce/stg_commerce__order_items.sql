with src as (
    select
        cast(quantity as int64) as quantity,
        cast(unit_price as numeric) as unit_price,
        cast(discount_pct as numeric) as discount_pct,
        trim(cast(order_item_id as string)) as order_item_id,
        trim(cast(order_id as string)) as order_id,
        trim(cast(product_id as string)) as product_id
    from {{ source('commerce_raw', 'raw_order_items') }}
)

select
    order_item_id,
    order_id,
    product_id,
    quantity,
    unit_price,
    discount_pct,
    false as is_deleted
from src
{{ m3_dedupe_qualify(
    'order_item_id',
    ['order_id', 'product_id', 'quantity', 'unit_price', 'discount_pct'],
    ['order_id', 'product_id', 'quantity', 'unit_price', 'discount_pct']
) }}
