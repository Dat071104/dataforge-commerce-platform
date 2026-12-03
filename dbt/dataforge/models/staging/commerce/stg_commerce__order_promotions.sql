with src as (
    select
        trim(cast(order_id as string)) as order_id,
        trim(cast(promotion_id as string)) as promotion_id
    from {{ source('commerce_raw', 'raw_order_promotions') }}
)

select
    order_id,
    promotion_id,
    false as is_deleted
from src
{{ m3_dedupe_qualify(
    'order_id, promotion_id',
    ['order_id', 'promotion_id'],
    ['order_id', 'promotion_id']
) }}
