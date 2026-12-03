with src as (
    select
        trim(cast(shipment_id as string)) as shipment_id,
        trim(cast(order_item_id as string)) as order_item_id
    from {{ source('commerce_raw', 'raw_shipment_items') }}
)

select
    shipment_id,
    order_item_id,
    false as is_deleted
from src
{{ m3_dedupe_qualify(
    'shipment_id, order_item_id',
    ['shipment_id', 'order_item_id'],
    ['shipment_id', 'order_item_id']
) }}
