with src as (
    select
        cast(ship_date as date) as ship_date,
        cast(delivery_date as date) as delivery_date,
        trim(cast(shipment_id as string)) as shipment_id,
        trim(cast(order_id as string)) as order_id,
        trim(cast(status as string)) as shipment_status,
        trim(cast(carrier as string)) as carrier
    from {{ source('commerce_raw', 'raw_shipments') }}
)

select
    ship_date,
    delivery_date,
    shipment_id,
    order_id,
    shipment_status,
    carrier,
    false as is_deleted
from src
{{ m3_dedupe_qualify(
    'shipment_id',
    ['ship_date', 'delivery_date', 'order_id', 'shipment_status', 'carrier'],
    ['shipment_id']
) }}
