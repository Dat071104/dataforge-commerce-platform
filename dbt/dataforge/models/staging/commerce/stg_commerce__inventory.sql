with src as (
    select
        cast(snapshot_date as date) as snapshot_date,
        cast(quantity_in_stock as int64) as quantity_in_stock,
        cast(reorder_point as int64) as reorder_point,
        trim(cast(product_id as string)) as product_id
    from {{ source('commerce_raw', 'raw_inventory') }}
)

select
    snapshot_date,
    quantity_in_stock,
    reorder_point,
    product_id,
    false as is_deleted
from src
{{ m3_dedupe_qualify(
    'snapshot_date, product_id',
    ['quantity_in_stock', 'reorder_point'],
    ['snapshot_date', 'product_id']
) }}
