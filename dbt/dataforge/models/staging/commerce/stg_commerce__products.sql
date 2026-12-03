with src as (
    select
        cast(base_price as numeric) as base_price,
        cast(unit_cogs as numeric) as unit_cogs,
        trim(cast(product_id as string)) as product_id,
        trim(cast(category as string)) as category,
        trim(cast(subcategory as string)) as subcategory
    from {{ source('commerce_raw', 'raw_products') }}
)

select
    base_price,
    unit_cogs,
    product_id,
    category,
    subcategory,
    false as is_deleted
from src
{{ m3_dedupe_qualify(
    'product_id',
    ['base_price', 'unit_cogs', 'category', 'subcategory'],
    ['product_id']
) }}
