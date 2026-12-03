with src as (
    select
        cast(is_primary as bool) as is_primary,
        trim(cast(product_id as string)) as product_id,
        trim(cast(seller_id as string)) as seller_id
    from {{ source('commerce_raw', 'raw_product_sellers') }}
)

select
    is_primary,
    product_id,
    seller_id,
    false as is_deleted
from src
{{ m3_dedupe_qualify(
    'product_id, seller_id',
    ['is_primary'],
    ['product_id', 'seller_id']
) }}
