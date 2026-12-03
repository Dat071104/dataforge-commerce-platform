with src as (
    select
        trim(cast(seller_id as string)) as seller_id,
        trim(cast(seller_name as string)) as seller_name
    from {{ source('commerce_raw', 'raw_sellers') }}
)

select
    seller_id,
    seller_name,
    false as is_deleted
from src
{{ m3_dedupe_qualify(
    'seller_id',
    ['seller_name'],
    ['seller_id']
) }}
