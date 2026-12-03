with src as (
    select
        cast(valid_from as date) as valid_from,
        cast(valid_to as date) as valid_to,
        trim(cast(customer_id as string)) as customer_id,
        trim(cast(segment as string)) as segment
    from {{ source('commerce_raw', 'raw_customer_segments') }}
)

select
    valid_from,
    valid_to,
    customer_id,
    segment,
    false as is_deleted
from src
{{ m3_dedupe_qualify(
    'customer_id, valid_from',
    ['valid_to', 'segment'],
    ['customer_id', 'valid_from']
) }}
