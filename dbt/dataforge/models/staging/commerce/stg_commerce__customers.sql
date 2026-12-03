with src as (
    select
        cast(signup_date as date) as signup_date,
        trim(cast(province_id as string)) as province_id,
        trim(cast(customer_id as string)) as customer_id,
        trim(cast(segment as string)) as segment
    from {{ source('commerce_raw', 'raw_customers') }}
)

select
    signup_date,
    province_id,
    customer_id,
    segment,
    false as is_deleted
from src
{{ m3_dedupe_qualify(
    'customer_id',
    ['signup_date', 'province_id', 'segment'],
    ['customer_id']
) }}
