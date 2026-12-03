with src as (
    select
        cast(effective_from as date) as effective_from,
        cast(version as int64) as change_version,
        cast(recorded_at as timestamp) as recorded_at,
        trim(cast(province_id as string)) as province_id,
        trim(cast(customer_id as string)) as customer_id,
        trim(cast(segment as string)) as segment
    from {{ source('commerce_raw', 'raw_customer_changes') }}
)

select
    effective_from,
    province_id,
    change_version,
    recorded_at,
    customer_id,
    segment,
    false as is_deleted
from src
{{ m3_dedupe_qualify(
    'customer_id, change_version',
    ['effective_from', 'province_id', 'recorded_at', 'segment'],
    ['customer_id', 'change_version']
) }}
