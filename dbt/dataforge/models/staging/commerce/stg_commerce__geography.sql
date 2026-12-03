with src as (
    select
        trim(cast(province_id as string)) as province_id,
        trim(cast(province as string)) as province_name,
        trim(cast(region as string)) as region_name
    from {{ source('commerce_raw', 'raw_geography') }}
)

select
    province_id,
    province_name,
    region_name,
    false as is_deleted
from src
{{ m3_dedupe_qualify(
    'province_id',
    ['province_name', 'region_name'],
    ['province_id']
) }}
