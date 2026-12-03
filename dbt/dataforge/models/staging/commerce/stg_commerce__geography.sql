with src as (
    select
        cast(province_id as int64) as province_id,
        trim(cast(province as string)) as province_name,
        trim(cast(region as string)) as region_name
    from {{ source('commerce_raw', 'raw_geography') }}
)

select
    province_id,
    province_name,
    region_name
from src
{{ m3_dedupe_qualify(
    'province_id',
    ['province_name', 'region_name'],
    ['province_id']
) }}
