with src as (
    select
        cast(observation_date as date) as observation_date,
        cast(precipitation_mm as numeric) as precipitation_mm,
        cast(temp_max_c as numeric) as temp_max_c,
        trim(cast(province_id as string)) as province_id,
        trim(cast(source as string)) as weather_source
    from {{ source('commerce_raw', 'raw_weather_daily') }}
)

select
    province_id,
    observation_date,
    precipitation_mm,
    temp_max_c,
    weather_source,
    false as is_deleted
from src
{{ m3_dedupe_qualify(
    'province_id, observation_date',
    ['precipitation_mm', 'temp_max_c', 'weather_source'],
    ['province_id', 'observation_date']
) }}
