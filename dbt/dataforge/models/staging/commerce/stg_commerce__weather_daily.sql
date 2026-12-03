with src as (
    select
        cast(province_id as int64) as province_id,
        cast(observation_date as date) as observation_date,
        cast(precipitation_mm as numeric) as precipitation_mm,
        cast(temp_max_c as numeric) as temp_max_c,
        trim(cast(source as string)) as weather_source
    from {{ source('commerce_raw', 'raw_weather_daily') }}
)

select
    province_id,
    observation_date,
    precipitation_mm,
    temp_max_c,
    weather_source
from src
{{ m3_dedupe_qualify(
    'province_id, observation_date',
    ['precipitation_mm', 'temp_max_c', 'weather_source'],
    ['province_id', 'observation_date']
) }}
