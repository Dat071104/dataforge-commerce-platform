select distinct
    province_id,
    observation_date,
    precipitation_mm,
    temp_max_c,
    weather_source,
    case
        when precipitation_mm is null then null
        else precipitation_mm > numeric '0'
    end as is_rain_day
from {{ ref('stg_commerce__weather_daily') }}
where weather_source = 'synthetic'
