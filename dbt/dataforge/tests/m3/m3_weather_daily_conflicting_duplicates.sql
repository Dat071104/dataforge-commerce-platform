select
    province_id,
    observation_date,
    count(*) as physical_row_count,
    count(distinct to_json_string(struct(precipitation_mm, temp_max_c, source)))
        as distinct_payload_count
from {{ source('commerce_raw', 'raw_weather_daily') }}
where observation_date between date('2022-01-01') and date('2026-12-31')
group by province_id, observation_date
having distinct_payload_count > 1
