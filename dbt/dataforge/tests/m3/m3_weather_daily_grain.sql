-- Root supplement for the published province-day weather grain.
select
    province_id,
    observation_date
from {{ ref('fct_weather_daily') }}
where observation_date between date '2024-01-01' and date '2025-12-31'
group by province_id, observation_date
having count(*) != 1 or province_id is null or observation_date is null
