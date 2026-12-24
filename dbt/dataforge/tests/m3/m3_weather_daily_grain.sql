-- Root supplement for the published province-day weather grain.
select
    province_id,
    observation_date
from {{ ref('fct_weather_daily') }}
where observation_date >= date '2024-01-01'
group by province_id, observation_date
having count(*) != 1 or province_id is null or observation_date is null
