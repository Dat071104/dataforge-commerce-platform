select
    province_id,
    calendar_date
from {{ ref('mart_sales_weather_daily') }}
where
    calendar_date >= date('{{ var("m3_test_start_date", "2024-01-01") }}')
    and calendar_date <= date('{{ var("m3_test_end_date", "2025-12-31") }}')
group by province_id, calendar_date
having
    province_id is null
    or calendar_date is null
    or count(*) != 1
