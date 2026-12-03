select weather_source
from {{ ref('mart_sales_weather_daily') }}
where
    calendar_date >= date('{{ var("m3_test_start_date", "2024-01-01") }}')
    and calendar_date <= date('{{ var("m3_test_end_date", "2025-12-31") }}')
    and weather_source is not null
    and weather_source != 'synthetic'
