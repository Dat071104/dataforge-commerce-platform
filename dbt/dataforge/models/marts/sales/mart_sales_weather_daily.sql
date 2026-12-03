{{
    config(
        materialized='table',
        partition_by={
            'field': 'calendar_date',
            'data_type': 'date',
            'granularity': 'day'
        },
        require_partition_filter=true,
        cluster_by=['province_id']
    )
}}

with sales_daily as (
    select
        order_date as calendar_date,
        order_date_key as date_key,
        province_key,
        province_id,
        count(distinct case
            when order_status = 'delivered' and not is_deleted
                then order_id
        end) as delivered_order_count,
        sum(fulfilled_sales_proxy) as fulfilled_sales_proxy,
        sum(fulfilled_cogs_proxy) as fulfilled_cogs_proxy,
        sum(gross_margin_proxy) as gross_margin_proxy
    from {{ ref('fct_order_line') }}
    where order_date between date '2022-01-01' and date '2026-12-31'
    group by 1, 2, 3, 4
),

weather_daily as (
    select
        observation_date as calendar_date,
        observation_date_key as date_key,
        province_key,
        province_id,
        precipitation_mm,
        temp_max_c,
        is_rain_day,
        weather_source
    from {{ ref('fct_weather_daily') }}
    where observation_date between date '2022-01-01' and date '2026-12-31'
)

select
    w.precipitation_mm,
    w.temp_max_c,
    w.is_rain_day,
    coalesce(s.date_key, w.date_key) as date_key,
    coalesce(s.calendar_date, w.calendar_date) as calendar_date,
    coalesce(s.province_key, w.province_key) as province_key,
    coalesce(s.province_id, w.province_id) as province_id,
    coalesce(s.delivered_order_count, 0) as delivered_order_count,
    coalesce(s.fulfilled_sales_proxy, numeric '0') as fulfilled_sales_proxy,
    coalesce(s.fulfilled_cogs_proxy, numeric '0') as fulfilled_cogs_proxy,
    coalesce(s.gross_margin_proxy, numeric '0') as gross_margin_proxy,
    coalesce(w.weather_source, 'synthetic') as weather_source
from sales_daily as s
full outer join weather_daily as w
    on s.calendar_date = w.calendar_date and s.province_id = w.province_id
