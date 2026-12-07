{{
    config(
        materialized='table',
        schema='marts',
        alias='cand_mart_soak_commerce_weather_daily',
        tags=['m5_soak']
    )
}}

WITH orders AS (
    SELECT
        order_date,
        province_id,
        COUNT(*) AS order_count,
        SUM(order_net_amount) AS net_sales_vnd
    FROM {{ ref('stg_soak_commerce_orders') }}
    GROUP BY
        order_date,
        province_id
),

weather AS (
    SELECT
        province_id,
        business_date,
        MAX(observation_date) AS observation_date,
        AVG(precipitation_mm) AS precipitation_mm,
        AVG(temp_max_c) AS temp_max_c
    FROM {{ ref('stg_soak_weather_daily') }}
    GROUP BY
        province_id,
        business_date
)

SELECT
    orders.order_date,
    orders.province_id,
    orders.order_count,
    orders.net_sales_vnd,
    weather.observation_date,
    weather.precipitation_mm,
    weather.temp_max_c
FROM orders
LEFT JOIN weather
    ON
        orders.province_id = weather.province_id
        AND orders.order_date = weather.business_date
