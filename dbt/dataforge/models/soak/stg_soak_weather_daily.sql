{{
    config(
        materialized='view',
        schema='core',
        tags=['m5_soak']
    )
}}

SELECT
    province_id,
    source,
    model,
    request_id,
    CAST(observation_date AS DATE) AS observation_date,
    CAST(business_date AS DATE) AS business_date,
    CAST(precipitation_mm AS FLOAT64) AS precipitation_mm,
    CAST(temp_max_c AS FLOAT64) AS temp_max_c,
    CAST(landed_at AS TIMESTAMP) AS landed_at
FROM {{ source('soak_raw', 'weather_landing') }}
