{{
    config(
        materialized='view',
        schema='core',
        tags=['m5_soak']
    )
}}

SELECT
    order_id,
    customer_id,
    province_id,
    status AS order_status,
    CAST(order_date AS DATE) AS order_date,
    CAST(order_net_amount AS NUMERIC) AS order_net_amount,
    COALESCE(CAST(is_deleted AS BOOL), FALSE) AS is_deleted,
    CAST(change_seq AS INT64) AS change_seq,
    CAST(source_updated_at AS TIMESTAMP) AS source_updated_at
FROM {{ source('soak_raw', 'commerce_orders') }}
WHERE NOT COALESCE(CAST(is_deleted AS BOOL), FALSE)
