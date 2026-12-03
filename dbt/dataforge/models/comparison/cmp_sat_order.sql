{{ config(
    materialized='table',
    partition_by={'field': 'order_date', 'data_type': 'date'},
    require_partition_filter=true
) }}

select
    {{ m3_surrogate_key(['order_id']) }} as order_hub_key,
    order_date,
    province_id
from {{ ref('int_commerce__orders_current') }}
where order_date between date '2024-01-01' and date '2025-12-31'
