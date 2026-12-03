{{ config(
    materialized='table',
    partition_by={'field': 'order_date', 'data_type': 'date'},
    require_partition_filter=true
) }}

select
    f.order_item_id,
    f.order_id,
    f.order_date,
    f.province_id,
    p.category,
    c.segment,
    f.fulfilled_sales_proxy
from {{ ref('fct_order_line') }} as f
left join {{ ref('dim_product') }} as p on f.product_key = p.product_key
left join {{ ref('dim_customer') }} as c on f.customer_key = c.customer_key
where f.order_date between date '2024-01-01' and date '2025-12-31'
