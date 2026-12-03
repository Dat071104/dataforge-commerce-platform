{{ config(
    materialized='table',
    partition_by={'field': 'order_date', 'data_type': 'date'},
    require_partition_filter=true
) }}

select
    f.order_item_id as order_line_link_key,
    {{ m3_surrogate_key(['f.order_id']) }} as order_hub_key,
    {{ m3_surrogate_key(['p.product_id']) }} as product_hub_key,
    {{ m3_surrogate_key(['c.customer_id']) }} as customer_hub_key,
    f.customer_key as customer_version_key,
    f.order_date,
    f.fulfilled_sales_proxy
from {{ ref('fct_order_line') }} as f
left join {{ ref('dim_product') }} as p on f.product_key = p.product_key
left join {{ ref('dim_customer') }} as c on f.customer_key = c.customer_key
where f.order_date between date '2024-01-01' and date '2025-12-31'
