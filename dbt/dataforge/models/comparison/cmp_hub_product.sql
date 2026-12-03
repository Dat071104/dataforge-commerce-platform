{{ config(materialized='table') }}

select
    {{ m3_surrogate_key(['product_id']) }} as product_hub_key,
    product_id
from {{ ref('dim_product') }}
