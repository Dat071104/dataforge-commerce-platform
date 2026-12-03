{{ config(materialized='table') }}

select
    {{ m3_surrogate_key(['product_id']) }} as product_hub_key,
    category
from {{ ref('dim_product') }}
