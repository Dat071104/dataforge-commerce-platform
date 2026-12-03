{{ config(materialized='table') }}

select distinct
    {{ m3_surrogate_key(['customer_id']) }} as customer_hub_key,
    customer_id
from {{ ref('dim_customer') }}
