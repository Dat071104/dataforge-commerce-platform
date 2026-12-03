{{ config(materialized='table') }}

select
    {{ m3_surrogate_key(['customer_id']) }} as customer_hub_key,
    customer_key as customer_version_key,
    segment,
    valid_from,
    valid_to
from {{ ref('dim_customer') }}
