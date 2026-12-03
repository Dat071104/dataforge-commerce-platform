{{ config(materialized='table') }}

select
    {{ m3_surrogate_key(['order_id']) }} as order_hub_key,
    order_id
from {{ ref('int_commerce__orders_current') }}
