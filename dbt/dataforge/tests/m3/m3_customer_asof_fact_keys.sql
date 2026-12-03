select
    line.order_item_id,
    line.customer_id,
    line.customer_key
from {{ ref('fct_order_line') }} as line
left join {{ ref('dim_customer') }} as customer
    on
        line.customer_key = customer.customer_key
        and line.customer_id = customer.customer_id
        and line.order_date >= customer.valid_from
        and (customer.valid_to is null or line.order_date < customer.valid_to)
where
    line.order_date between date('2022-01-01') and date('2026-12-31')
    and line.customer_id is not null
    and customer.customer_key is null
