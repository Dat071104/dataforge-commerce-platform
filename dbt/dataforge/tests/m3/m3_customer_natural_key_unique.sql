select
    customer_id,
    valid_from,
    count(*) as row_count
from {{ ref('dim_customer') }}
where not is_unknown
group by customer_id, valid_from
having
    customer_id is null
    or valid_from is null
    or count(*) != 1
