select
    order_id,
    promotion_id,
    count(*) as row_count
from {{ ref('bridge_order_promotion') }}
group by order_id, promotion_id
having
    order_id is null
    or promotion_id is null
    or count(*) != 1
