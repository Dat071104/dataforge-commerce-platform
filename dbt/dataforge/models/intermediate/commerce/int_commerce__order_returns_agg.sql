select
    oi.order_id,
    count(*) as return_count,
    countif(r.return_status = 'completed') as completed_return_count,
    sum(r.refund_amount) as refund_amount,
    sum(
        case
            when r.return_status = 'completed' then r.refund_amount
            else numeric '0'
        end
    ) as completed_refund_amount
from {{ ref('stg_commerce__returns') }} as r
inner join {{ ref('stg_commerce__order_items') }} as oi
    on r.order_item_id = oi.order_item_id
group by oi.order_id
