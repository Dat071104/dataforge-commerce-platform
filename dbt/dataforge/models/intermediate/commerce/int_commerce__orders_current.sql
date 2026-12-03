with latest_changes as (
    select
        order_id,
        change_seq,
        change_status,
        is_deleted,
        updated_at
    from {{ ref('stg_commerce__order_changes') }}
    qualify row_number() over (
        partition by order_id
        order by change_seq desc, recorded_at desc
    ) = 1
)

select
    o.order_id,
    o.customer_id,
    o.order_date,
    o.province_id,
    lc.change_seq as latest_change_seq,
    lc.updated_at as latest_updated_at,
    case
        when
            lc.change_status is not null
            and lc.change_status != o.order_status
            then
                error('Order snapshot and latest change_seq state disagree')
        else o.order_status
    end as order_status,
    coalesce(lc.is_deleted, false) as is_deleted
from {{ ref('stg_commerce__orders') }} as o
left join latest_changes as lc
    on o.order_id = lc.order_id
