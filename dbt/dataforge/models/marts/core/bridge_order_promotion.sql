{{ config(
    materialized='table',
    cluster_by=['order_id', 'promotion_key']
) }}

select
    {{ m3_surrogate_key(['op.order_id', 'op.promotion_id']) }}
        as order_promotion_bridge_key,
    op.order_id,
    coalesce(dp.promotion_key, {{ m3_unknown_key() }}) as promotion_key,
    op.promotion_id,
    count(*) over (partition by op.order_id) as order_promotion_count,
    case
        when
            row_number() over (
                partition by op.order_id order by op.promotion_id
            ) = count(*) over (partition by op.order_id)
            then numeric '1' - (
                count(*) over (partition by op.order_id) - 1
            ) * round(
                numeric '1' / count(*) over (partition by op.order_id), 6
            )
        else round(
            numeric '1' / count(*) over (partition by op.order_id), 6
        )
    end as allocation_weight
from {{ ref('stg_commerce__order_promotions') }} as op
inner join {{ ref('int_commerce__orders_current') }} as o
    on op.order_id = o.order_id
left join {{ ref('dim_promotion') }} as dp
    on op.promotion_id = dp.promotion_id
