with primary_sellers as (
    select
        ps.product_id,
        s.seller_name,
        case
            when count(*) over (partition by ps.product_id) > 1
                then error('Multiple primary sellers for product')
            else ps.seller_id
        end as seller_id
    from {{ ref('stg_commerce__product_sellers') }} as ps
    left join {{ ref('stg_commerce__sellers') }} as s
        on ps.seller_id = s.seller_id
    where ps.is_primary
    qualify row_number() over (
        partition by ps.product_id
        order by ps.seller_id
    ) = 1
)

select
    p.product_id,
    p.category,
    p.subcategory,
    p.base_price,
    p.unit_cogs,
    coalesce(ps.seller_id, '__unknown__') as primary_seller_id,
    coalesce(ps.seller_name, 'Unknown') as primary_seller_name
from {{ ref('stg_commerce__products') }} as p
left join primary_sellers as ps
    on p.product_id = ps.product_id
