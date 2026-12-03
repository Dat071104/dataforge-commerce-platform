with order_item_counts as (
    select
        order_id,
        count(*) as order_item_count
    from {{ ref('stg_commerce__order_items') }}
    group by order_id
),

shipment_headers as (
    select
        order_id,
        count(distinct shipment_id) as shipment_count,
        min(ship_date) as first_shipped_date,
        max(
            case
                when shipment_status = 'delivered' then delivery_date
            end
        ) as max_delivery_date
    from {{ ref('stg_commerce__shipments') }}
    group by order_id
),

delivered_ship_items as (
    select
        s.order_id,
        si.order_item_id,
        (
            s.shipment_status = 'delivered' and s.delivery_date is not null
        ) as is_item_delivered
    from {{ ref('stg_commerce__shipment_items') }} as si
    inner join {{ ref('stg_commerce__shipments') }} as s
        on si.shipment_id = s.shipment_id
),

shipped_items as (
    select
        order_id,
        count(distinct order_item_id) as shipped_item_count,
        count(
            distinct case when is_item_delivered then order_item_id end
        ) as delivered_item_count
    from delivered_ship_items
    group by order_id
)

select
    oic.order_id,
    oic.order_item_count,
    sh.first_shipped_date,
    coalesce(sh.shipment_count, 0) as shipment_count,
    coalesce(si.shipped_item_count, 0) as shipped_item_count,
    coalesce(si.delivered_item_count, 0) as delivered_item_count,
    case
        when
            oic.order_item_count > 0
            and coalesce(si.delivered_item_count, 0) >= oic.order_item_count
            then sh.max_delivery_date
    end as last_delivered_date
from order_item_counts as oic
left join shipment_headers as sh
    on oic.order_id = sh.order_id
left join shipped_items as si
    on oic.order_id = si.order_id
