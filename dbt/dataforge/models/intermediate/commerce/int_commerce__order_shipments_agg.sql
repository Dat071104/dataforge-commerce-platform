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
        min(ship_date) as first_shipped_date
    from {{ ref('stg_commerce__shipments') }}
    group by order_id
),

shipment_item_events as (
    select
        s.order_id,
        case
            when oi.order_id != s.order_id
                then error('Shipment item belongs to another order')
            else si.order_item_id
        end as order_item_id,
        case
            when s.shipment_status = 'delivered' then s.delivery_date
        end as item_delivery_date
    from {{ ref('stg_commerce__shipment_items') }} as si
    inner join {{ ref('stg_commerce__shipments') }} as s
        on si.shipment_id = s.shipment_id
    inner join {{ ref('stg_commerce__order_items') }} as oi
        on si.order_item_id = oi.order_item_id
),

delivered_ship_items as (
    select
        order_id,
        order_item_id,
        min(item_delivery_date) as first_item_delivery_date
    from shipment_item_events
    group by order_id, order_item_id
),

shipped_items as (
    select
        order_id,
        count(distinct order_item_id) as shipped_item_count,
        countif(first_item_delivery_date is not null) as delivered_item_count,
        max(first_item_delivery_date) as last_required_delivery_date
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
            then si.last_required_delivery_date
    end as last_delivered_date
from order_item_counts as oic
left join shipment_headers as sh
    on oic.order_id = sh.order_id
left join shipped_items as si
    on oic.order_id = si.order_id
