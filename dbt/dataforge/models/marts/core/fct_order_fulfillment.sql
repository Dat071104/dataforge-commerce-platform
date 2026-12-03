{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key='order_id',
        partition_by={
            'field': 'ordered_date',
            'data_type': 'date',
            'granularity': 'day'
        },
        on_schema_change='fail',
        cluster_by=['province_id', 'order_status']
    )
}}

with orders_scope as (
    select
        o.order_id,
        o.customer_id,
        o.province_id,
        o.order_date as ordered_date,
        cast(format_date('%Y%m%d', o.order_date) as int64)
            as ordered_date_key,
        o.order_status,
        o.is_deleted,
        pay.first_paid_date,
        cast(format_date('%Y%m%d', pay.first_paid_date) as int64)
            as first_paid_date_key,
        ship.first_shipped_date,
        cast(format_date('%Y%m%d', ship.first_shipped_date) as int64)
            as first_shipped_date_key,
        ship.last_delivered_date,
        cast(format_date('%Y%m%d', ship.last_delivered_date) as int64)
            as last_delivered_date_key,
        coalesce(ship.order_item_count, 0) as order_item_count,
        coalesce(ship.shipped_item_count, 0) as shipped_item_count,
        coalesce(ship.delivered_item_count, 0) as delivered_item_count,
        coalesce(ship.shipment_count, 0) as shipment_count
    from {{ ref('int_commerce__orders_current') }} as o
    left join {{ ref('int_commerce__order_payments_agg') }} as pay
        on o.order_id = pay.order_id
    left join {{ ref('int_commerce__order_shipments_agg') }} as ship
        on o.order_id = ship.order_id
    {% if is_incremental() %}
        where
            {{ m3_incremental_date_filter('o.order_date') }}
            or {{ m3_incremental_date_filter('pay.last_payment_date') }}
            or {{ m3_incremental_date_filter('ship.first_shipped_date') }}
            or {{ m3_incremental_date_filter('ship.last_delivered_date') }}
    {% endif %}
)

select
    b.order_id,
    b.ordered_date_key,
    b.ordered_date,
    b.first_paid_date_key,
    b.first_paid_date,
    b.first_shipped_date_key,
    b.first_shipped_date,
    b.last_delivered_date_key,
    b.last_delivered_date,
    coalesce(dc.customer_key, {{ m3_unknown_key() }}) as customer_key,
    coalesce(dprov.province_key, {{ m3_unknown_key() }}) as province_key,
    b.customer_id,
    b.province_id,
    b.order_status,
    b.is_deleted,
    b.order_item_count,
    b.shipped_item_count,
    b.delivered_item_count,
    b.shipment_count,
    date_diff(b.first_paid_date, b.ordered_date, day)
        as days_order_to_first_paid,
    date_diff(b.first_shipped_date, b.ordered_date, day)
        as days_order_to_first_ship,
    date_diff(b.last_delivered_date, b.first_shipped_date, day)
        as days_ship_to_last_delivery,
    coalesce(
        date_diff(b.last_delivered_date, b.first_shipped_date, day) > 3,
        false
    ) as is_late_over_3_days
from orders_scope as b
left join {{ ref('dim_province') }} as dprov
    on
        b.province_id = dprov.province_id
        and not dprov.is_unknown
left join {{ ref('dim_customer') }} as dc
    on
        b.customer_id = dc.customer_id
        and not dc.is_unknown
        and b.ordered_date >= dc.valid_from
        and (dc.valid_to is null or b.ordered_date < dc.valid_to)
