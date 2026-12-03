{{
    config(
        materialized='incremental',
        incremental_strategy='insert_overwrite',
        partition_by={
            'field': 'order_date',
            'data_type': 'date',
            'granularity': 'day'
        },
        require_partition_filter=true,
        on_schema_change='fail',
        cluster_by=['province_id', 'product_id', 'customer_id']
    )
}}

{% if is_incremental() %}
    {% set validation_sql %}
with m3_current_output as (
    with base_lines as (
        select
            oi.order_item_id,
            oi.order_id,
            o.order_date,
            cast(format_date('%Y%m%d', o.order_date) as int64)
                as order_date_key,
            o.customer_id,
            oi.product_id,
            o.province_id,
            o.order_status,
            o.is_deleted,
            oi.quantity,
            oi.unit_price,
            oi.discount_pct,
            round(cast(oi.quantity as numeric) * oi.unit_price, 2)
                as gross_item_value,
            round(
                cast(oi.quantity as numeric) * oi.unit_price * oi.discount_pct,
                2
            ) as discount_amount,
            round(
                cast(oi.quantity as numeric)
                * oi.unit_price
                * (numeric '1' - oi.discount_pct),
                2
            ) as net_order_value
        from {{ ref('stg_commerce__order_items') }} as oi
        inner join {{ ref('int_commerce__orders_current') }} as o
            on oi.order_id = o.order_id
    ),

    joined as (
        select
            b.order_item_id,
            b.order_id,
            b.order_date_key,
            b.order_date,
            coalesce(dc.customer_key, {{ m3_unknown_key() }}) as customer_key,
            coalesce(dp.product_key, {{ m3_unknown_key() }}) as product_key,
            coalesce(
                dprov.province_key, {{ m3_unknown_key() }}
            ) as province_key,
            coalesce(
                dj.junk_flags_key, {{ m3_unknown_key() }}
            ) as junk_flags_key,
            b.customer_id,
            b.product_id,
            b.province_id,
            b.order_status,
            b.is_deleted,
            b.quantity,
            b.unit_price,
            b.discount_pct,
            b.gross_item_value,
            b.discount_amount,
            b.net_order_value,
            case
                when b.order_status = 'delivered' and not b.is_deleted
                    then b.net_order_value
                else numeric '0'
            end as fulfilled_sales_proxy,
            case
                when b.order_status = 'delivered' and not b.is_deleted
                    then round(
                        cast(b.quantity as numeric)
                        * coalesce(dp.unit_cogs, numeric '0'),
                        2
                    )
                else numeric '0'
            end as fulfilled_cogs_proxy
        from base_lines as b
        left join {{ ref('dim_province') }} as dprov
            on
                b.province_id = dprov.province_id
                and not dprov.is_unknown
        left join {{ ref('dim_product') }} as dp
            on
                b.product_id = dp.product_id
                and not dp.is_unknown
        left join {{ ref('dim_customer') }} as dc
            on
                b.customer_id = dc.customer_id
                and not dc.is_unknown
                and b.order_date >= dc.valid_from
                and (dc.valid_to is null or b.order_date < dc.valid_to)
        left join {{ ref('dim_junk_flags') }} as dj
            on
                dj.domain_scope = 'orders'
                and dj.status_code
                = coalesce(nullif(b.order_status, ''), '__unknown__')
                and dj.secondary_code = 'none'
                and b.is_deleted = dj.is_deleted
    )

    select
        *,
        fulfilled_sales_proxy - fulfilled_cogs_proxy as gross_margin_proxy
    from joined
)
{% if is_incremental() %}
    ,

    m3_prior_output as (
        select *
        from {{ this }}
        where order_date between date '2022-01-01' and date '2026-12-31'
    ),

    m3_old_history as (
        select to_json_string(t) as row_value
        from m3_prior_output as t
        where not ({{ m3_incremental_date_filter('order_date') }})
    ),

    m3_new_history as (
        select to_json_string(t) as row_value
        from m3_current_output as t
        where not ({{ m3_incremental_date_filter('order_date') }})
    ),

    m3_removed_history as (
        select row_value from m3_old_history
        except distinct
        select row_value from m3_new_history
    ),

    m3_added_history as (
        select row_value from m3_new_history
        except distinct
        select row_value from m3_old_history
    ),

    m3_empty_replacement_dates as (
        select distinct order_date
        from m3_prior_output
        where {{ m3_incremental_date_filter('order_date') }}
        except distinct
        select distinct order_date from m3_current_output
    )
{% endif %}

select
 (select count(*) from m3_removed_history) as removed_count,
 (select count(*) from m3_added_history) as changed_count,
 (select count(*) from m3_empty_replacement_dates) as empty_count
{% endset %}
{{ m3_assert_scalar(validation_sql) }}
{% endif %}

with m3_current_output as (
    with base_lines as (
        select
            oi.order_item_id,
            oi.order_id,
            o.order_date,
            cast(format_date('%Y%m%d', o.order_date) as int64)
                as order_date_key,
            o.customer_id,
            oi.product_id,
            o.province_id,
            o.order_status,
            o.is_deleted,
            oi.quantity,
            oi.unit_price,
            oi.discount_pct,
            round(cast(oi.quantity as numeric) * oi.unit_price, 2)
                as gross_item_value,
            round(
                cast(oi.quantity as numeric) * oi.unit_price * oi.discount_pct,
                2
            ) as discount_amount,
            round(
                cast(oi.quantity as numeric)
                * oi.unit_price
                * (numeric '1' - oi.discount_pct),
                2
            ) as net_order_value
        from {{ ref('stg_commerce__order_items') }} as oi
        inner join {{ ref('int_commerce__orders_current') }} as o
            on oi.order_id = o.order_id
    ),

    joined as (
        select
            b.order_item_id,
            b.order_id,
            b.order_date_key,
            b.order_date,
            coalesce(dc.customer_key, {{ m3_unknown_key() }}) as customer_key,
            coalesce(dp.product_key, {{ m3_unknown_key() }}) as product_key,
            coalesce(
                dprov.province_key, {{ m3_unknown_key() }}
            ) as province_key,
            coalesce(
                dj.junk_flags_key, {{ m3_unknown_key() }}
            ) as junk_flags_key,
            b.customer_id,
            b.product_id,
            b.province_id,
            b.order_status,
            b.is_deleted,
            b.quantity,
            b.unit_price,
            b.discount_pct,
            b.gross_item_value,
            b.discount_amount,
            b.net_order_value,
            case
                when b.order_status = 'delivered' and not b.is_deleted
                    then b.net_order_value
                else numeric '0'
            end as fulfilled_sales_proxy,
            case
                when b.order_status = 'delivered' and not b.is_deleted
                    then round(
                        cast(b.quantity as numeric)
                        * coalesce(dp.unit_cogs, numeric '0'),
                        2
                    )
                else numeric '0'
            end as fulfilled_cogs_proxy
        from base_lines as b
        left join {{ ref('dim_province') }} as dprov
            on
                b.province_id = dprov.province_id
                and not dprov.is_unknown
        left join {{ ref('dim_product') }} as dp
            on
                b.product_id = dp.product_id
                and not dp.is_unknown
        left join {{ ref('dim_customer') }} as dc
            on
                b.customer_id = dc.customer_id
                and not dc.is_unknown
                and b.order_date >= dc.valid_from
                and (dc.valid_to is null or b.order_date < dc.valid_to)
        left join {{ ref('dim_junk_flags') }} as dj
            on
                dj.domain_scope = 'orders'
                and dj.status_code
                = coalesce(nullif(b.order_status, ''), '__unknown__')
                and dj.secondary_code = 'none'
                and b.is_deleted = dj.is_deleted
    )

    select
        *,
        fulfilled_sales_proxy - fulfilled_cogs_proxy as gross_margin_proxy
    from joined
)

select *
from m3_current_output
{% if is_incremental() %}
    where {{ m3_incremental_date_filter('order_date') }}
{% endif %}
