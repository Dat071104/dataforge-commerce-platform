{{
    config(
        materialized='incremental',
        incremental_strategy='insert_overwrite',
        partition_by={
            'field': 'return_date',
            'data_type': 'date',
            'granularity': 'day'
        },
        require_partition_filter=true,
        on_schema_change='fail',
        cluster_by=['province_id', 'product_id', 'return_status']
    )
}}

{% if is_incremental() %}
    {% set validation_sql %}
with m3_current_output as (
    with base_returns as (
        select
            r.return_id,
            r.order_item_id,
            oi.order_id,
            oi.product_id,
            r.return_date,
            cast(format_date('%Y%m%d', r.return_date) as int64)
                as return_date_key,
            o.order_date,
            cast(format_date('%Y%m%d', o.order_date) as int64)
                as order_date_key,
            o.customer_id,
            o.province_id,
            o.is_deleted as is_order_deleted,
            r.refund_amount,
            r.return_status
        from {{ ref('stg_commerce__returns') }} as r
        inner join {{ ref('stg_commerce__order_items') }} as oi
            on r.order_item_id = oi.order_item_id
        inner join {{ ref('int_commerce__orders_current') }} as o
            on oi.order_id = o.order_id
    )

    select
        b.return_id,
        b.order_item_id,
        b.order_id,
        b.return_date_key,
        b.return_date,
        b.order_date_key,
        b.order_date,
        coalesce(dc.customer_key, {{ m3_unknown_key() }}) as customer_key,
        coalesce(dp.product_key, {{ m3_unknown_key() }}) as product_key,
        coalesce(dprov.province_key, {{ m3_unknown_key() }}) as province_key,
        coalesce(dj.junk_flags_key, {{ m3_unknown_key() }}) as junk_flags_key,
        b.customer_id,
        b.product_id,
        b.province_id,
        b.return_status,
        b.is_order_deleted,
        b.refund_amount,
        case
            when b.return_status = 'completed'
                then b.refund_amount
            else numeric '0'
        end as completed_refund_amount,
        1 as return_count
    from base_returns as b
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
            dj.domain_scope = 'returns'
            and dj.status_code
            = coalesce(nullif(b.return_status, ''), '__unknown__')
            and dj.secondary_code = 'none'
            and not dj.is_deleted
)
{% if is_incremental() %}
    ,

    m3_prior_output as (
        select *
        from {{ this }}
        where return_date between date '2022-01-01' and date '2026-12-31'
    ),

    m3_old_history as (
        select to_json_string(t) as row_value
        from m3_prior_output as t
        where not ({{ m3_incremental_date_filter('return_date') }})
    ),

    m3_new_history as (
        select to_json_string(t) as row_value
        from m3_current_output as t
        where not ({{ m3_incremental_date_filter('return_date') }})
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
        select distinct return_date
        from m3_prior_output
        where {{ m3_incremental_date_filter('return_date') }}
        except distinct
        select distinct return_date from m3_current_output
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
    with base_returns as (
        select
            r.return_id,
            r.order_item_id,
            oi.order_id,
            oi.product_id,
            r.return_date,
            cast(format_date('%Y%m%d', r.return_date) as int64)
                as return_date_key,
            o.order_date,
            cast(format_date('%Y%m%d', o.order_date) as int64)
                as order_date_key,
            o.customer_id,
            o.province_id,
            o.is_deleted as is_order_deleted,
            r.refund_amount,
            r.return_status
        from {{ ref('stg_commerce__returns') }} as r
        inner join {{ ref('stg_commerce__order_items') }} as oi
            on r.order_item_id = oi.order_item_id
        inner join {{ ref('int_commerce__orders_current') }} as o
            on oi.order_id = o.order_id
    )

    select
        b.return_id,
        b.order_item_id,
        b.order_id,
        b.return_date_key,
        b.return_date,
        b.order_date_key,
        b.order_date,
        coalesce(dc.customer_key, {{ m3_unknown_key() }}) as customer_key,
        coalesce(dp.product_key, {{ m3_unknown_key() }}) as product_key,
        coalesce(dprov.province_key, {{ m3_unknown_key() }}) as province_key,
        coalesce(dj.junk_flags_key, {{ m3_unknown_key() }}) as junk_flags_key,
        b.customer_id,
        b.product_id,
        b.province_id,
        b.return_status,
        b.is_order_deleted,
        b.refund_amount,
        case
            when b.return_status = 'completed'
                then b.refund_amount
            else numeric '0'
        end as completed_refund_amount,
        1 as return_count
    from base_returns as b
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
            dj.domain_scope = 'returns'
            and dj.status_code
            = coalesce(nullif(b.return_status, ''), '__unknown__')
            and dj.secondary_code = 'none'
            and not dj.is_deleted
)

select *
from m3_current_output
{% if is_incremental() %}
    where {{ m3_incremental_date_filter('return_date') }}
{% endif %}
