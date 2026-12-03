{{
    config(
        materialized='incremental',
        incremental_strategy='insert_overwrite',
        partition_by={
            'field': 'snapshot_date',
            'data_type': 'date',
            'granularity': 'day'
        },
        require_partition_filter=true,
        on_schema_change='fail',
        cluster_by=['product_id']
    )
}}

{% if is_incremental() %}
    {% set validation_sql %}
with m3_current_output as (
    select
        cast(format_date('%Y%m%d', i.snapshot_date) as int64)
            as snapshot_date_key,
        i.snapshot_date,
        coalesce(dp.product_key, {{ m3_unknown_key() }}) as product_key,
        i.product_id,
        i.quantity_in_stock,
        i.reorder_point,
        (i.quantity_in_stock <= i.reorder_point) as is_below_reorder
    from {{ ref('stg_commerce__inventory') }} as i
    left join {{ ref('dim_product') }} as dp
        on
            i.product_id = dp.product_id
            and not dp.is_unknown
)
{% if is_incremental() %}
    ,

    m3_prior_output as (
        select *
        from {{ this }}
        where snapshot_date between date '2022-01-01' and date '2026-12-31'
    ),

    m3_old_history as (
        select to_json_string(t) as row_value
        from m3_prior_output as t
        where not ({{ m3_incremental_date_filter('snapshot_date') }})
    ),

    m3_new_history as (
        select to_json_string(t) as row_value
        from m3_current_output as t
        where not ({{ m3_incremental_date_filter('snapshot_date') }})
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
        select distinct snapshot_date
        from m3_prior_output
        where {{ m3_incremental_date_filter('snapshot_date') }}
        except distinct
        select distinct snapshot_date from m3_current_output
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
    select
        cast(format_date('%Y%m%d', i.snapshot_date) as int64)
            as snapshot_date_key,
        i.snapshot_date,
        coalesce(dp.product_key, {{ m3_unknown_key() }}) as product_key,
        i.product_id,
        i.quantity_in_stock,
        i.reorder_point,
        (i.quantity_in_stock <= i.reorder_point) as is_below_reorder
    from {{ ref('stg_commerce__inventory') }} as i
    left join {{ ref('dim_product') }} as dp
        on
            i.product_id = dp.product_id
            and not dp.is_unknown
)

select *
from m3_current_output
{% if is_incremental() %}
    where {{ m3_incremental_date_filter('snapshot_date') }}
{% endif %}
