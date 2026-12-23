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
