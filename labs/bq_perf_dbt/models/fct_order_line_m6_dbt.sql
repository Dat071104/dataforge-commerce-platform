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
        cluster_by=['product_id', 'customer_id'],
        on_schema_change='fail',
        labels={
            'team': 'dataforge',
            'phase': 'm6',
            'project': 'dataforge',
            'managed_by': 'codex',
            'purpose': 'm6-perf',
            'ttl': '2026-12-23'
        }
    )
}}

select
    order_item_id,
    order_date,
    customer_key,
    product_key,
    customer_id,
    product_id,
    province_id,
    order_status,
    quantity,
    net_order_value,
    fulfilled_sales_proxy
from {{ source('m3_dev', 'fct_order_line') }}
{% if is_incremental() %}
where order_date between date '2025-12-29' and date '2025-12-31'
{% else %}
where order_date between date '2022-01-01' and date '2026-12-31'
{% endif %}
