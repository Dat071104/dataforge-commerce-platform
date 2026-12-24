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
            'managed_by': 'dataforge',
            'purpose': 'm6-perf',
            'ttl': '2026-12-23'
        }
    )
}}

{% set m6_window_start = var('m6_window_start', '2025-12-29') %}
{% set m6_window_end = var('m6_window_end', '2025-12-31') %}
{% set m6_full_refresh_start = var('m6_full_refresh_start', '2022-01-01') %}
{% set m6_full_refresh_end = var('m6_full_refresh_end', '2026-12-31') %}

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
{# Production lookback form: order_date >= date_sub(_dbt_max_partition, interval N day). #}
where order_date between date('{{ m6_window_start }}') and date('{{ m6_window_end }}')
{% else %}
where order_date between date('{{ m6_full_refresh_start }}') and date('{{ m6_full_refresh_end }}')
{% endif %}
