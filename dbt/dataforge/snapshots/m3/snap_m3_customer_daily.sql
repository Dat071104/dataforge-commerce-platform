{% snapshot snap_m3_customer_daily %}
{{
    config(
        target_schema='m3_dev',
        unique_key='customer_id',
        strategy='check',
        check_cols=['segment', 'province_id'],
        invalidate_hard_deletes=true
    )
}}
select
    customer_id,
    signup_date,
    province_id,
    segment
from {{ ref('stg_commerce__customers') }}
{% endsnapshot %}
