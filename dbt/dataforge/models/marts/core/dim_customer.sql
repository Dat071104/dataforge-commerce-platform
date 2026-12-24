{{
    config(
        materialized='table',
        cluster_by=['customer_id', 'is_current']
    )
}}

{% set use_lakehouse_source = (
    var('customer_scd2_source', 'batch') == 'lakehouse'
    or target.name in ['lakehouse', 'lakehouse_offline']
) %}

with known_history as (
    select
        customer_key,
        customer_id,
        segment,
        province_id,
        signup_date,
        valid_from,
        valid_to,
        is_current,
        version_seq,
        false as is_inferred,
        false as is_unknown
    {% if use_lakehouse_source -%}
        from {{ ref('stg_lakehouse__dim_customer_scd2') }}
        where not is_deleted
    {% else -%}
        from {{ ref('int_commerce__customer_scd2_history') }}
    {% endif %}
),

referenced_customers as (
    select distinct customer_id
    {% if use_lakehouse_source -%}
        from {{ ref('stg_lakehouse__orders') }}
    {% else -%}
        from {{ ref('stg_commerce__orders') }}
    {% endif %}
    where customer_id is not null
),

known_customer_ids as (
    select distinct customer_id
    from known_history
),

inferred_customers as (
    select
        {{ m3_inferred_key('r.customer_id') }} as customer_key,
        r.customer_id,
        'Unknown' as segment,
        '__unknown__' as province_id,
        cast(null as date) as signup_date,
        date '1900-01-01' as valid_from,
        cast(null as date) as valid_to,
        true as is_current,
        1 as version_seq,
        true as is_inferred,
        false as is_unknown
    from referenced_customers as r
    left join known_customer_ids as k
        on r.customer_id = k.customer_id
    where k.customer_id is null
),

unknown_customer as (
    select
        {{ m3_unknown_key() }} as customer_key,
        '__unknown__' as customer_id,
        'Unknown' as segment,
        '__unknown__' as province_id,
        cast(null as date) as signup_date,
        date '1900-01-01' as valid_from,
        cast(null as date) as valid_to,
        true as is_current,
        1 as version_seq,
        false as is_inferred,
        true as is_unknown
)

select * from known_history
union all
select * from inferred_customers
union all
select * from unknown_customer
