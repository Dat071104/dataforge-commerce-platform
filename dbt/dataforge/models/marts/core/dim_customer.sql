{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key='customer_key',
        on_schema_change='fail',
        cluster_by=['customer_id', 'is_current']
    )
}}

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
    from {{ ref('int_commerce__customer_scd2_history') }}
),

referenced_customers as (
    select distinct customer_id
    from {{ ref('stg_commerce__orders') }}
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
        -1 as province_id,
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
        -1 as province_id,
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
