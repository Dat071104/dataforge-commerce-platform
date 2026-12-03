{{ config(materialized='table') }}

with flag_combos as (
    select distinct
        'orders' as domain_scope,
        coalesce(nullif(order_status, ''), '__unknown__') as status_code,
        'none' as secondary_code,
        is_deleted
    from {{ ref('int_commerce__orders_current') }}
    union distinct
    select distinct
        'payments' as domain_scope,
        coalesce(nullif(payment_status, ''), '__unknown__') as status_code,
        coalesce(nullif(payment_method, ''), '__unknown__') as secondary_code,
        false as is_deleted
    from {{ ref('stg_commerce__payments') }}
    union distinct
    select distinct
        'returns' as domain_scope,
        coalesce(nullif(return_status, ''), '__unknown__') as status_code,
        'none' as secondary_code,
        false as is_deleted
    from {{ ref('stg_commerce__returns') }}
),

known_flags as (
    select
        {{ m3_surrogate_key([
            'domain_scope',
            'status_code',
            'secondary_code',
            'cast(is_deleted as string)'
        ]) }} as junk_flags_key,
        domain_scope,
        status_code,
        secondary_code,
        is_deleted,
        false as is_unknown
    from flag_combos
),

unknown_flag as (
    select
        {{ m3_unknown_key() }} as junk_flags_key,
        '__unknown__' as domain_scope,
        '__unknown__' as status_code,
        '__unknown__' as secondary_code,
        false as is_deleted,
        true as is_unknown
)

select * from known_flags
union all
select * from unknown_flag
