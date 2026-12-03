{{ config(materialized='table') }}

with known_promos as (
    select
        {{ m3_surrogate_key(['promotion_id']) }} as promotion_key,
        promotion_id,
        promotion_name,
        start_date,
        end_date,
        discount_pct,
        false as is_unknown
    from {{ ref('stg_commerce__promotions') }}
),

unknown_promo as (
    select
        {{ m3_unknown_key() }} as promotion_key,
        '__unknown__' as promotion_id,
        'Unknown' as promotion_name,
        cast(null as date) as start_date,
        cast(null as date) as end_date,
        cast(null as numeric) as discount_pct,
        true as is_unknown
)

select * from known_promos
union all
select * from unknown_promo
