{{ config(materialized='table') }}

with known_provinces as (
    select
        {{ m3_surrogate_key(['province_id']) }} as province_key,
        province_id,
        province_name,
        region_name,
        false as is_inferred,
        false as is_unknown
    from {{ ref('stg_commerce__geography') }}
),

unknown_province as (
    select
        {{ m3_unknown_key() }} as province_key,
        '__unknown__' as province_id,
        'Unknown' as province_name,
        'Unknown' as region_name,
        false as is_inferred,
        true as is_unknown
)

select * from known_provinces
union all
select * from unknown_province
