{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key='product_id',
        on_schema_change='fail'
    )
}}

with known_products as (
    select
        {{ m3_inferred_key('product_id') }} as product_key,
        product_id,
        category,
        subcategory,
        base_price,
        unit_cogs,
        primary_seller_id,
        primary_seller_name,
        false as is_inferred,
        false as is_unknown
    from {{ ref('int_commerce__product_enriched') }}
),

referenced_ids as (
    select distinct product_id
    from {{ ref('stg_commerce__order_items') }}
    where product_id is not null
    union distinct
    select distinct product_id
    from {{ ref('stg_commerce__inventory') }}
    where product_id is not null
),

inferred_products as (
    select
        {{ m3_inferred_key('r.product_id') }} as product_key,
        r.product_id,
        'Unknown' as category,
        'Unknown' as subcategory,
        cast(null as numeric) as base_price,
        cast(null as numeric) as unit_cogs,
        '__unknown__' as primary_seller_id,
        'Unknown' as primary_seller_name,
        true as is_inferred,
        false as is_unknown
    from referenced_ids as r
    left join known_products as k
        on r.product_id = k.product_id
    where k.product_id is null
),

unknown_product as (
    select
        {{ m3_unknown_key() }} as product_key,
        '__unknown__' as product_id,
        'Unknown' as category,
        'Unknown' as subcategory,
        cast(null as numeric) as base_price,
        cast(null as numeric) as unit_cogs,
        '__unknown__' as primary_seller_id,
        'Unknown' as primary_seller_name,
        false as is_inferred,
        true as is_unknown
)

select * from known_products
union all
select * from inferred_products
union all
select * from unknown_product
