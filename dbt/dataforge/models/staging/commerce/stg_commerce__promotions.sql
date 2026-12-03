with src as (
    select
        cast(start_date as date) as start_date,
        cast(end_date as date) as end_date,
        cast(discount_pct as numeric) as discount_pct,
        trim(cast(promotion_id as string)) as promotion_id,
        trim(cast(promotion_name as string)) as promotion_name
    from {{ source('commerce_raw', 'raw_promotions') }}
)

select
    start_date,
    end_date,
    discount_pct,
    promotion_id,
    promotion_name,
    false as is_deleted
from src
{{ m3_dedupe_qualify(
    'promotion_id',
    ['start_date', 'end_date', 'discount_pct', 'promotion_name'],
    ['promotion_id']
) }}
