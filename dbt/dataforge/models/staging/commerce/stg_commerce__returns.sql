with src as (
    select
        cast(return_date as date) as return_date,
        cast(refund_amount as numeric) as refund_amount,
        trim(cast(return_id as string)) as return_id,
        trim(cast(order_item_id as string)) as order_item_id,
        trim(cast(status as string)) as return_status
    from {{ source('commerce_raw', 'raw_returns') }}
)

select
    return_date,
    refund_amount,
    return_id,
    order_item_id,
    return_status,
    false as is_deleted
from src
{{ m3_dedupe_qualify(
    'return_id',
    ['return_date', 'refund_amount', 'order_item_id', 'return_status'],
    ['return_id']
) }}
