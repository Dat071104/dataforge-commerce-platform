with src as (
    select
        cast(payment_date as date) as payment_date,
        cast(amount as numeric) as payment_amount,
        trim(cast(payment_id as string)) as payment_id,
        trim(cast(order_id as string)) as order_id,
        trim(cast(status as string)) as payment_status,
        trim(cast(method as string)) as payment_method
    from {{ source('commerce_raw', 'raw_payments') }}
)

select
    payment_id,
    order_id,
    payment_date,
    payment_amount,
    payment_status,
    payment_method,
    false as is_deleted
from src
{{ m3_dedupe_qualify(
    'payment_id',
    [
        'order_id',
        'payment_date',
        'payment_amount',
        'payment_status',
        'payment_method'
    ],
    [
        'order_id',
        'payment_date',
        'payment_amount',
        'payment_status',
        'payment_method'
    ]
) }}
