with src as (
    select
        cast(change_seq as int64) as change_seq,
        cast(is_deleted as bool) as is_deleted,
        cast(updated_at as timestamp) as updated_at,
        cast(recorded_at as timestamp) as recorded_at,
        trim(cast(order_id as string)) as order_id,
        trim(cast(op as string)) as change_op,
        trim(cast(status as string)) as change_status
    from {{ source('commerce_raw', 'raw_order_changes') }}
)

select
    change_seq,
    is_deleted,
    updated_at,
    recorded_at,
    order_id,
    change_op,
    change_status
from src
{{ m3_dedupe_qualify(
    'change_seq',
    ['is_deleted', 'updated_at', 'recorded_at', 'order_id', 'change_op', 'change_status'],
    ['change_seq']
) }}
