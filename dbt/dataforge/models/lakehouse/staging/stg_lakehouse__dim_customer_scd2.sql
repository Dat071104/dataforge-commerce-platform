with source_rows as (
    select
        cast(signup_date as date) as signup_date,
        cast(valid_from as int64) as valid_from_ms,
        cast(valid_to as int64) as valid_to_ms,
        cast(is_current as bool) as is_current,
        cast(is_deleted as bool) as is_deleted,
        cast(source_lsn as int64) as source_lsn,
        cast(transaction_order as int64) as transaction_order,
        cast(source_ts_ms as int64) as source_ts_ms,
        cast(__source_event_hashes as string) as __source_event_hashes,
        trim(cast(customer_id as string)) as customer_id,
        trim(cast(segment as string)) as segment,
        trim(cast(province_id as string)) as province_id
    from {{ source('lakehouse_silver', 'dim_customer_scd2') }}
),

date_converted as (
    -- Convert epoch-ms bounds to DATE before building surrogate keys so key
    -- strings match the batch warehouse date-grain contract. Order version_seq
    -- by valid_from_ms before DATE truncation for deterministic ordering, and
    -- preserve is_deleted tombstones for downstream dimension policy.
    select
        customer_id,
        segment,
        province_id,
        signup_date,
        is_current,
        is_deleted,
        source_lsn,
        transaction_order,
        source_ts_ms,
        __source_event_hashes,
        date(timestamp_millis(valid_from_ms)) as valid_from,
        if(
            valid_to_ms is null,
            cast(null as date),
            date(timestamp_millis(valid_to_ms))
        ) as valid_to,
        row_number() over (
            partition by customer_id
            order by valid_from_ms asc
        ) as version_seq
    from source_rows
),

with_surrogate_keys as (
    select
        customer_id,
        segment,
        province_id,
        signup_date,
        valid_from,
        valid_to,
        is_current,
        version_seq,
        is_deleted,
        source_lsn,
        transaction_order,
        source_ts_ms,
        __source_event_hashes,
        if(
            version_seq = 1,
            {{ m3_inferred_key('customer_id') }},
            {{ m3_surrogate_key(['customer_id', 'valid_from']) }}
        ) as customer_key
    from date_converted
)

select
    customer_id,
    segment,
    province_id,
    signup_date,
    valid_from,
    valid_to,
    is_current,
    version_seq,
    customer_key,
    is_deleted,
    source_lsn,
    transaction_order,
    source_ts_ms,
    __source_event_hashes
from with_surrogate_keys
