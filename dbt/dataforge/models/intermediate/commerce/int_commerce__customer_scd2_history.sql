with scd_intervals as (
    {{ m3_scd2_intervals(
        source_relation=ref('int_commerce__customer_base_events'),
        natural_key='customer_id',
        effective_col='effective_from',
        tiebreak_cols=['change_version', 'recorded_at'],
        order_cols=['change_version desc', 'recorded_at desc'],
        attribute_cols=['segment', 'province_id']
    ) }}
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
    recorded_at,
    case
        when version_seq = 1
            then {{ m3_inferred_key('customer_id') }}
        else {{ m3_surrogate_key(['customer_id', 'valid_from']) }}
    end as customer_key
from scd_intervals
