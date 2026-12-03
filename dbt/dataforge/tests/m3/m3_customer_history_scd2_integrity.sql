with history as (
    select
        customer_id,
        signup_date,
        valid_from,
        valid_to,
        is_current,
        is_unknown
    from {{ ref('dim_customer') }}
),

history_controls as (
    select
        customer_id,
        countif(is_current and valid_to is null) as open_current_count,
        countif(is_current != (valid_to is null))
            as current_open_mismatch_count,
        countif(valid_from < signup_date) as pre_signup_count,
        countif(valid_to <= valid_from) as invalid_interval_count
    from history
    where not is_unknown
    group by customer_id
),

overlaps as (
    select
        prior_version.customer_id,
        prior_version.valid_from,
        prior_version.valid_to,
        next_version.valid_from as next_valid_from
    from history as prior_version
    inner join history as next_version
        on
            prior_version.customer_id = next_version.customer_id
            and prior_version.valid_from < next_version.valid_from
    where
        prior_version.valid_to is null
        or prior_version.valid_to > next_version.valid_from
),

violations as (
    select
        customer_id,
        'current_or_interval' as violation
    from history_controls
    where
        open_current_count != 1
        or current_open_mismatch_count > 0
        or pre_signup_count > 0
        or invalid_interval_count > 0

    union all

    select
        customer_id,
        'overlapping_versions' as violation
    from overlaps
)

select
    customer_id,
    violation
from violations
