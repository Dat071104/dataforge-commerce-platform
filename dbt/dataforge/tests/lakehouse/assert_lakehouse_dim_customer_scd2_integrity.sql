with history as (
    select
        customer_id,
        segment,
        signup_date,
        valid_from,
        valid_to,
        is_current,
        is_inferred,
        is_unknown
    from {{ ref('dim_customer') }}
),

tombstones as (
    select distinct customer_id
    from {{ ref('stg_lakehouse__dim_customer_scd2') }}
    where is_deleted
),

history_controls as (
    select
        customer_id,
        countif(is_current and valid_to is null) as open_current_count,
        countif(is_current != (valid_to is null))
            as current_open_mismatch_count,
        countif(valid_from < signup_date) as pre_signup_count,
        countif(valid_to <= valid_from) as invalid_interval_count,
        count(*) - count(distinct valid_from) as duplicate_valid_from_count,
        countif(
            not is_inferred
            and (
                segment is null
                or segment not in ('Regular', 'VIP', 'Premium')
            )
        ) as invalid_segment_count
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
        not prior_version.is_unknown
        and not next_version.is_unknown
        and (
            prior_version.valid_to is null
            or prior_version.valid_to > next_version.valid_from
        )
),

violations as (
    select
        controls.customer_id,
        'current_or_interval_or_segment' as violation
    from history_controls as controls
    left join tombstones as deleted_customers
        on controls.customer_id = deleted_customers.customer_id
    where
        controls.open_current_count > 1
        or (
            controls.open_current_count = 0
            and deleted_customers.customer_id is null
        )
        or controls.current_open_mismatch_count > 0
        or controls.pre_signup_count > 0
        or controls.invalid_interval_count > 0
        or controls.duplicate_valid_from_count > 0
        or controls.invalid_segment_count > 0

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
