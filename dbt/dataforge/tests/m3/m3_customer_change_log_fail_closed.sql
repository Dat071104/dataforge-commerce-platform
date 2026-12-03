-- Root-frozen controls report incomplete or temporally invalid histories.
with customer_events as (
    select
        changes.customer_id,
        customers.signup_date,
        changes.change_version as version_seq,
        changes.effective_from
    from {{ ref('stg_commerce__customer_changes') }} as changes
    left join {{ ref('stg_commerce__customers') }} as customers
        on changes.customer_id = customers.customer_id
    where
        changes.effective_from between date('2022-01-01') and date('2026-12-31')
),

per_customer as (
    select
        customer_id,
        min(version_seq) as minimum_version,
        max(version_seq) as maximum_version,
        count(distinct version_seq) as distinct_version_count,
        max(if(signup_date is null, 1, 0)) as missing_signup,
        min(effective_from) as earliest_event,
        min(signup_date) as signup_date,
        max(if(effective_from < signup_date, 1, 0)) as has_pre_signup_event
    from customer_events
    group by customer_id
)

select
    customer_id,
    minimum_version,
    maximum_version,
    distinct_version_count,
    missing_signup,
    has_pre_signup_event
from per_customer
where
    minimum_version != 1
    or maximum_version != distinct_version_count
    or earliest_event != signup_date
    or missing_signup = 1
    or has_pre_signup_event = 1
