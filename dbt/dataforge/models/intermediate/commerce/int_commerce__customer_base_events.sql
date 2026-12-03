{{ config(materialized='ephemeral') }}

with from_changes as (
    select
        chg.customer_id,
        chg.segment,
        chg.province_id,
        c.signup_date,
        chg.change_version,
        chg.recorded_at,
        case
            when
                c.signup_date is null
                or min(chg.effective_from) over (
                    partition by chg.customer_id
                ) != c.signup_date
                or min(chg.change_version) over (
                    partition by chg.customer_id
                ) != 1
                or max(chg.change_version) over (
                    partition by chg.customer_id
                ) != count(*) over (partition by chg.customer_id)
                or chg.effective_from < c.signup_date
                then
                    error('Incomplete or pre-signup customer history')
            else chg.effective_from
        end as effective_from
    from {{ ref('stg_commerce__customer_changes') }} as chg
    left join {{ ref('stg_commerce__customers') }} as c
        on chg.customer_id = c.customer_id
),

existing_customer_ids as (
    select distinct customer_id
    from {{ ref('stg_commerce__customer_changes') }}
),

missing_customers as (
    select
        c.customer_id,
        c.segment,
        c.province_id,
        c.signup_date,
        c.signup_date as effective_from,
        0 as change_version,
        timestamp(c.signup_date) as recorded_at
    from {{ ref('stg_commerce__customers') }} as c
    left join existing_customer_ids as existing
        on c.customer_id = existing.customer_id
    where existing.customer_id is null
)

select
    customer_id,
    segment,
    province_id,
    effective_from,
    change_version,
    recorded_at,
    coalesce(signup_date, effective_from) as signup_date
from from_changes
union all
select
    customer_id,
    segment,
    province_id,
    effective_from,
    change_version,
    recorded_at,
    signup_date
from missing_customers
