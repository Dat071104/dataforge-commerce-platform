{{ config(materialized='table') }}

with spine as (
    select calendar_date
    from unnest(
        generate_date_array(
            date '2022-01-01',
            date_add(current_date(), interval 5 year),
            interval 1 day
        )
    ) as calendar_date
),

holidays as (
    select
        calendar_date,
        case
            when (
                extract(month from calendar_date) = 1
                and extract(day from calendar_date) = 1
            ) then 'New Year Day'
            when (
                calendar_date between date '2022-01-29' and date '2022-02-06'
                or calendar_date between date '2023-01-20' and date '2023-01-26'
                or calendar_date between date '2024-02-08' and date '2024-02-14'
                or calendar_date between date '2025-01-25' and date '2025-02-02'
                or calendar_date between date '2026-02-14' and date '2026-02-22'
            ) then 'Tet Holiday'
            when calendar_date in (
                date '2022-04-10',
                date '2023-04-29',
                date '2024-04-18',
                date '2025-04-07',
                date '2026-04-26'
            ) then 'Hung Kings Commemoration'
            when (
                extract(month from calendar_date) = 4
                and extract(day from calendar_date) = 30
            ) then 'Reunification Day'
            when (
                extract(month from calendar_date) = 5
                and extract(day from calendar_date) = 1
            ) then 'International Workers Day'
            when (
                (
                    extract(month from calendar_date) = 9
                    and extract(day from calendar_date) = 2
                )
                or calendar_date in (
                    date '2022-09-01', date '2023-09-01',
                    date '2024-09-03', date '2025-09-01',
                    date '2026-09-01'
                )
            ) then 'National Day'
        end as holiday_name
    from spine
)

select
    calendar_date,
    holiday_name,
    cast(format_date('%Y%m%d', calendar_date) as int64) as date_key,
    extract(year from calendar_date) as calendar_year,
    extract(quarter from calendar_date) as calendar_quarter,
    extract(month from calendar_date) as calendar_month,
    format_date('%B', calendar_date) as month_name,
    extract(day from calendar_date) as day_of_month,
    extract(dayofweek from calendar_date) as day_of_week,
    format_date('%A', calendar_date) as day_name,
    (extract(dayofweek from calendar_date) in (1, 7)) as is_weekend,
    (holiday_name is not null) as is_vn_holiday,
    (coalesce(holiday_name, '') = 'Tet Holiday') as is_tet_holiday
from holidays
