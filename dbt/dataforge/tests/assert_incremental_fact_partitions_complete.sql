{{ config(enabled=(target.name == 'm3_dev'), tags=['m3']) }}

{# Bounded O(window) check for the five insert_overwrite facts: every
   in-window partition must have identical source and target row counts.
   Source branches mirror each fact's exact joins so the grain is 1:1 and
   no valid partition can produce a false mismatch. #}
with source_partitions as (
    select
        'fct_order_line' as fact_name,
        o.order_date as partition_date,
        count(*) as source_row_count
    from {{ ref('stg_commerce__order_items') }} as oi
    inner join {{ ref('int_commerce__orders_current') }} as o
        on oi.order_id = o.order_id
    where {{ m3_incremental_date_filter('o.order_date') }}
    group by o.order_date

    union all

    select
        'fct_return' as fact_name,
        r.return_date as partition_date,
        count(*) as source_row_count
    from {{ ref('stg_commerce__returns') }} as r
    inner join {{ ref('stg_commerce__order_items') }} as oi
        on r.order_item_id = oi.order_item_id
    inner join {{ ref('int_commerce__orders_current') }} as o
        on oi.order_id = o.order_id
    where {{ m3_incremental_date_filter('r.return_date') }}
    group by r.return_date

    union all

    select
        'fct_inventory_daily' as fact_name,
        i.snapshot_date as partition_date,
        count(*) as source_row_count
    from {{ ref('stg_commerce__inventory') }} as i
    where {{ m3_incremental_date_filter('i.snapshot_date') }}
    group by i.snapshot_date

    union all

    select
        'fct_payment' as fact_name,
        p.payment_date as partition_date,
        count(*) as source_row_count
    from {{ ref('stg_commerce__payments') }} as p
    inner join {{ ref('int_commerce__orders_current') }} as o
        on p.order_id = o.order_id
    where {{ m3_incremental_date_filter('p.payment_date') }}
    group by p.payment_date

    union all

    select
        'fct_weather_daily' as fact_name,
        w.observation_date as partition_date,
        count(*) as source_row_count
    from {{ ref('int_weather__daily_synthetic') }} as w
    where {{ m3_incremental_date_filter('w.observation_date') }}
    group by w.observation_date
),

target_partitions as (
    select
        'fct_order_line' as fact_name,
        order_date as partition_date,
        count(*) as target_row_count
    from {{ ref('fct_order_line') }}
    where {{ m3_incremental_date_filter('order_date') }}
    group by order_date

    union all

    select
        'fct_return' as fact_name,
        return_date as partition_date,
        count(*) as target_row_count
    from {{ ref('fct_return') }}
    where {{ m3_incremental_date_filter('return_date') }}
    group by return_date

    union all

    select
        'fct_inventory_daily' as fact_name,
        snapshot_date as partition_date,
        count(*) as target_row_count
    from {{ ref('fct_inventory_daily') }}
    where {{ m3_incremental_date_filter('snapshot_date') }}
    group by snapshot_date

    union all

    select
        'fct_payment' as fact_name,
        payment_date as partition_date,
        count(*) as target_row_count
    from {{ ref('fct_payment') }}
    where {{ m3_incremental_date_filter('payment_date') }}
    group by payment_date

    union all

    select
        'fct_weather_daily' as fact_name,
        observation_date as partition_date,
        count(*) as target_row_count
    from {{ ref('fct_weather_daily') }}
    where {{ m3_incremental_date_filter('observation_date') }}
    group by observation_date
)

select
    coalesce(s.fact_name, t.fact_name) as fact_name,
    coalesce(s.partition_date, t.partition_date) as partition_date,
    coalesce(s.source_row_count, 0) as source_row_count,
    coalesce(t.target_row_count, 0) as target_row_count
from source_partitions as s
full outer join target_partitions as t
    on
        s.fact_name = t.fact_name
        and s.partition_date = t.partition_date
where coalesce(s.source_row_count, 0) != coalesce(t.target_row_count, 0)
