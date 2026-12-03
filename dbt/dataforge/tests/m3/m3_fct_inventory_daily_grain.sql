select
    snapshot_date,
    product_id,
    count(*) as row_count
from {{ ref('fct_inventory_daily') }}
where snapshot_date between date('2022-01-01') and date('2026-12-31')
group by snapshot_date, product_id
having
    snapshot_date is null
    or product_id is null
    or count(*) != 1
