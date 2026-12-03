-- Reconcile province-day output to separate raw-source rollups.
with
base_orders_deduped as (
    select distinct
        order_id,
        customer_id,
        order_date,
        province_id,
        status
    from {{ source('commerce_raw', 'raw_orders') }}
    where
        order_date >= date('{{ var("m3_test_start_date", "2024-01-01") }}')
        and order_date <= date('{{ var("m3_test_end_date", "2025-12-31") }}')
),

latest_order_change as (
    select
        changes.order_id,
        changes.status,
        changes.is_deleted
    from {{ source('commerce_raw', 'raw_order_changes') }} as changes
    inner join base_orders_deduped as orders
        on changes.order_id = orders.order_id
    qualify row_number() over (
        partition by changes.order_id
        order by changes.change_seq desc
    ) = 1
),

order_items_deduped as (
    select distinct
        order_item_id,
        order_id,
        product_id,
        quantity,
        unit_price,
        discount_pct
    from {{ source('commerce_raw', 'raw_order_items') }}
),

active_orders as (
    select
        orders.order_id,
        orders.order_date,
        orders.province_id,
        coalesce(changes.status, orders.status) as order_status,
        coalesce(changes.is_deleted, false) as is_deleted
    from base_orders_deduped as orders
    left join latest_order_change as changes
        on orders.order_id = changes.order_id
),

sales_by_day as (
    select
        orders.province_id,
        orders.order_date as calendar_date,
        count(distinct orders.order_id) as delivered_order_count,
        sum(items.quantity * items.unit_price * (1 - items.discount_pct))
            as fulfilled_sales_proxy,
        sum(items.quantity * products.unit_cogs) as fulfilled_cogs_proxy,
        sum(
            items.quantity * items.unit_price * (1 - items.discount_pct)
            - items.quantity * products.unit_cogs
        ) as gross_margin_proxy
    from active_orders as orders
    inner join order_items_deduped as items
        on orders.order_id = items.order_id
    inner join {{ source('commerce_raw', 'raw_products') }} as products
        on items.product_id = products.product_id
    where
        orders.order_status = 'delivered'
        and not orders.is_deleted
    group by orders.province_id, orders.order_date
),

weather_exact_rows_collapsed as (
    select distinct
        province_id,
        observation_date,
        precipitation_mm,
        temp_max_c,
        source
    from {{ source('commerce_raw', 'raw_weather_daily') }}
    where
        observation_date >= date(
            '{{ var("m3_test_start_date", "2024-01-01") }}'
        )
        and observation_date <= date(
            '{{ var("m3_test_end_date", "2025-12-31") }}'
        )
),

weather_by_day as (
    select
        province_id,
        observation_date as calendar_date,
        source as weather_source,
        sum(precipitation_mm) as precipitation_mm,
        max(temp_max_c) as temp_max_c
    from weather_exact_rows_collapsed
    group by province_id, observation_date, source
),

expected as (
    select
        coalesce(sales.province_id, weather.province_id) as province_id,
        coalesce(sales.calendar_date, weather.calendar_date) as calendar_date,
        coalesce(sales.delivered_order_count, 0) as delivered_order_count,
        coalesce(sales.fulfilled_sales_proxy, 0) as fulfilled_sales_proxy,
        coalesce(sales.fulfilled_cogs_proxy, 0) as fulfilled_cogs_proxy,
        coalesce(sales.gross_margin_proxy, 0) as gross_margin_proxy,
        weather.precipitation_mm,
        weather.temp_max_c,
        weather.weather_source
    from sales_by_day as sales
    full outer join weather_by_day as weather
        on
            sales.province_id = weather.province_id
            and sales.calendar_date = weather.calendar_date
),

actual as (
    select
        province_id,
        calendar_date,
        delivered_order_count,
        fulfilled_sales_proxy,
        fulfilled_cogs_proxy,
        gross_margin_proxy,
        precipitation_mm,
        temp_max_c,
        weather_source
    from {{ ref('mart_sales_weather_daily') }}
    where calendar_date >= date(
        '{{ var("m3_test_start_date", "2024-01-01") }}'
    )
    and calendar_date <= date(
        '{{ var("m3_test_end_date", "2025-12-31") }}'
    )
),

expected_minus_actual as (
    select * from expected
    except distinct
    select * from actual
),

actual_minus_expected as (
    select * from actual
    except distinct
    select * from expected
),

differences as (
    select
        province_id,
        calendar_date,
        delivered_order_count,
        fulfilled_sales_proxy,
        fulfilled_cogs_proxy,
        gross_margin_proxy,
        precipitation_mm,
        temp_max_c,
        weather_source
    from expected_minus_actual
    union all
    select
        province_id,
        calendar_date,
        delivered_order_count,
        fulfilled_sales_proxy,
        fulfilled_cogs_proxy,
        gross_margin_proxy,
        precipitation_mm,
        temp_max_c,
        weather_source
    from actual_minus_expected
)

select
    province_id,
    calendar_date,
    delivered_order_count,
    fulfilled_sales_proxy,
    fulfilled_cogs_proxy,
    gross_margin_proxy,
    precipitation_mm,
    temp_max_c,
    weather_source
from differences
