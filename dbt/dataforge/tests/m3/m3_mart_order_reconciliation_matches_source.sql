-- Recompute each base order independently from raw source grains. This detects
-- multiplication when line, payment, and return processes are combined.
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

payments_deduped as (
    select distinct
        payment_id,
        order_id,
        payment_date,
        amount,
        status,
        method
    from {{ source('commerce_raw', 'raw_payments') }}
    where
        payment_date >= date('{{ var("m3_test_start_date", "2024-01-01") }}')
        and payment_date <= date('{{ var("m3_test_end_date", "2025-12-31") }}')
),

returns_deduped as (
    select distinct
        return_id,
        order_item_id,
        return_date,
        refund_amount,
        status
    from {{ source('commerce_raw', 'raw_returns') }}
    where
        return_date >= date('{{ var("m3_test_start_date", "2024-01-01") }}')
        and return_date <= date('{{ var("m3_test_end_date", "2025-12-31") }}')
),

order_state as (
    select
        orders.order_id,
        coalesce(changes.status, orders.status) as order_status,
        coalesce(changes.is_deleted, false) as is_deleted
    from base_orders_deduped as orders
    left join latest_order_change as changes
        on orders.order_id = changes.order_id
),

line_totals as (
    select
        orders.order_id,
        sum(items.quantity * items.unit_price) as gross_ordered_value,
        sum(items.quantity * items.unit_price * items.discount_pct)
            as discount_amount,
        sum(items.quantity * items.unit_price * (1 - items.discount_pct))
            as net_ordered_value,
        sum(
            case
                when orders.order_status = 'delivered' and not orders.is_deleted
                    then
                        items.quantity
                        * items.unit_price
                        * (1 - items.discount_pct)
                else 0
            end
        ) as fulfilled_sales_proxy,
        sum(
            case
                when orders.order_status = 'delivered' and not orders.is_deleted
                    then items.quantity * products.unit_cogs
                else 0
            end
        ) as fulfilled_cogs_proxy
    from order_state as orders
    inner join order_items_deduped as items
        on orders.order_id = items.order_id
    inner join {{ source('commerce_raw', 'raw_products') }} as products
        on items.product_id = products.product_id
    group by orders.order_id
),

payment_totals as (
    select
        payments.order_id,
        sum(payments.amount) as attempted_payment_amount,
        sum(
            case
                when payments.status = 'success' then payments.amount else 0
            end
        ) as collected_amount,
        count(*) as payment_attempt_count
    from payments_deduped as payments
    inner join order_state as orders
        on payments.order_id = orders.order_id
    group by payments.order_id
),

return_totals as (
    select
        items.order_id,
        sum(return_rows.refund_amount) as refund_amount,
        sum(
            case
                when
                    return_rows.status = 'completed'
                    then return_rows.refund_amount
                else 0
            end
        )
            as completed_refund_amount,
        count(*) as return_count
    from returns_deduped as return_rows
    inner join order_items_deduped as items
        on return_rows.order_item_id = items.order_item_id
    inner join order_state as orders
        on items.order_id = orders.order_id
    group by items.order_id
),

expected as (
    select
        orders.order_id,
        orders.order_status,
        orders.is_deleted,
        coalesce(lines.net_ordered_value, 0) as net_ordered_value,
        coalesce(lines.fulfilled_sales_proxy, 0) as fulfilled_sales_proxy,
        coalesce(lines.fulfilled_cogs_proxy, 0) as fulfilled_cogs_proxy,
        coalesce(lines.fulfilled_sales_proxy, 0)
        - coalesce(lines.fulfilled_cogs_proxy, 0)
            as gross_margin_proxy,
        coalesce(payments.attempted_payment_amount, 0)
            as attempted_payment_amount,
        coalesce(payments.collected_amount, 0) as collected_amount,
        coalesce(payments.payment_attempt_count, 0) as payment_attempt_count,
        coalesce(refund_totals.refund_amount, 0) as refund_amount,
        coalesce(refund_totals.completed_refund_amount, 0)
            as completed_refund_amount,
        coalesce(refund_totals.return_count, 0) as return_count,
        case
            when orders.is_deleted then null
            else
                coalesce(payments.collected_amount, 0)
                - coalesce(lines.fulfilled_sales_proxy, 0)
        end as collection_variance
    from order_state as orders
    left join line_totals as lines
        on orders.order_id = lines.order_id
    left join payment_totals as payments
        on orders.order_id = payments.order_id
    left join return_totals as refund_totals
        on orders.order_id = refund_totals.order_id
),

actual as (
    select
        order_id,
        order_status,
        is_deleted,
        net_ordered_value,
        fulfilled_sales_proxy,
        fulfilled_cogs_proxy,
        gross_margin_proxy,
        attempted_payment_amount,
        collected_amount,
        payment_attempt_count,
        refund_amount,
        completed_refund_amount,
        return_count,
        collection_variance
    from {{ ref('mart_order_reconciliation') }}
    where
        order_date >= date('{{ var("m3_test_start_date", "2024-01-01") }}')
        and order_date <= date('{{ var("m3_test_end_date", "2025-12-31") }}')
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
        order_id,
        order_status,
        is_deleted,
        net_ordered_value,
        fulfilled_sales_proxy,
        fulfilled_cogs_proxy,
        gross_margin_proxy,
        attempted_payment_amount,
        collected_amount,
        payment_attempt_count,
        refund_amount,
        completed_refund_amount,
        return_count,
        collection_variance
    from expected_minus_actual
    union all
    select
        order_id,
        order_status,
        is_deleted,
        net_ordered_value,
        fulfilled_sales_proxy,
        fulfilled_cogs_proxy,
        gross_margin_proxy,
        attempted_payment_amount,
        collected_amount,
        payment_attempt_count,
        refund_amount,
        completed_refund_amount,
        return_count,
        collection_variance
    from actual_minus_expected
)

select
    order_id,
    order_status,
    is_deleted,
    net_ordered_value,
    fulfilled_sales_proxy,
    fulfilled_cogs_proxy,
    gross_margin_proxy,
    attempted_payment_amount,
    collected_amount,
    payment_attempt_count,
    refund_amount,
    completed_refund_amount,
    return_count,
    collection_variance
from differences
