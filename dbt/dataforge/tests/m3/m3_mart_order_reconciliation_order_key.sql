select order_id
from {{ ref('mart_order_reconciliation') }}
where
    order_date >= date('{{ var("m3_test_start_date", "2024-01-01") }}')
    and order_date <= date('{{ var("m3_test_end_date", "2025-12-31") }}')
group by order_id
having order_id is null or count(*) != 1
