SELECT count(*) AS customers_without_orders FROM raw.customers c WHERE NOT EXISTS (SELECT 1 FROM raw.orders o WHERE o.customer_id=c.customer_id);
