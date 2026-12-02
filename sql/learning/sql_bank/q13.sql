SELECT o.status,count(*) FROM raw.orders o WHERE EXISTS(SELECT 1 FROM raw.order_promotions p WHERE p.order_id=o.order_id) GROUP BY o.status ORDER BY o.status;
