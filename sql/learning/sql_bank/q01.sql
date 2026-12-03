SELECT o.order_id,c.segment FROM raw.orders o JOIN raw.customers c USING(customer_id) ORDER BY o.order_id;
