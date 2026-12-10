SELECT
  order_item_id,
  order_date,
  product_id,
  customer_id
FROM `@@PROJECT_ID@@.m3_dev.fct_order_line`
WHERE order_date BETWEEN DATE '2025-11-10' AND DATE '2025-11-16'
ORDER BY order_date, order_item_id
LIMIT 1;
