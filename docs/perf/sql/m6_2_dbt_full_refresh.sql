SELECT
  order_item_id,
  order_date,
  customer_key,
  product_key,
  customer_id,
  product_id,
  province_id,
  order_status,
  quantity,
  net_order_value,
  fulfilled_sales_proxy
FROM `@@PROJECT_ID@@.m3_dev.fct_order_line`
WHERE order_date BETWEEN DATE '2022-01-01' AND DATE '2026-12-31';
