SELECT
  order_item_id,
  order_date,
  product_id,
  fulfilled_sales_proxy
FROM `@@PROJECT_ID@@.m6_perf.@@TABLE@@`
WHERE order_date = @order_date
  AND product_id = @product_id
  AND order_item_id = @order_item_id;
