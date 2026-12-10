SELECT
  product_id,
  SUM(fulfilled_sales_proxy) AS fulfilled_sales_proxy,
  COUNT(*) AS line_count
FROM `@@PROJECT_ID@@.m6_perf.@@TABLE@@`
WHERE order_date BETWEEN @start_date AND @end_date
  AND product_id = @product_id
GROUP BY product_id;
