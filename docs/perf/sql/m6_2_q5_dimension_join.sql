SELECT
  product.category,
  customer.segment,
  SUM(fact.fulfilled_sales_proxy) AS fulfilled_sales_proxy,
  COUNT(*) AS line_count
FROM `@@PROJECT_ID@@.m6_perf.@@TABLE@@` AS fact
JOIN `@@PROJECT_ID@@.m3_dev.dim_product` AS product
  ON fact.product_key = product.product_key
  AND NOT product.is_unknown
JOIN `@@PROJECT_ID@@.m3_dev.dim_customer` AS customer
  ON fact.customer_key = customer.customer_key
  AND NOT customer.is_unknown
WHERE fact.order_date BETWEEN @start_date AND @end_date
GROUP BY product.category, customer.segment;
