SELECT
  DATE_TRUNC(order_date, MONTH) AS order_month,
  order_status,
  SUM(net_order_value) AS net_order_value,
  COUNT(*) AS line_count
FROM `@@PROJECT_ID@@.m6_perf.@@TABLE@@`
WHERE order_date BETWEEN @start_date AND @end_date
GROUP BY order_month, order_status;
