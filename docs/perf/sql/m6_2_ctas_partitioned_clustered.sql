CREATE TABLE `@@PROJECT_ID@@.m6_perf.fct_order_line_part_clust`
PARTITION BY order_date
CLUSTER BY product_id, customer_id
OPTIONS (
  require_partition_filter = TRUE,
  labels = [
    ("team", "dataforge"),
    ("phase", "m6"),
    ("project", "dataforge"),
    ("managed_by", "dataforge"),
    ("purpose", "m6-perf"),
    ("ttl", "2026-12-23")
  ]
)
AS
SELECT
  order_item_id,
  order_id,
  order_date_key,
  order_date,
  customer_key,
  product_key,
  province_key,
  junk_flags_key,
  customer_id,
  product_id,
  province_id,
  order_status,
  is_deleted,
  quantity,
  unit_price,
  discount_pct,
  gross_item_value,
  discount_amount,
  net_order_value,
  fulfilled_sales_proxy,
  fulfilled_cogs_proxy,
  gross_margin_proxy
FROM `@@PROJECT_ID@@.m3_dev.fct_order_line`
WHERE order_date BETWEEN DATE '2022-01-01' AND DATE '2026-12-31';
