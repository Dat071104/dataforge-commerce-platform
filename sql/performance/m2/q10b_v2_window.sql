-- Target query: supplementary q10b_v2_window (legacy q10 unchanged).
-- Predicate: order_date_key BETWEEN 20241101 AND 20241130.
-- Expected plan change: covering scan and monthly partition pruning on nonempty v2 data.
-- Supplementary v2 window includes 11/11; legacy q10 remains unchanged and empty on 2024-2025 data.
-- Compare before/after indexing only with equivalent environment/data.
EXPLAIN (ANALYZE, BUFFERS)
SELECT f.product_key, sum(f.fulfilled_sales_proxy) AS sales
FROM dw.fct_order_item f
WHERE f.order_date_key BETWEEN 20241101 AND 20241130
GROUP BY f.product_key ORDER BY sales DESC LIMIT 10;
