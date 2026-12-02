-- Target queries: q10_explain_performance.sql and supplementary q10b_v2_window.sql.
-- Predicate: legacy January 2022 (empty), q10b November 2024 (nonempty).
-- Expected plan change: an index-only path can provide product_key and the sales
-- measure without heap visits. The v2 business range is 2024-2025, so this legacy
-- 2022 predicate is empty; record the plan and storage cost without a speedup claim.
CREATE INDEX m2_q10_sales_covering_idx
  ON dw.fct_order_item (order_date_key, product_key)
  INCLUDE (fulfilled_sales_proxy);
