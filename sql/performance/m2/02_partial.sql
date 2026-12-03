-- Target query: q07_cohort_retention.sql.
-- Predicate: order_status = 'delivered'.
-- Expected plan change: a smaller delivered-only B-tree path may replace a broad
-- fact scan while retaining order-date and customer keys for cohort assignment.
CREATE INDEX m2_q07_delivered_partial_idx
  ON dw.fct_order_item (customer_key, order_date_key)
  WHERE order_status = 'delivered';
