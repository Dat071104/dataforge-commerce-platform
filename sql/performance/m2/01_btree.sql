-- Target query: q06_customer_lifetime.sql.
-- Predicate: no explicit predicate; the query groups all order lines by customer.
-- Expected plan change: a B-tree path ordered by customer_key may reduce sorting
-- before customer aggregation; it must be measured against the unchanged baseline.
CREATE INDEX m2_q06_customer_btree_idx
  ON dw.fct_order_item (customer_key);
