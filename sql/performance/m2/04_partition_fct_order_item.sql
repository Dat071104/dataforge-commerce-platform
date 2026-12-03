-- Target queries: q01_monthly_growth.sql, q10_explain_performance.sql, q10b_v2_window.sql.
-- Predicate: q10b filters November 2024 (11/11); legacy q10 filters empty 2022.
-- Expected plan change: monthly range partitions allow pruning for constrained
-- date queries. Keep baseline leading B-tree access paths on the partitioned copy.
-- Composite PK(order_item_id,order_date_key) is weaker than the original ID-only PK;
-- the runner separately verifies global order_item_id uniqueness before swapping.
CREATE TABLE dw.fct_order_item_m2_v4
  (LIKE dw.fct_order_item INCLUDING DEFAULTS)
  PARTITION BY RANGE (order_date_key);

CREATE TABLE dw.fct_order_item_m2_v4_2024_01 PARTITION OF dw.fct_order_item_m2_v4 FOR VALUES FROM (20240101) TO (20240201);
CREATE TABLE dw.fct_order_item_m2_v4_2024_02 PARTITION OF dw.fct_order_item_m2_v4 FOR VALUES FROM (20240201) TO (20240301);
CREATE TABLE dw.fct_order_item_m2_v4_2024_03 PARTITION OF dw.fct_order_item_m2_v4 FOR VALUES FROM (20240301) TO (20240401);
CREATE TABLE dw.fct_order_item_m2_v4_2024_04 PARTITION OF dw.fct_order_item_m2_v4 FOR VALUES FROM (20240401) TO (20240501);
CREATE TABLE dw.fct_order_item_m2_v4_2024_05 PARTITION OF dw.fct_order_item_m2_v4 FOR VALUES FROM (20240501) TO (20240601);
CREATE TABLE dw.fct_order_item_m2_v4_2024_06 PARTITION OF dw.fct_order_item_m2_v4 FOR VALUES FROM (20240601) TO (20240701);
CREATE TABLE dw.fct_order_item_m2_v4_2024_07 PARTITION OF dw.fct_order_item_m2_v4 FOR VALUES FROM (20240701) TO (20240801);
CREATE TABLE dw.fct_order_item_m2_v4_2024_08 PARTITION OF dw.fct_order_item_m2_v4 FOR VALUES FROM (20240801) TO (20240901);
CREATE TABLE dw.fct_order_item_m2_v4_2024_09 PARTITION OF dw.fct_order_item_m2_v4 FOR VALUES FROM (20240901) TO (20241001);
CREATE TABLE dw.fct_order_item_m2_v4_2024_10 PARTITION OF dw.fct_order_item_m2_v4 FOR VALUES FROM (20241001) TO (20241101);
CREATE TABLE dw.fct_order_item_m2_v4_2024_11 PARTITION OF dw.fct_order_item_m2_v4 FOR VALUES FROM (20241101) TO (20241201);
CREATE TABLE dw.fct_order_item_m2_v4_2024_12 PARTITION OF dw.fct_order_item_m2_v4 FOR VALUES FROM (20241201) TO (20250101);
CREATE TABLE dw.fct_order_item_m2_v4_2025_01 PARTITION OF dw.fct_order_item_m2_v4 FOR VALUES FROM (20250101) TO (20250201);
CREATE TABLE dw.fct_order_item_m2_v4_2025_02 PARTITION OF dw.fct_order_item_m2_v4 FOR VALUES FROM (20250201) TO (20250301);
CREATE TABLE dw.fct_order_item_m2_v4_2025_03 PARTITION OF dw.fct_order_item_m2_v4 FOR VALUES FROM (20250301) TO (20250401);
CREATE TABLE dw.fct_order_item_m2_v4_2025_04 PARTITION OF dw.fct_order_item_m2_v4 FOR VALUES FROM (20250401) TO (20250501);
CREATE TABLE dw.fct_order_item_m2_v4_2025_05 PARTITION OF dw.fct_order_item_m2_v4 FOR VALUES FROM (20250501) TO (20250601);
CREATE TABLE dw.fct_order_item_m2_v4_2025_06 PARTITION OF dw.fct_order_item_m2_v4 FOR VALUES FROM (20250601) TO (20250701);
CREATE TABLE dw.fct_order_item_m2_v4_2025_07 PARTITION OF dw.fct_order_item_m2_v4 FOR VALUES FROM (20250701) TO (20250801);
CREATE TABLE dw.fct_order_item_m2_v4_2025_08 PARTITION OF dw.fct_order_item_m2_v4 FOR VALUES FROM (20250801) TO (20250901);
CREATE TABLE dw.fct_order_item_m2_v4_2025_09 PARTITION OF dw.fct_order_item_m2_v4 FOR VALUES FROM (20250901) TO (20251001);
CREATE TABLE dw.fct_order_item_m2_v4_2025_10 PARTITION OF dw.fct_order_item_m2_v4 FOR VALUES FROM (20251001) TO (20251101);
CREATE TABLE dw.fct_order_item_m2_v4_2025_11 PARTITION OF dw.fct_order_item_m2_v4 FOR VALUES FROM (20251101) TO (20251201);
CREATE TABLE dw.fct_order_item_m2_v4_2025_12 PARTITION OF dw.fct_order_item_m2_v4 FOR VALUES FROM (20251201) TO (20260101);
CREATE TABLE dw.fct_order_item_m2_v4_default PARTITION OF dw.fct_order_item_m2_v4 DEFAULT;

-- After copying data, the runner recreates the three baseline B-tree paths on
-- this parent and records their build times and sizes as the write-cost side.

ALTER TABLE dw.fct_order_item_m2_v4 ADD PRIMARY KEY (order_item_id, order_date_key);
