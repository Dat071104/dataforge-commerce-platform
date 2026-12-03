-- Self-contained teaching fixture; replaces only norm_lab.
DROP SCHEMA IF EXISTS norm_lab CASCADE;
CREATE SCHEMA norm_lab;
SET search_path = norm_lab, public;
CREATE TABLE sheet AS
SELECT i AS order_id, 'C' || (i % 4) AS customer_id,
       CASE WHEN i % 4 < 2 THEN 'HN' ELSE 'HCM' END AS province_id,
       CASE WHEN i % 4 < 2 THEN 'North' ELSE 'South' END AS region,
       'P1,P2'::text AS products, CASE WHEN i % 3=0 THEN 'PROMO10' ELSE 'NONE' END AS promotion_id
FROM generate_series(1,12) i;
CREATE TABLE expanded AS
SELECT s.order_id, x.line_no::integer, s.customer_id, s.province_id, s.region,
       x.product_id, CASE x.product_id WHEN 'P1' THEN 'Home' ELSE 'Beauty' END AS category,
       CASE x.product_id WHEN 'P1' THEN 100 ELSE 200 END::numeric AS unit_price,
       2::integer AS quantity, s.promotion_id
FROM sheet s CROSS JOIN LATERAL unnest(string_to_array(products, ','))
WITH ORDINALITY AS x(product_id,line_no);
CREATE TABLE line_1nf AS TABLE expanded;
ALTER TABLE line_1nf ADD PRIMARY KEY (order_id,line_no);
DO $$ BEGIN
 ASSERT (SELECT count(*) FROM line_1nf)=24;
 ASSERT NOT EXISTS (SELECT 1 FROM line_1nf WHERE position(',' in product_id)>0);
END $$;
CREATE TABLE product AS SELECT DISTINCT product_id,category,unit_price FROM expanded;
ALTER TABLE product ADD PRIMARY KEY (product_id);
CREATE TABLE orders AS SELECT DISTINCT order_id,customer_id,province_id,region,promotion_id FROM expanded;
ALTER TABLE orders ADD PRIMARY KEY (order_id);
CREATE TABLE line AS SELECT order_id,line_no,product_id,quantity FROM expanded;
ALTER TABLE line ADD PRIMARY KEY (order_id,line_no);
ALTER TABLE line ADD FOREIGN KEY (order_id) REFERENCES orders;
ALTER TABLE line ADD FOREIGN KEY (product_id) REFERENCES product;
DO $$ BEGIN
 ASSERT NOT EXISTS (SELECT product_id FROM expanded GROUP BY product_id
                   HAVING count(DISTINCT (category,unit_price))<>1);
 ASSERT NOT EXISTS (SELECT order_id FROM expanded GROUP BY order_id
                   HAVING count(DISTINCT (customer_id,province_id,region,promotion_id))<>1);
 ASSERT NOT EXISTS (SELECT order_id,line_no FROM line GROUP BY order_id,line_no
                   HAVING count(DISTINCT (product_id,quantity))<>1);
END $$;
CREATE TABLE geography AS SELECT DISTINCT province_id,region FROM orders;
ALTER TABLE geography ADD PRIMARY KEY (province_id);
CREATE TABLE customer AS SELECT DISTINCT customer_id,province_id FROM orders;
ALTER TABLE customer ADD PRIMARY KEY (customer_id);
ALTER TABLE customer ADD FOREIGN KEY (province_id) REFERENCES geography;
ALTER TABLE orders DROP COLUMN region;
ALTER TABLE orders DROP COLUMN province_id;
ALTER TABLE orders ADD FOREIGN KEY (customer_id) REFERENCES customer;
CREATE VIEW reconstructed AS
SELECT o.order_id,l.line_no,o.customer_id,c.province_id,g.region,
       p.product_id,p.category,p.unit_price,l.quantity,o.promotion_id
FROM line l JOIN orders o USING(order_id) JOIN customer c USING(customer_id)
JOIN geography g USING(province_id) JOIN product p USING(product_id);
DO $$ BEGIN
 ASSERT NOT EXISTS ((SELECT * FROM reconstructed EXCEPT SELECT * FROM expanded)
                    UNION ALL (SELECT * FROM expanded EXCEPT SELECT * FROM reconstructed));
 ASSERT NOT EXISTS (SELECT 1 FROM information_schema.columns
                   WHERE table_schema='norm_lab' AND table_name IN ('customer','orders')
                   AND column_name='region');
END $$;
CREATE TABLE dim_customer AS SELECT c.*,g.region FROM customer c JOIN geography g USING(province_id);
ALTER TABLE dim_customer ADD PRIMARY KEY(customer_id);
CREATE TABLE dim_product AS TABLE product;
ALTER TABLE dim_product ADD PRIMARY KEY(product_id);
CREATE TABLE dim_promotion AS SELECT DISTINCT promotion_id FROM orders;
ALTER TABLE dim_promotion ADD PRIMARY KEY(promotion_id);
CREATE TABLE fact_line AS SELECT l.*,o.customer_id,o.promotion_id,l.quantity*p.unit_price AS gross_amount
FROM line l JOIN orders o USING(order_id) JOIN product p USING(product_id);
ALTER TABLE fact_line ADD PRIMARY KEY(order_id,line_no);
ALTER TABLE fact_line ADD FOREIGN KEY(customer_id) REFERENCES dim_customer;
ALTER TABLE fact_line ADD FOREIGN KEY(product_id) REFERENCES dim_product;
ALTER TABLE fact_line ADD FOREIGN KEY(promotion_id) REFERENCES dim_promotion;
DO $$ BEGIN
 ASSERT (SELECT count(*) FROM fact_line)=24;
 ASSERT (SELECT sum(gross_amount) FROM fact_line)=(SELECT sum(quantity*unit_price) FROM expanded);
 ASSERT NOT EXISTS (SELECT 1 FROM fact_line f LEFT JOIN dim_customer c USING(customer_id)
                   LEFT JOIN dim_product p USING(product_id) WHERE c.customer_id IS NULL OR p.product_id IS NULL);
END $$;
