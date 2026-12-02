SELECT p.category,sum(i.quantity*i.unit_price*(1-i.discount_pct)) AS net_ordered FROM raw.order_items i JOIN raw.products p USING(product_id) GROUP BY p.category ORDER BY p.category;
