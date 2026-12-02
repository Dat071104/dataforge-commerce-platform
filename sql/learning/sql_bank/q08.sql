WITH d AS (SELECT order_date,count(*) AS n FROM raw.orders GROUP BY order_date) SELECT *,sum(n) OVER(ORDER BY order_date ROWS UNBOUNDED PRECEDING) AS running_orders FROM d ORDER BY order_date;
