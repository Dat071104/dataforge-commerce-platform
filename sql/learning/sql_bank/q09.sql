WITH d AS (SELECT order_date,count(*) AS n FROM raw.orders GROUP BY order_date) SELECT *,n-lag(n) OVER(ORDER BY order_date) AS change FROM d ORDER BY order_date;
