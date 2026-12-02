SELECT province_id,count(*) AS orders,dense_rank() OVER(ORDER BY count(*) DESC) AS rnk FROM raw.orders GROUP BY province_id ORDER BY rnk,province_id;
