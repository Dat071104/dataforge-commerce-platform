SELECT status,count(*) AS orders FROM raw.orders GROUP BY status ORDER BY status;
