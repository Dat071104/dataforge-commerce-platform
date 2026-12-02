SELECT method,sum(amount) AS collected FROM raw.payments WHERE status='success' GROUP BY method ORDER BY method;
