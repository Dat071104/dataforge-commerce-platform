SELECT carrier,count(*) AS shipments,count(delivery_date) AS known_deliveries FROM raw.shipments GROUP BY carrier ORDER BY carrier;
