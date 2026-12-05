SELECT COUNT(*) AS row_count
FROM {{ ref('mart_ops_slo_daily') }}
HAVING COUNT(*) != 14
