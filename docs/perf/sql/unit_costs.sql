WITH runs AS (
  SELECT logical_date, JSON_EXTRACT_STRING_ARRAY(job_ids_json) AS ids
  FROM `m_soak_dq.run_metadata`
  WHERE logical_date BETWEEN DATE(2026, 12, 10) AND DATE(2026, 12, 11)
    AND run_classification = 'SCHEDULED'
), jobs AS (
  SELECT job_id, statement_type, total_bytes_billed, total_slot_ms, labels
  FROM `region-us-central1.INFORMATION_SCHEMA.JOBS_BY_PROJECT`
  WHERE creation_time >= TIMESTAMP(DATE(2026, 12, 9))
    AND creation_time < TIMESTAMP(DATE(2026, 12, 12))
)
SELECT runs.logical_date, COUNT(*) AS matched_jobs,
  COUNTIF(EXISTS (SELECT 1 FROM UNNEST(labels) l WHERE l.key = 'phase' AND l.value = 'm5')) AS m5_jobs,
  SUM(IF(statement_type IS NULL OR statement_type != 'SCRIPT', COALESCE(total_bytes_billed, 0), 0)) AS billed_bytes,
  SUM(IF(statement_type IS NULL OR statement_type != 'SCRIPT', COALESCE(total_slot_ms, 0), 0)) AS slot_ms
FROM runs CROSS JOIN UNNEST(ids) id JOIN jobs ON jobs.job_id = id
GROUP BY runs.logical_date ORDER BY runs.logical_date;
