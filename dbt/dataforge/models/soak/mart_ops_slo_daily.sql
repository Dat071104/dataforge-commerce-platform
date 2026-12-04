{{
    config(
        materialized='table',
        schema='marts',
        tags=['m5_soak']
    )
}}

WITH spine AS (
    SELECT soak_date
    FROM UNNEST(
        GENERATE_DATE_ARRAY(
            DATE('{{ var("soak_t0_date", "2026-12-05") }}'),
            DATE_ADD(
                DATE('{{ var("soak_t0_date", "2026-12-05") }}'),
                INTERVAL 13 DAY
            )
        )
    ) AS soak_date
),

raw_runs AS (
    SELECT
        run_id,
        dag_run_id,
        logical_date,
        business_date,
        run_classification,
        slo_qualifying,
        is_late_recovery,
        published_at,
        slo_deadline_utc,
        enforced_safety_verdict,
        shadow_dq_verdict,
        publication_version,
        status,
        billed_bytes,
        estimated_cost_usd
    FROM {{ source('soak_dq', 'run_metadata') }}
),

scheduled_primary AS (
    SELECT
        logical_date,
        run_id,
        status,
        enforced_safety_verdict,
        shadow_dq_verdict,
        published_at,
        slo_deadline_utc,
        slo_qualifying,
        is_late_recovery,
        publication_version,
        billed_bytes,
        estimated_cost_usd
    FROM raw_runs
    WHERE run_classification = 'SCHEDULED'
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY logical_date
        ORDER BY slo_deadline_utc ASC, run_id ASC
    ) = 1
),

daily_rollups AS (
    SELECT
        logical_date,
        COUNTIF(
            run_classification = 'RECOVERY' OR is_late_recovery
        ) AS late_recovery_count,
        COUNTIF(run_classification = 'DRILL') AS drill_runs_count,
        COUNTIF(
            run_classification = 'OFF_SLO_DIAGNOSTIC'
        ) AS diagnostic_runs_count
    FROM raw_runs
    GROUP BY logical_date
),

evaluated AS (
    SELECT
        s.soak_date,
        sp.run_id AS scheduled_run_id,
        sp.published_at,
        sp.slo_deadline_utc,
        COALESCE(sp.status, 'MISSING') AS scheduled_run_status,
        COALESCE(
            sp.enforced_safety_verdict, 'MISSING'
        ) AS enforced_safety_verdict,
        COALESCE(sp.shadow_dq_verdict, 'MISSING') AS shadow_dq_verdict,
        COALESCE(dr.late_recovery_count, 0) AS late_recovery_count,
        COALESCE(dr.drill_runs_count, 0) AS drill_runs_count,
        COALESCE(dr.diagnostic_runs_count, 0) AS diagnostic_runs_count,
        (
            sp.run_id IS NOT NULL
            AND sp.status = 'SUCCESS'
            AND sp.enforced_safety_verdict = 'PASS'
            AND sp.slo_qualifying = TRUE
            AND sp.is_late_recovery = FALSE
            AND sp.published_at IS NOT NULL
            AND sp.slo_deadline_utc IS NOT NULL
            AND sp.published_at <= sp.slo_deadline_utc
        ) AS is_good_slo_day,
        CASE
            WHEN sp.run_id IS NULL THEN 'MISSING_METADATA'
            WHEN sp.is_late_recovery = TRUE THEN 'BAD_LATE_RECOVERY'
            WHEN (
                sp.status = 'SUCCESS'
                AND sp.enforced_safety_verdict = 'PASS'
                AND sp.slo_qualifying = TRUE
                AND sp.published_at IS NOT NULL
                AND sp.slo_deadline_utc IS NOT NULL
                AND sp.published_at <= sp.slo_deadline_utc
            ) THEN 'GOOD'
            ELSE 'BAD_GATE_OR_TIMEOUT'
        END AS scheduled_day_status,
        COALESCE(sp.billed_bytes, 0) AS scheduled_billed_bytes,
        COALESCE(sp.estimated_cost_usd, 0.0) AS scheduled_estimated_cost_usd
    FROM spine AS s
    LEFT JOIN scheduled_primary AS sp
        ON s.soak_date = sp.logical_date
    LEFT JOIN daily_rollups AS dr
        ON s.soak_date = dr.logical_date
)

SELECT
    soak_date,
    scheduled_run_id,
    scheduled_run_status,
    enforced_safety_verdict,
    shadow_dq_verdict,
    published_at,
    slo_deadline_utc,
    late_recovery_count,
    drill_runs_count,
    diagnostic_runs_count,
    is_good_slo_day,
    scheduled_day_status,
    scheduled_billed_bytes,
    scheduled_estimated_cost_usd,
    SUM(CASE WHEN is_good_slo_day THEN 0 ELSE 1 END) OVER (
        ORDER BY soak_date ASC
        ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS cumulative_bad_days
FROM evaluated
