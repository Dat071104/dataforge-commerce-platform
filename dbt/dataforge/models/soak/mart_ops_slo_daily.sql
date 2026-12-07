{{
    config(
        materialized='table',
        schema='marts',
        alias='cand_mart_ops_slo_daily',
        tags=['m5_soak']
    )
}}

{% set control_object_pattern %}
CONCAT(
    r'^[ \t\r\n]*\{[ \t\r\n]*(?:',
    r'"commerce_orders"[ \t\r\n]*:[ \t\r\n]*(?:0|[1-9][0-9]{0,14})',
    r'[ \t\r\n]*,[ \t\r\n]*',
    r'"weather_rows"[ \t\r\n]*:[ \t\r\n]*(?:0|[1-9][0-9]{0,14})',
    r'|"weather_rows"[ \t\r\n]*:[ \t\r\n]*(?:0|[1-9][0-9]{0,14})',
    r'[ \t\r\n]*,[ \t\r\n]*',
    r'"commerce_orders"[ \t\r\n]*:[ \t\r\n]*(?:0|[1-9][0-9]{0,14})',
    r')[ \t\r\n]*\}[ \t\r\n]*$'
)
{% endset %}

WITH spine AS (
    SELECT
        soak_date,
        TIMESTAMP(
            DATETIME(soak_date, TIME(9, 0, 0)),
            'Asia/Ho_Chi_Minh'
        ) AS authoritative_window_start_utc,
        TIMESTAMP(
            DATETIME(soak_date, TIME(10, 0, 0)),
            'Asia/Ho_Chi_Minh'
        ) AS authoritative_slo_deadline_utc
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
        ended_at,
        published_at,
        slo_deadline_utc,
        completeness_ok,
        expected_controls_json,
        actual_controls_json,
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
        completeness_ok,
        enforced_safety_verdict,
        shadow_dq_verdict,
        published_at,
        slo_deadline_utc,
        slo_qualifying,
        is_late_recovery,
        expected_controls_json,
        actual_controls_json,
        publication_version,
        billed_bytes,
        estimated_cost_usd
    FROM raw_runs
    WHERE run_classification = 'SCHEDULED'
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY logical_date
        ORDER BY
            slo_deadline_utc ASC NULLS LAST,
            ended_at DESC NULLS LAST,
            run_id ASC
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

evaluated_raw AS (
    SELECT
        s.soak_date,
        s.authoritative_window_start_utc,
        s.authoritative_slo_deadline_utc,
        sp.run_id AS scheduled_run_id,
        sp.published_at,
        sp.slo_deadline_utc AS stored_slo_deadline_utc,
        -- See docs/ops/slo.md: validate shape before JSON extraction.
        COALESCE(
            CASE
                WHEN
                    sp.completeness_ok = TRUE
                    AND REGEXP_CONTAINS(
                        sp.expected_controls_json, {{ control_object_pattern }}
                    )
                    AND REGEXP_CONTAINS(
                        sp.actual_controls_json, {{ control_object_pattern }}
                    )
                    THEN
                        {% for key in ['commerce_orders', 'weather_rows'] %}
                            {% if not loop.first %}AND{% endif %}
                            SAFE_CAST(
                                JSON_VALUE(
                                    sp.expected_controls_json, '$.{{ key }}'
                                )
                                AS INT64
                            ) > 0
                            AND SAFE_CAST(
                                JSON_VALUE(
                                    sp.actual_controls_json, '$.{{ key }}'
                                )
                                AS INT64
                            ) >= SAFE_CAST(
                                JSON_VALUE(
                                    sp.expected_controls_json, '$.{{ key }}'
                                )
                                AS INT64
                            )
                        {% endfor %}
                ELSE FALSE
            END,
            FALSE
        ) AS completeness_ok,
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
            AND (
                COALESCE(sp.is_late_recovery, FALSE)
                OR (
                    sp.published_at IS NOT NULL
                    AND sp.published_at > s.authoritative_slo_deadline_utc
                )
            )
        ) AS derived_is_late,
        (
            sp.run_id IS NOT NULL
            AND (
                sp.slo_deadline_utc IS NULL
                OR sp.slo_deadline_utc != s.authoritative_slo_deadline_utc
            )
        ) AS deadline_mismatch,
        (
            sp.run_id IS NOT NULL
            AND sp.slo_deadline_utc IS NOT NULL
            AND sp.slo_deadline_utc != s.authoritative_slo_deadline_utc
        ) AS inconsistent_stored_deadline,
        COALESCE(sp.slo_qualifying, FALSE) AS slo_qualifying,
        COALESCE(sp.billed_bytes, 0) AS scheduled_billed_bytes,
        COALESCE(sp.estimated_cost_usd, 0.0) AS scheduled_estimated_cost_usd
    FROM spine AS s
    LEFT JOIN scheduled_primary AS sp
        ON s.soak_date = sp.logical_date
    LEFT JOIN daily_rollups AS dr
        ON s.soak_date = dr.logical_date
),

evaluated AS (
    SELECT
        soak_date,
        scheduled_run_id,
        published_at,
        stored_slo_deadline_utc,
        deadline_mismatch,
        scheduled_run_status,
        enforced_safety_verdict,
        shadow_dq_verdict,
        late_recovery_count,
        drill_runs_count,
        diagnostic_runs_count,
        scheduled_billed_bytes,
        scheduled_estimated_cost_usd,
        authoritative_slo_deadline_utc AS slo_deadline_utc,
        (
            scheduled_run_id IS NOT NULL
            AND scheduled_run_status = 'SUCCESS'
            AND enforced_safety_verdict = 'PASS'
            AND completeness_ok = TRUE
            AND slo_qualifying = TRUE
            AND NOT derived_is_late
            AND NOT inconsistent_stored_deadline
            AND published_at IS NOT NULL
            AND published_at >= authoritative_window_start_utc
            AND published_at <= authoritative_slo_deadline_utc
        ) AS is_good_slo_day,
        CASE
            WHEN scheduled_run_id IS NULL THEN 'MISSING_METADATA'
            WHEN derived_is_late THEN 'BAD_LATE_RECOVERY'
            WHEN (
                scheduled_run_status = 'SUCCESS'
                AND enforced_safety_verdict = 'PASS'
                AND completeness_ok = TRUE
                AND slo_qualifying = TRUE
                AND NOT inconsistent_stored_deadline
                AND published_at IS NOT NULL
                AND published_at >= authoritative_window_start_utc
                AND published_at <= authoritative_slo_deadline_utc
            ) THEN 'GOOD'
            ELSE 'BAD_GATE_OR_TIMEOUT'
        END AS scheduled_day_status
    FROM evaluated_raw
)

SELECT
    soak_date,
    scheduled_run_id,
    scheduled_run_status,
    enforced_safety_verdict,
    shadow_dq_verdict,
    published_at,
    slo_deadline_utc,
    stored_slo_deadline_utc,
    deadline_mismatch,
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
