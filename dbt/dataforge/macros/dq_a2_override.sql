{% macro dq_a2_override_observed(
    status,
    failures,
    dataset,
    result_date,
    ov_entry=none,
    check_id='',
    actual_severity='P1',
    ref_now=none
) -%}
{% if ov_entry is mapping %}
{% set eff_check = (ov_entry.get('check_id') or check_id) | string | trim %}
{% set norm_check = eff_check | upper %}
{% set denylist = [
    'G1.LANDING.SCHEMA',
    'G1.LANDING.SCHEMA_ADDITIVE',
    'G1.LANDING.PROVINCE_ID_NOT_NULL',
    'G1.LANDING.GRAIN_UNIQUE',
    'G1.LANDING.ROWS_PER_DATE',
    'G1.LANDING.IDEMPOTENCY_REPLAY',
    'G1.LANDING.NON_EMPTY',
    'G2.WEATHER.GRAIN_UNIQUE',
    'G2.MODEL.STG_WEEK5_RUN_EVENTS.EVENT_ID_NOT_NULL',
    'G2.MODEL.STG_WEEK5_RUN_EVENTS.EVENT_ID_UNIQUE',
    'G2.MODEL.STG_WEEK5_PIPELINE_CHECKPOINTS.SOURCE_ID_NOT_NULL',
    'G2.MODEL.STG_WEEK5_PIPELINE_CHECKPOINTS.SOURCE_ID_UNIQUE',
    'CI.PII.PUBLIC_MART_GUARD',
    'CI.CONTRACT_BREAKING'
] %}
{% set globals = ['ALL', 'GLOBAL', 'DQ_ENFORCE', 'DQ_ENFORCE=WARN'] %}
{% set bad_global = (not eff_check)
    or ('*' in eff_check)
    or ('?' in eff_check)
    or (norm_check in globals) %}
{% if bad_global %}
{{ exceptions.raise_compiler_error(
    'A2 override invalid wildcard or global target: ' ~ eff_check
) }}
{% endif %}
{% set bad_safety = (norm_check in denylist)
    or norm_check.startswith('SAFETY_')
    or norm_check.endswith('.GRAIN_UNIQUE')
    or norm_check.endswith('.SCHEMA') %}
{% if bad_safety %}
{{ exceptions.raise_compiler_error(
    'A2 override cannot target non-overridable safety check: ' ~ eff_check
) }}
{% endif %}
{% set act = ov_entry.get('action', 'downgrade_p2') | string | lower %}
{% set ok = (
    (ov_entry.get('source') == 'quality/gx/check_overrides.yml')
    and (act == 'downgrade_p2')
    and (ov_entry.get('owner') | string | trim | length > 0)
    and (ov_entry.get('issue') | string | trim | length > 0)
    and (ov_entry.get('reason') | string | trim | length > 0)
    and (ov_entry.get('reviewed_at') | string | trim | length > 0)
    and (ov_entry.get('expires_at') | string | trim | length > 0)
) %}
{% if not ok %}
{{ exceptions.raise_compiler_error(
    'A2 override must come from quality/gx/check_overrides.yml '
    ~ 'with owner, issue, reason, reviewed_at, expires_at'
) }}
{% endif %}
{% if modules is defined and modules.datetime is defined %}
{% set rev_raw = ov_entry.get('reviewed_at') | string | trim %}
{% set exp_raw = ov_entry.get('expires_at') | string | trim %}
{% set rev_dt = modules.datetime.datetime.fromisoformat(
    rev_raw | replace('Z', '+00:00')
) %}
{% set exp_dt = modules.datetime.datetime.fromisoformat(
    exp_raw | replace('Z', '+00:00')
) %}
{% set now_raw = ref_now if ref_now is not none else run_started_at %}
{% if rev_dt.tzinfo is none or exp_dt.tzinfo is none %}
{{ exceptions.raise_compiler_error(
    'A2 override reviewed_at and expires_at require UTC offset or Z'
) }}
{% endif %}
{% set utc = modules.datetime.timezone.utc %}
{% set now_utc = now_raw.astimezone(utc)
    if now_raw.tzinfo is not none
    else now_raw.replace(tzinfo=utc) %}
{% set rev_utc = rev_dt.astimezone(utc) %}
{% set exp_utc = exp_dt.astimezone(utc) %}
{% if exp_utc <= rev_utc or (exp_utc - rev_utc).total_seconds() > 604800 %}
{{ exceptions.raise_compiler_error(
    'A2 override duration exceeds 7-day cap from reviewed_at'
) }}
{% endif %}
{% if exp_utc <= now_utc or (exp_utc - now_utc).total_seconds() > 604800 %}
{{ exceptions.raise_compiler_error(
    'A2 override has expired or exceeds 7-day remaining window'
) }}
{% endif %}
{% endif %}
{% set s_own = ov_entry.get('owner') | string | trim | replace("'", "''") %}
{% set s_iss = ov_entry.get('issue') | string | trim | replace("'", "''") %}
{% set s_rsn = ov_entry.get('reason') | string | trim | replace("'", "''") %}
{% set s_rev = ov_entry.get('reviewed_at') | string | trim | replace("'", "''") %}
{% set s_exp = ov_entry.get('expires_at') | string | trim | replace("'", "''") %}
{% set applied = (status == 'warn' and actual_severity != 'P1') %}
TO_JSON_STRING(STRUCT(
    '{{ status }}' AS status,
    {{ failures }} AS failures,
    '{{ dataset }}' AS dataset,
    '{{ result_date }}' AS date,
    {{ 'TRUE' if applied else 'FALSE' }} AS override_applied,
    TRUE AS override_configured,
    'quality/gx/check_overrides.yml' AS override_source,
    'P1' AS original_severity,
    '{{ actual_severity }}' AS effective_severity,
    '{{ s_own }}' AS override_owner,
    '{{ s_iss }}' AS override_issue,
    '{{ s_rsn }}' AS override_reason,
    '{{ s_rev }}' AS override_reviewed_at,
    '{{ s_exp }}' AS override_expires_at
))
{% else %}
TO_JSON_STRING(STRUCT(
    '{{ status }}' AS status,
    {{ failures }} AS failures,
    '{{ dataset }}' AS dataset,
    '{{ result_date }}' AS date
))
{% endif %}
{%- endmacro %}
