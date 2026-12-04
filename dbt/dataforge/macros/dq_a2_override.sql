{% macro dq_a2_override_observed(
    status,
    failures,
    dataset,
    result_date,
    ov_entry=none
) -%}
{% if ov_entry is mapping %}
{% set ok = (
    ov_entry.get('owner')
    and ov_entry.get('issue')
    and ov_entry.get('reason')
    and ov_entry.get('expires_at')
) %}
{% if not ok %}
{{ exceptions.raise_compiler_error('A2 override incomplete') }}
{% endif %}
{% set s_own = ov_entry.get('owner') | string | replace("'", "''") %}
{% set s_iss = ov_entry.get('issue') | string | replace("'", "''") %}
{% set s_exp = ov_entry.get('expires_at') | string | replace("'", "''") %}
TO_JSON_STRING(STRUCT(
    '{{ status }}' AS status,
    {{ failures }} AS failures,
    '{{ dataset }}' AS dataset,
    '{{ result_date }}' AS date,
    TRUE AS override_applied,
    'P1' AS original_severity,
    '{{ s_own }}' AS override_owner,
    '{{ s_iss }}' AS override_issue,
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
