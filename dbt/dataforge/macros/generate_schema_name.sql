{%- macro generate_schema_name(custom_schema_name, node) -%}
    {%- set default_schema = target.schema -%}
    {%- set is_m3 = (target.name is defined and target.name == 'm3_dev')
        or default_schema == 'm3_dev' -%}
    {%- if is_m3 -%}
        {{ default_schema }}
    {%- elif custom_schema_name is none -%}
        {{ default_schema }}
    {%- elif (custom_schema_name | trim) in ['pii_safe', 'restricted_pii', 'dataforge_dq'] -%}
        {{ custom_schema_name | trim }}
    {%- else -%}
        {{ default_schema }}_{{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
