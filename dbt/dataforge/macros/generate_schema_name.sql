{%- macro generate_schema_name(custom_schema_name, node) -%}
{%- set default_schema = target.schema -%}
    {%- set is_m3 = (target.name is defined and target.name == 'm3_dev')
        or default_schema == 'm3_dev' -%}
{%- if is_m3 -%}
        {%- if invocation_args_dict is defined
            and invocation_args_dict.get('which', 'parse') != 'parse'
            and env_var('DATAFORGE_M3_ENTRY', '') != 'validated-wrapper' -%}
            {{ exceptions.raise_compiler_error(
                'Live M3 requires scripts/m3_dbt.py before schema creation'
            ) }}
        {%- endif -%}
        {{ default_schema }}
    {%- elif custom_schema_name is none -%}
        {{ default_schema }}
    {%- elif (custom_schema_name | trim) in ['pii_safe', 'restricted_pii', 'dataforge_dq'] -%}
        {{ custom_schema_name | trim }}
    {%- else -%}
{{ default_schema }}_{{ custom_schema_name | trim }}
{%- endif -%}
{%- endmacro %}
