{%- macro _soak_schema_name(custom_schema_name, node) -%}
{%- set schema_str = (custom_schema_name | default('', true) | trim) -%}
{%- if schema_str == '' -%}m_soak
{%- elif schema_str in ['m_soak_raw', 'm_soak_core', 'm_soak_marts', 'm_soak_dq'] -%}
{{ schema_str }}
{%- elif schema_str in ['raw', 'core', 'marts', 'dq'] -%}m_soak_{{ schema_str }}
{%- elif schema_str == 'dbt_test__audit'
    and node is not none and node.resource_type == 'test' -%}m_soak_dq
{%- elif node is none or (
    node.config is defined and (node.config.enabled | default(true))
) -%}
{{ exceptions.raise_compiler_error('Soak target refuses schema outside m_soak_*: ' ~ schema_str) }}
{%- else -%}m_soak_disabled
{%- endif -%}
{%- endmacro %}

{%- macro generate_schema_name(custom_schema_name, node) -%}
{%- set default_schema = target.schema -%}
{%- set is_m3 = (target.name is defined and target.name == 'm3_dev')
    or default_schema == 'm3_dev' -%}
{%- set is_soak = (
    target.name is defined and target.name in ['soak', 'soak_offline']
) or default_schema == 'm_soak' -%}
{%- if is_soak -%}
{{ _soak_schema_name(custom_schema_name, node) }}
{%- elif node is not none
    and 'm5_soak' in (node.tags | default([]))
    and (node.config is defined and (node.config.enabled | default(true))) -%}
{{ exceptions.raise_compiler_error(
    'm5_soak node cannot route on non-soak target: '
    ~ (target.name | default(default_schema, true))
) }}
{%- elif is_m3 -%}
{%- if invocation_args_dict is defined
    and invocation_args_dict.get('which', 'parse') != 'parse'
    and env_var('DATAFORGE_M3_ENTRY', '') != 'validated-wrapper' -%}
{{ exceptions.raise_compiler_error('Live M3 requires scripts/m3_dbt.py before schema creation') }}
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
