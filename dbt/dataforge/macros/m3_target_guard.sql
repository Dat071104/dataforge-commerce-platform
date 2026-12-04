{% macro m3_assert_isolated_target() %}
{%- set dq_enabled = (
    env_var('DATAFORGE_DQ_RESULTS_ENABLED', 'false') | lower == 'true'
) -%}
{%- set is_m3 = (
    (target.name is defined and target.name == 'm3_dev')
    or target.schema == 'm3_dev'
) -%}
{%- set is_soak = (
    (target.name is defined and target.name in ['soak', 'soak_offline'])
    or target.schema == 'm_soak'
) -%}
{%- if is_m3 -%}
{%- set expected_project = env_var('DBT_DATAFORGE_PROJECT_ID', '') -%}
{%- if target.database != expected_project -%}
{{ exceptions.raise_compiler_error('M3 target project mismatch') }}
{%- endif -%}
{%- if target.name != 'm3_dev' or target.schema != 'm3_dev' -%}
{{ exceptions.raise_compiler_error(
    'm3_dev isolation requires target.name and target.schema = m3_dev'
) }}
{%- endif -%}
{%- if dq_enabled -%}
{{ exceptions.raise_compiler_error(
    'DATAFORGE_DQ_RESULTS_ENABLED must be false when targeting m3_dev'
) }}
{%- endif -%}
{%- if execute -%}
{%- for node in graph.nodes.values() -%}
{%- if node.config.enabled | default(true) -%}
{%- if node.database != expected_project -%}
{{ exceptions.raise_compiler_error(
    'M3 node project mismatch: ' ~ node.unique_id
) }}
{%- endif -%}
{%- set node_schema = node.schema | default(target.schema, true) -%}
{%- if node_schema != 'm3_dev' -%}
{{ exceptions.raise_compiler_error(
    'm3_dev isolation breach: ' ~ node.unique_id ~ ' -> ' ~ node_schema
) }}
{%- endif -%}
{%- endif -%}
{%- endfor -%}
{%- endif -%}
{%- elif is_soak -%}
{%- if target.name is not defined
    or target.name not in ['soak', 'soak_offline']
    or target.schema != 'm_soak' -%}
{{ exceptions.raise_compiler_error(
    'Soak isolation requires target.name in soak/soak_offline and schema=m_soak'
) }}
{%- endif -%}
{%- if dq_enabled -%}
{{ exceptions.raise_compiler_error(
    'DATAFORGE_DQ_RESULTS_ENABLED must be false on soak targets until '
    'm_soak_dq writer is implemented'
) }}
{%- endif -%}
{%- if execute -%}
{%- if target.name == 'soak' -%}
{%- set expected_project = env_var('DBT_DATAFORGE_PROJECT_ID', '') -%}
{%- if target.database != expected_project -%}
{{ exceptions.raise_compiler_error('Soak target project mismatch') }}
{%- endif -%}
{%- endif -%}
{%- for node in graph.nodes.values() -%}
{%- if node.config.enabled | default(true)
    and node.resource_type in ['model', 'snapshot', 'seed', 'test'] -%}
{%- if node.database is defined and node.database != target.database -%}
{{ exceptions.raise_compiler_error(
    'Soak node database breach: ' ~ node.unique_id ~ ' -> ' ~ node.database
) }}
{%- endif -%}
{%- set node_schema = node.schema | default(target.schema, true) -%}
{%- if node_schema not in [
    'm_soak_raw', 'm_soak_core', 'm_soak_marts', 'm_soak_dq'
] -%}
{{ exceptions.raise_compiler_error(
    'soak isolation breach: ' ~ node.unique_id ~ ' -> ' ~ node_schema
) }}
{%- endif -%}
{%- endif -%}
{%- endfor -%}
{%- endif -%}
{%- elif execute -%}
{%- for node in graph.nodes.values() -%}
{%- set enabled = node.config.enabled | default(true) -%}
{%- if enabled and 'm3' in (node.tags | default([])) -%}
{{ exceptions.raise_compiler_error(
    'M3 resource ' ~ node.unique_id ~ ' cannot run on ' ~ target.name
) }}
{%- endif -%}
{%- if enabled and 'm5_soak' in (node.tags | default([])) -%}
{{ exceptions.raise_compiler_error(
    'm5_soak resource ' ~ node.unique_id ~ ' cannot run on ' ~ target.name
) }}
{%- endif -%}
{%- endfor -%}
{%- endif -%}
{% endmacro %}
