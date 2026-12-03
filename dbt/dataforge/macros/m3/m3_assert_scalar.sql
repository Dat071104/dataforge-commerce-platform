{% macro m3_assert_scalar(validation_sql) %}
    {% if execute and (
        flags is not defined or flags.WHICH not in ['compile', 'test']
    ) %}
        {% set normalized = validation_sql | trim %}
        {% set own_history = normalized | lower %}
        {% set forbidden = '(?<![a-z_])('
            ~ 'insert|update|delete|merge|truncate|create|drop|alter|export|'
            ~ 'load|call|execute|begin|declare|set)(?![a-z_])' %}
{% if ';' in normalized
    or not modules.re.match('(?is)^(select|with) ', normalized)
    or modules.re.search(forbidden, normalized, modules.re.IGNORECASE)
    or not (
        (
            own_history.startswith('with m3_current_output as')
            and own_history.endswith('as empty_count')
        )
        or own_history.startswith('select count(*) as removed_count')
    ) %}
            {{ exceptions.raise_compiler_error(
                'Unsafe scalar validation SQL'
            ) }}
        {% endif %}
        {% set result = run_query(normalized) %}
        {% if result is none or result.rows | length != 1 %}
            {{ exceptions.raise_compiler_error(
                'Scalar validation must return one row'
            ) }}
        {% endif %}
        {% for value in result.rows[0] %}
            {% if value is none or value | int != 0 %}
                {{ exceptions.raise_compiler_error(
                    'Historical validation failed; rebuild required'
                ) }}
            {% endif %}
        {% endfor %}
    {% endif %}
{% endmacro %}
