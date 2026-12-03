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
        {% set approved_templates = {
            'model.dataforge.fct_inventory_daily':
                'c436309ff6327a44729b89acd510b4f1'
                ~ '85dd6f34101c7b4f95485aa1d6fcc645',
            'model.dataforge.fct_order_fulfillment':
                '611f1bc806568bec34e976b0f49d05f5'
                ~ 'bbeb3ea807d4fb08740b533316361399',
            'model.dataforge.fct_order_line':
                'bafd620cfb4d62508d0b636f843d57b6'
                ~ '8379f0470a1f6997fff045727902847e',
            'model.dataforge.fct_payment':
                'bcd8dc0a6e05fee339d1a13d1a20383e'
                ~ '0646b88dd26d215e712496d5512ba288',
            'model.dataforge.fct_return':
                '72edb13cd2a382e7e343785fc30ec0ef'
                ~ '974467be00571b1ca4188cde2759ac7d',
            'model.dataforge.fct_weather_daily':
                '2f3cd6e95f3c8c3e665048e4ef98a481'
                ~ '3aac9fc6d9d66a1fc223bf0d2ab8482e'
        } %}
        {% if model is not defined
            or model.unique_id not in approved_templates
            or model.checksum.name != 'sha256'
            or model.checksum.checksum != approved_templates[model.unique_id] %}
            {{ exceptions.raise_compiler_error(
                'Unapproved scalar caller source template identity'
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
