{% macro bigquery_table_options(config, node, temporary) %}
    {% set opts = adapter.get_table_options(config, node, temporary) %}
    {% if target.name == 'm3_dev' and not temporary %}
{% do opts.update({
    'expiration_timestamp': "timestamp('2027-01-02 00:00:00+00')",
    'labels': [
        ('project', 'dataforge'), ('phase', 'm3'),
        ('managed_by', 'dataforge'), ('data_classification', 'synthetic'),
        ('ttl', '2027-01-02')
    ]
}) %}
    {% endif %}
    {{ return(bigquery_options(opts)) }}
{% endmacro %}

{% macro bigquery_view_options(config, node) %}
    {% set opts = adapter.get_view_options(config, node) %}
    {% if target.name == 'm3_dev' %}
{% do opts.update({
    'expiration_timestamp': "timestamp('2027-01-02 00:00:00+00')",
    'labels': [
        ('project', 'dataforge'), ('phase', 'm3'),
        ('managed_by', 'dataforge'), ('data_classification', 'synthetic'),
        ('ttl', '2027-01-02')
    ]
}) %}
    {% endif %}
    {{ return(bigquery_options(opts)) }}
{% endmacro %}
