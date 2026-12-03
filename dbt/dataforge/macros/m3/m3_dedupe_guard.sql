{% macro m3_dedupe_qualify(pk_col, value_cols, order_cols) %}
qualify (
    case
        when min(to_json_string(struct({{ value_cols | join(', ') }}))) over (
            partition by {{ pk_col }}
        ) != max(to_json_string(struct({{ value_cols | join(', ') }}))) over (
            partition by {{ pk_col }}
        )
            then error(
                'Conflicting duplicate PK in {{ this.identifier }}: pk='
                || to_json_string(struct({{ pk_col }}))
            )
        else row_number() over (
            partition by {{ pk_col }}
            order by {{ order_cols | join(', ') }}
        ) = 1
    end
)
{% endmacro %}
