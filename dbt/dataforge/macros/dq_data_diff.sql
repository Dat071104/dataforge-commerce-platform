{% macro dq_float_equal_null_safe(
    left_expression,
    right_expression,
    tolerance=0.000001
) -%}
    (
        ({{ left_expression }} IS NULL AND {{ right_expression }} IS NULL)
        OR (
            {{ left_expression }} IS NOT NULL
            AND {{ right_expression }} IS NOT NULL
            AND {{ dq_float_equal(left_expression, right_expression, tolerance=tolerance) }}
        )
    )
{%- endmacro %}
