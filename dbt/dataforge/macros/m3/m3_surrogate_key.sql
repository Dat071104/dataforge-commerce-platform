{% macro m3_surrogate_key(fields) -%}
    to_hex(sha256(to_json_string([
    {%- for field in fields -%}
        coalesce(nullif(trim(cast({{ field }} as string)), ''), '__null__')
        {%- if not loop.last %}, {% endif -%}
    {%- endfor -%}
    ])))
{%- endmacro %}

{% macro m3_unknown_key() -%}
    to_hex(sha256(to_json_string(['__unknown__'])))
{%- endmacro %}

{% macro m3_inferred_key(natural_key_expr) -%}
    {{ m3_surrogate_key([natural_key_expr, "'__inferred__'"]) }}
{%- endmacro %}
