{% macro m3_scd2_intervals(
    source_relation,
    natural_key,
    effective_col,
    tiebreak_cols,
    order_cols,
    attribute_cols
) %}
with _scd_ranked as (
    select
        *,
        row_number() over (
            partition by {{ natural_key }}, {{ effective_col }}
            order by {{ order_cols | join(', ') }}
        ) as _same_date_rn
    from {{ source_relation }}
    qualify (
        case
            when min(
                to_json_string(struct({{ attribute_cols | join(', ') }}))
            ) over (
                partition by {{ natural_key }}, {{ effective_col }},
                {{ tiebreak_cols | join(', ') }}
            ) != max(
                to_json_string(struct({{ attribute_cols | join(', ') }}))
            ) over (
                partition by {{ natural_key }}, {{ effective_col }},
                {{ tiebreak_cols | join(', ') }}
            )
                then error('Conflicting SCD2 change at identical version/ts')
            else true
        end
    )
),

_scd_deduped as (
    select
        * except (_same_date_rn),
        row_number() over (
            partition by {{ natural_key }}
            order by {{ effective_col }} asc
        ) as version_seq,
        lead({{ effective_col }}) over (
            partition by {{ natural_key }}
            order by {{ effective_col }} asc
        ) as valid_to
    from _scd_ranked
    where _same_date_rn = 1
)

select
    *,
    {{ effective_col }} as valid_from,
    (valid_to is null) as is_current
from _scd_deduped
{% endmacro %}
