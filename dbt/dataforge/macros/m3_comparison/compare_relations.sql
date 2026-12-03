{% macro m3_compare_relations(left_relation, right_relation, columns) %}
with left_only as (
    select {{ columns | join(', ') }} from {{ left_relation }}
    except distinct
    select {{ columns | join(', ') }} from {{ right_relation }}
),

right_only as (
    select {{ columns | join(', ') }} from {{ right_relation }}
    except distinct
    select {{ columns | join(', ') }} from {{ left_relation }}
)

select
    (select count(*) from {{ left_relation }}) as left_rows,
    (select count(*) from {{ right_relation }}) as right_rows,
    (select count(*) from left_only) as left_only_rows,
    (select count(*) from right_only) as right_only_rows
{% endmacro %}

{% macro m3_compare_measure_sums(left_relation, right_relation, measures) %}
    {% for measure in measures %}
select
    '{{ measure }}' as measure_name,
    (
        select coalesce(sum(cast({{ measure }} as numeric)), numeric '0')
        from {{ left_relation }}
    ) as left_value,
    (
        select coalesce(sum(cast({{ measure }} as numeric)), numeric '0')
        from {{ right_relation }}
    ) as right_value
{% if not loop.last %}union all{% endif %}
    {% endfor %}
{% endmacro %}
