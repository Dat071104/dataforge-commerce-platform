{{
    config(
        materialized='incremental',
        incremental_strategy='insert_overwrite',
        partition_by={
            'field': 'observation_date',
            'data_type': 'date',
            'granularity': 'day'
        },
        require_partition_filter=true,
        on_schema_change='fail',
        cluster_by=['province_id']
    )
}}

{% if is_incremental() %}
    {% set validation_sql %}
with m3_current_output as (
    select
        cast(format_date('%Y%m%d', w.observation_date) as int64)
            as observation_date_key,
        w.observation_date,
        coalesce(dprov.province_key, {{ m3_unknown_key() }}) as province_key,
        w.province_id,
        w.precipitation_mm,
        w.temp_max_c,
        w.is_rain_day,
        w.weather_source
    from {{ ref('int_weather__daily_synthetic') }} as w
    left join {{ ref('dim_province') }} as dprov
        on
            w.province_id = dprov.province_id
            and not dprov.is_unknown
)
{% if is_incremental() %}
    ,

    m3_prior_output as (
        select *
        from {{ this }}
        where observation_date between date '2022-01-01' and date '2026-12-31'
    ),

    m3_old_history as (
        select to_json_string(t) as row_value
        from m3_prior_output as t
        where not ({{ m3_incremental_date_filter('observation_date') }})
    ),

    m3_new_history as (
        select to_json_string(t) as row_value
        from m3_current_output as t
        where not ({{ m3_incremental_date_filter('observation_date') }})
    ),

    m3_removed_history as (
        select row_value from m3_old_history
        except distinct
        select row_value from m3_new_history
    ),

    m3_added_history as (
        select row_value from m3_new_history
        except distinct
        select row_value from m3_old_history
    ),

    m3_empty_replacement_dates as (
        select distinct observation_date
        from m3_prior_output
        where {{ m3_incremental_date_filter('observation_date') }}
        except distinct
        select distinct observation_date from m3_current_output
    )
{% endif %}

select
 (select count(*) from m3_removed_history) as removed_count,
 (select count(*) from m3_added_history) as changed_count,
 (select count(*) from m3_empty_replacement_dates) as empty_count
{% endset %}
{{ m3_assert_scalar(validation_sql) }}
{% endif %}

with m3_current_output as (
    select
        cast(format_date('%Y%m%d', w.observation_date) as int64)
            as observation_date_key,
        w.observation_date,
        coalesce(dprov.province_key, {{ m3_unknown_key() }}) as province_key,
        w.province_id,
        w.precipitation_mm,
        w.temp_max_c,
        w.is_rain_day,
        w.weather_source
    from {{ ref('int_weather__daily_synthetic') }} as w
    left join {{ ref('dim_province') }} as dprov
        on
            w.province_id = dprov.province_id
            and not dprov.is_unknown
)

select *
from m3_current_output
{% if is_incremental() %}
    where {{ m3_incremental_date_filter('observation_date') }}
{% endif %}
