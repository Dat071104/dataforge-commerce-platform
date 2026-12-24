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
