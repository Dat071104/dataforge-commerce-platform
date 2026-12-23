{% macro m3_incremental_date_filter(date_col) %}
{%- set as_of = '' -%}
{%- set direct = var('m3_as_of_date', '') -%}
{%- if direct is not none and (direct | string | trim) != '' -%}
{%- set as_of = direct | string | trim -%}
{%- else -%}
{%- set ds = var('ds', '') -%}
{%- if ds is not none and (ds | string | trim) != '' -%}
{%- set as_of = ds | string | trim -%}
{%- elif run_started_at is defined and run_started_at is not none -%}
{%- set as_of = run_started_at.strftime('%Y-%m-%d') -%}
{%- endif -%}
{%- endif -%}
{%- set lb_raw = var('m3_lookback_days', 3) -%}
{%- set lookback = (lb_raw | int) if (lb_raw | string | trim != '') else 3 -%}
{%- set bf_start = var('m3_backfill_start_date', none) -%}
{%- set bf_end = var('m3_backfill_end_date', none) -%}
{%- set has_start = bf_start is not none and bf_start != '' -%}
{%- set has_end = bf_end is not none and bf_end != '' -%}
{%- set ms_raw = var('m3_max_backfill_days', 366) -%}
{%- set max_span = (ms_raw | int) if (ms_raw | string | trim != '') else 366 -%}
{%- if exceptions is defined and (
    (lb_raw | string | trim) != (lookback | string)
    or (ms_raw | string | trim) != (max_span | string)
    or max_span < 1 or max_span > 366
) -%}
{{ exceptions.raise_compiler_error(
    'Lookback/backfill limits must be canonical positive integers; max span <=366'
) }}
{%- endif -%}
{%- if lookback < 1 or lookback > 90 -%}
{%- if exceptions is defined -%}
{{ exceptions.raise_compiler_error(
    'm3_lookback_days must be between 1 and 90; got ' ~ lookback
) }}
{%- endif -%}
{%- endif -%}
{%- if has_start != has_end -%}
{%- if exceptions is defined -%}
{{ exceptions.raise_compiler_error(
    'm3_backfill_start_date and m3_backfill_end_date must both be set'
) }}
{%- endif -%}
{%- endif -%}
{%- if has_start and has_end -%}
{%- set s_str = bf_start | string -%}
{%- set e_str = bf_end | string -%}
{%- if s_str > e_str and exceptions is defined -%}
{{ exceptions.raise_compiler_error(
    'Invalid backfill range: start ' ~ s_str ~ ' > end ' ~ e_str
) }}
{%- endif -%}
{%- if modules is defined -%}
{%- set dt_mod = modules.datetime.date -%}
{%- set d_start = dt_mod.fromisoformat(s_str) -%}
{%- set d_end = dt_mod.fromisoformat(e_str) -%}
{%- if (d_end - d_start).days + 1 > max_span and exceptions is defined -%}
{{ exceptions.raise_compiler_error(
    'Backfill span exceeds m3_max_backfill_days (' ~ max_span ~ ')'
) }}
{%- endif -%}
{%- endif -%}
{%- set start_sql = "cast('" ~ s_str ~ "' as date)" -%}
{%- set end_sql = "cast('" ~ e_str ~ "' as date)" -%}
{%- else -%}
{%- if as_of == '' and exceptions is defined -%}
{{ exceptions.raise_compiler_error(
    'm3_as_of_date, ds, or run_started_at must supply a valid ISO date'
) }}
{%- endif -%}
{%- set offset = lookback - 1 -%}
{%- set a_str = as_of | string -%}
{%- if modules is defined -%}
{%- set _ = modules.datetime.date.fromisoformat(a_str) -%}
{%- endif -%}
{%- set start_sql -%}
date_sub(cast('{{ a_str }}' as date), interval {{ offset }} day)
{%- endset -%}
{%- set end_sql = "cast('" ~ a_str ~ "' as date)" -%}
{%- endif -%}
{{ date_col }} between {{ start_sql }} and {{ end_sql }}
{% endmacro %}
