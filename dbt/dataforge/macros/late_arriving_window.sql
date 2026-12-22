{# Bounded reopen window for late-arriving facts (v1.1.0, ADR-0041).

   Normal mode reopens only partitions inside the lookback window:
       <date_col> >= date_sub(cast(<as_of> as date), interval <lookback> day)
   and <date_col> <= cast(<as_of> as date)

   Explicit backfill mode (var late_arrival_backfill_dates, comma-separated
   ISO dates) reopens exactly the listed order_date partitions and nothing
   else. Out-of-window events that arrive in normal mode are surfaced by
   fct_late_arrival_exceptions instead of being silently dropped. ISO date
   vars are validated with modules.datetime.date.fromisoformat, matching
   m3_incremental_window.sql, so garbage fails at compile time. #}
{% macro late_arriving_partition_filter(date_col) %}
{%- set lb_raw = var('late_arrival_lookback_days', 14) -%}
{%- set lookback = (lb_raw | int) if (lb_raw | string | trim != '') else 14 -%}
{%- set as_of_raw = var('late_arrival_as_of_date', '2025-12-31') -%}
{%- set as_of = as_of_raw or '2025-12-31' -%}
{%- set bf_raw = var('late_arrival_backfill_dates', '') -%}
{%- set backfill = (bf_raw | string | trim) -%}
{%- if exceptions is defined and (
    (lb_raw | string | trim) != (lookback | string)
    or lookback < 1 or lookback > 366
) -%}
{{ exceptions.raise_compiler_error(
    'late_arrival_lookback_days must be a canonical integer between 1 and 366; got ' ~ lb_raw
) }}
{%- endif -%}
{%- if backfill != '' -%}
{%- set parts = backfill.split(',') -%}
{%- if modules is defined -%}
{%- for p in parts -%}
{%- set _iso_check = modules.datetime.date.fromisoformat(p | trim) -%}
{%- endfor -%}
{%- endif -%}
{{ date_col }} in ({%- for p in parts -%}
date '{{ p | trim }}'{% if not loop.last %}, {% endif %}
{%- endfor %})
{%- else -%}
{%- if modules is defined -%}
{%- set _iso_check = modules.datetime.date.fromisoformat(as_of | string) -%}
{%- endif -%}
{{ date_col }} between date_sub(cast('{{ as_of }}' as date), interval {{ lookback }} day)
    and cast('{{ as_of }}' as date)
{%- endif -%}
{% endmacro %}

{# Validated scalar vars for models that need the window bounds as values
   (fct_late_arrival_exceptions), mirroring the validation above. #}
{% macro late_arrival_lookback_days() %}
{%- set lb_raw = var('late_arrival_lookback_days', 14) -%}
{%- set lookback = (lb_raw | int) if (lb_raw | string | trim != '') else 14 -%}
{%- if exceptions is defined and (
    (lb_raw | string | trim) != (lookback | string)
    or lookback < 1 or lookback > 366
) -%}
{{ exceptions.raise_compiler_error(
    'late_arrival_lookback_days must be a canonical integer between 1 and 366; got ' ~ lb_raw
) }}
{%- endif -%}
{{- lookback -}}
{% endmacro %}

{% macro late_arrival_as_of_date() %}
{%- set as_of_raw = var('late_arrival_as_of_date', '2025-12-31') -%}
{%- set as_of = as_of_raw or '2025-12-31' -%}
{%- if modules is defined -%}
{%- set _iso_check = modules.datetime.date.fromisoformat(as_of | string) -%}
{%- endif -%}
{{- as_of -}}
{% endmacro %}
