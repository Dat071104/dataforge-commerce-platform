{# Bounded reopen window for late-arriving facts (v1.1.0, ADR-0041).

   Normal mode reopens the inclusive window of `lookback` calendar partitions:
       <date_col> between date_sub(as_of, interval (lookback - 1) day)
                      and as_of
   so lookback = 14 and as_of = 2027-01-14 covers 2027-01-01 through
   2027-01-14 exactly (14 partitions). as_of resolves from var
   late_arrival_as_of_date, then var ds, then run_started_at; when none is
   available rendering fails closed. Explicit backfill mode (var
   late_arrival_backfill_dates, comma-separated ISO dates) reopens exactly
   the listed order_date partitions. Out-of-window events that arrive in
   normal mode are surfaced by fct_late_arrival_exceptions instead of being
   silently dropped. ISO dates are validated with
   modules.datetime.date.fromisoformat, matching m3_incremental_window.sql,
   so garbage fails at compile time. #}
{% macro late_arriving_partition_filter(date_col) %}
{%- set lb_raw = var('late_arrival_lookback_days', 14) -%}
{%- set lookback = (lb_raw | int) if (lb_raw | string | trim != '') else 14 -%}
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
{%- set as_of = '' -%}
{%- set direct = var('late_arrival_as_of_date', '') -%}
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
{%- if as_of == '' and exceptions is defined -%}
{{ exceptions.raise_compiler_error(
    'late_arrival_as_of_date, ds, or run_started_at must supply a valid ISO date'
) }}
{%- endif -%}
{%- if modules is defined -%}
{%- set _iso_check = modules.datetime.date.fromisoformat(as_of | string) -%}
{%- endif -%}
{%- set offset = lookback - 1 -%}
{{ date_col }} between date_sub(cast('{{ as_of }}' as date), interval {{ offset }} day)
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
{%- set as_of = '' -%}
{%- set direct = var('late_arrival_as_of_date', '') -%}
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
{%- if as_of == '' and exceptions is defined -%}
{{ exceptions.raise_compiler_error(
    'late_arrival_as_of_date, ds, or run_started_at must supply a valid ISO date'
) }}
{%- endif -%}
{%- if modules is defined -%}
{%- set _iso_check = modules.datetime.date.fromisoformat(as_of | string) -%}
{%- endif -%}
{{- as_of -}}
{% endmacro %}

{# Lower-bound-only partition predicate for a source fact whose partition
   column differs from the reopened order_date cohort (fct_return). Backfill
   uses the earliest listed date; normal mode drops the as_of upper bound so
   refunds whose return_date falls after the run date are never pruned. #}
{% macro late_arriving_partition_lower_bound(date_col) %}
{%- set lb_raw = var('late_arrival_lookback_days', 14) -%}
{%- set lookback = (lb_raw | int) if (lb_raw | string | trim != '') else 14 -%}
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
{%- set ns = namespace(min_date='') -%}
{%- for p in parts -%}
{%- set item = p | trim -%}
{%- if modules is defined -%}
{%- set _iso_check = modules.datetime.date.fromisoformat(item) -%}
{%- endif -%}
{%- if ns.min_date == '' or item < ns.min_date -%}
{%- set ns.min_date = item -%}
{%- endif -%}
{%- endfor -%}
{{ date_col }} >= date '{{ ns.min_date }}'
{%- else -%}
{%- set as_of = '' -%}
{%- set direct = var('late_arrival_as_of_date', '') -%}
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
{%- if as_of == '' and exceptions is defined -%}
{{ exceptions.raise_compiler_error(
    'late_arrival_as_of_date, ds, or run_started_at must supply a valid ISO date'
) }}
{%- endif -%}
{%- if modules is defined -%}
{%- set _iso_check = modules.datetime.date.fromisoformat(as_of | string) -%}
{%- endif -%}
{{ date_col }} >= date_sub(cast('{{ as_of }}' as date), interval {{ lookback - 1 }} day)
{%- endif -%}
{% endmacro %}
