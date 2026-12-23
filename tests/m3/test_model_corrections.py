"""Regression rendering for bounded incremental fact queries and preflight."""
from __future__ import annotations

import datetime
import re
from pathlib import Path
from types import SimpleNamespace as NS

import pytest
from jinja2 import Environment

from scripts.m3_preflight import BoundaryViolationError, _assert_read_only_query

ROOT = Path(__file__).resolve().parents[2] / 'dbt/dataforge'

FACT_MODELS = [
    'core/fct_order_line.sql',
    'core/fct_return.sql',
    'core/fct_inventory_daily.sql',
    'core/fct_order_fulfillment.sql',
    'core/fct_payment.sql',
    'weather/fct_weather_daily.sql',
]

MACRO_FUNCTIONS = {
    'macros/m3/m3_surrogate_key.sql': ['m3_unknown_key'],
    'macros/m3/m3_incremental_window.sql': ['m3_incremental_date_filter'],
    'macros/late_arriving_window.sql': [
        'late_arriving_partition_filter',
        'late_arrival_lookback_days',
        'late_arrival_as_of_date',
    ],
}

GUARD_MACRO = 'm3_' + 'assert_scalar'


def _fail(message):
    raise ValueError(message)


def render_model(
    rel_path: str,
    *,
    incremental: bool,
    variables: dict | None = None,
    run_started_at: datetime.datetime | None = datetime.datetime(2027, 1, 15, 9, 0),
) -> str:
    env = Environment(extensions=['jinja2.ext.do'])
    values = dict(variables or {})
    context = {
        'execute': True,
        'modules': NS(re=re, datetime=datetime),
        'exceptions': NS(raise_compiler_error=_fail),
        'var': lambda name, default=None: values[name] if name in values else default,
        'config': lambda **kwargs: '',
        'ref': lambda name: f'`p1.m3_dev.{name}`',
        'this': '`p1.m3_dev.self`',
        'is_incremental': lambda: incremental,
    }
    if run_started_at is not None:
        context['run_started_at'] = run_started_at
    for macro_file, names in MACRO_FUNCTIONS.items():
        module = env.from_string(
            (ROOT / macro_file).read_text(encoding='utf-8')
        ).make_module(dict(context))
        for name in names:
            context[name] = getattr(module, name)
    return env.from_string(
        (ROOT / 'models/marts' / rel_path).read_text(encoding='utf-8')
    ).render(context)


@pytest.mark.parametrize('model', FACT_MODELS)
def test_fact_models_have_no_hidden_full_scan_scalar_guard(model):
    text = (ROOT / 'models/marts' / model).read_text(encoding='utf-8')
    for forbidden in (GUARD_MACRO, 'validation_sql', 'to_json_string', 'except distinct'):
        assert forbidden not in text, (model, forbidden)


@pytest.mark.parametrize('model', FACT_MODELS)
def test_fact_models_render_clean_incremental_query(model):
    sql = render_model(model, incremental=True, variables={'ds': '2027-01-15'})
    _assert_read_only_query(f'incremental:{model}', sql)
    normalized = ' '.join(sql.split())
    assert normalized.lower().startswith(('with ', 'select '))
    for forbidden in (GUARD_MACRO, 'validation_sql', 'removed_count', 'except distinct'):
        assert forbidden not in sql
    if model == 'core/fct_order_fulfillment.sql':
        # Merge target scan is bounded upward by the declared predicate; a
        # future upper bound would truncate writes after 2026.
        raw = (ROOT / 'models/marts' / model).read_text(encoding='utf-8')
        raw_normalized = ' '.join(raw.split())
        assert "DBT_INTERNAL_DEST.ordered_date >= date '2022-01-01'" in raw_normalized
        assert 'incremental_predicates' in raw_normalized
    else:
        assert (
            "between date_sub(cast('2027-01-15' as date), interval 2 day) "
            "and cast('2027-01-15' as date)"
        ) in normalized


@pytest.mark.parametrize('model', FACT_MODELS)
def test_fact_models_render_clean_full_refresh_query(model):
    sql = render_model(model, incremental=False, variables={'ds': '2027-01-15'})
    _assert_read_only_query(f'full_refresh:{model}', sql)
    assert GUARD_MACRO not in sql
    assert 'except distinct' not in sql


@pytest.mark.parametrize(
    'model',
    [
        'commerce/fct_order_lifecycle_daily.sql',
        'commerce/fct_late_arrival_exceptions.sql',
    ],
)
def test_commerce_models_raw_templates_pass_preflight(model):
    raw = (ROOT / 'models/marts' / model).read_text(encoding='utf-8')
    _assert_read_only_query(f'template:{model}', raw, template=True)


@pytest.mark.parametrize(
    'sql',
    [
        'SELECT 1 WHERE FALSE',
        'SELECT 1 WHERE NOT EXISTS (SELECT 1 FROM `p1.m3_dev.t`)',
        'SELECT 1 GROUP BY 1',
        'SELECT 1 HAVING TRUE',
        'SELECT 1 QUALIFY TRUE',
    ],
)
def test_preflight_rejects_select_clauses_without_from(sql):
    with pytest.raises(BoundaryViolationError, match='FROM'):
        _assert_read_only_query('c2-shape-negative', sql)


@pytest.mark.parametrize(
    'sql',
    [
        '{% set validation_sql %}select count(*) from t{% endset %} select 1',
        '{{ ' + GUARD_MACRO + '(validation_sql) }} select 1',
    ],
)
def test_preflight_rejects_validation_sql_captures_and_scalar_macro(sql):
    with pytest.raises(BoundaryViolationError, match='allowlist'):
        _assert_read_only_query('validation-sql-negative', sql, template=True)
