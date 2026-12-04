"""Regression rendering for scalar pre-write validation and allocation."""
from __future__ import annotations

import datetime
import hashlib
import re
from pathlib import Path
from types import SimpleNamespace as NS

import pytest
from jinja2 import Environment

from scripts.m3_preflight import BoundaryViolationError, _assert_read_only_query

ROOT = Path(__file__).resolve().parents[2] / 'dbt/dataforge'


def fail(message):
    raise ValueError(message)


@pytest.mark.parametrize('model', ['core/fct_inventory_daily.sql', 'core/fct_order_fulfillment.sql'])
def test_empty_current_output_rejects_before_target_change(model):
    env = Environment(extensions=['jinja2.ext.do'])
    calls = []
    context = {'execute': True, 'modules': NS(re=re, datetime=datetime),
               'exceptions': NS(raise_compiler_error=fail),
               'var': lambda name, default=None: default,
               'config': lambda **kw: '', 'ref': lambda name: name,
               'this': 'populated_prior', 'is_incremental': lambda: True,
               'm3_unknown_key': lambda: "'unknown'"}
    model_path = ROOT / 'models/marts' / model
    context['model'] = NS(unique_id='model.dataforge.' + model_path.stem,
        checksum=NS(name='sha256', checksum=hashlib.sha256(
            model_path.read_text(encoding='utf-8').strip().encode('utf-8')).hexdigest()))
    window = env.from_string((ROOT / 'macros/m3/m3_incremental_window.sql').read_text(encoding='utf-8')).make_module(context)
    context['m3_incremental_date_filter'] = window.m3_incremental_date_filter
    def query(sql):
        _assert_read_only_query('empty-source-scalar', sql)
        assert 'count(*)' in sql.lower()
        assert sql.strip().lower().startswith(('select', 'with'))
        calls.append(sql)
        # Populated target + no source produces a positive removal/empty count.
        return NS(rows=[[1]])
    context['run_query'] = query
    guard = env.from_string((ROOT / 'macros/m3/m3_assert_scalar.sql').read_text(encoding='utf-8')).make_module(context)
    context['m3_assert_scalar'] = guard.m3_assert_scalar
    with pytest.raises(ValueError, match='Historical validation failed'):
        env.from_string((ROOT / 'models/marts' / model).read_text(encoding='utf-8')).render(context)
    assert len(calls) == 1
    # Rendering stopped before materialization; no mutation API is supplied.


@pytest.mark.parametrize('sql', ['SELECT 0; SELECT 0', 'DELETE target WHERE TRUE',
                                'WITH x AS (SELECT 1) INSERT INTO target SELECT * FROM x'])
def test_scalar_macro_rejects_write_or_multi_statement_without_query(sql):
    env = Environment(extensions=['jinja2.ext.do'])
    def unexpected(_):
        raise AssertionError('unsafe SQL reached query execution')
    module = env.from_string((ROOT / 'macros/m3/m3_assert_scalar.sql').read_text(encoding='utf-8')).make_module({
        'execute': True, 'modules': NS(re=re), 'exceptions': NS(raise_compiler_error=fail),
        'run_query': unexpected})
    with pytest.raises(ValueError, match='Unsafe scalar'):
        module.m3_assert_scalar(sql)


@pytest.mark.parametrize('identity', ['unknown_caller', 'modified_source'])
def test_scalar_guard_rejects_unapproved_source_identity(identity):
    env = Environment(extensions=['jinja2.ext.do'])
    context = {'execute': True, 'modules': NS(re=re),
        'exceptions': NS(raise_compiler_error=fail),
        'model': NS(unique_id=('model.dataforge.unreviewed' if identity == 'unknown_caller'
                               else 'model.dataforge.fct_inventory_daily'),
                    checksum=NS(name='sha256', checksum='0' * 64))}
    def unexpected(_):
        raise AssertionError('unapproved scalar caller reached warehouse query')
    context['run_query'] = unexpected
    module = env.from_string((ROOT / 'macros/m3/m3_assert_scalar.sql').read_text(encoding='utf-8')).make_module(context)
    with pytest.raises(ValueError, match='source template identity'):
        module.m3_assert_scalar('select count(*) as removed_count from unnest(array<int64>[])')


@pytest.mark.parametrize('command,expected_calls', [('build', 1), ('run', 1), ('test', 0), ('compile', 0)])
def test_scalar_skip_depends_only_on_invocation_command(command, expected_calls):
    calls = []
    context = {'execute': True, 'flags': NS(WHICH=command), 'modules': NS(re=re),
        'exceptions': NS(raise_compiler_error=fail),
        'var': lambda *a: True, 'env_var': lambda *a: 'test',
        'model': NS(unique_id='model.dataforge.fct_order_fulfillment',
            checksum=NS(name='sha256', checksum=hashlib.sha256(
                (ROOT/'models/marts/core/fct_order_fulfillment.sql').read_text(encoding='utf-8').strip().encode()).hexdigest()))}
    def query(sql):
        calls.append(sql)
        return NS(rows=[[0]])
    context['run_query'] = query
    module = Environment(extensions=['jinja2.ext.do']).from_string(
        (ROOT / 'macros/m3/m3_assert_scalar.sql').read_text(encoding='utf-8')).make_module(context)
    module.m3_assert_scalar('select count(*) as removed_count from unnest(array<int64>[])')
    assert len(calls) == expected_calls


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
