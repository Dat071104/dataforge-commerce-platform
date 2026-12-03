"""Relocation checks must detect semantic changes without comparing parser clocks."""
from __future__ import annotations

from copy import deepcopy

import pytest

from scripts.m3_compare_legacy_manifest import compare


def fixture():
    node = {'resource_type': 'model', 'name': 'stg_week5_orders', 'schema': 'offline',
            'database': 'offline-project', 'alias': 'stg_week5_orders', 'tags': ['week7'],
            'raw_code': 'SELECT 1 AS order_id', 'original_file_path': 'models/staging/stg_week5_orders.sql',
            'depends_on': {'nodes': ['source.dataforge.orders']},
            'config': {'materialized': 'view', 'enabled': True}}
    before = {'nodes': {'model.dataforge.stg_week5_orders': node},
              'sources': {'source.dataforge.orders': {'schema': 'silver', 'created_at': 1}}}
    after = deepcopy(before)
    current = after['nodes']['model.dataforge.stg_week5_orders']
    current.update(original_file_path='models\\legacy\\staging\\stg_week5_orders.sql',
                   deprecation_date='2027-01-02T00:00:00+00:00')
    after['sources']['source.dataforge.orders']['created_at'] = 2
    return before, after


def test_relocation_preserves_relations_and_source_contracts():
    before, after = fixture()
    assert compare(before, after)['moved_models'] == 1


@pytest.mark.parametrize('field,value', [('alias', 'changed'), ('schema', 'retained'),
                                       ('raw_code', 'SELECT 2 AS order_id')])
def test_semantic_change_is_rejected(field, value):
    before, after = fixture()
    after['nodes']['model.dataforge.stg_week5_orders'][field] = value
    with pytest.raises(ValueError):
        compare(before, after)


def test_source_schema_change_is_not_ignored_with_parser_clock():
    before, after = fixture()
    after['sources']['source.dataforge.orders']['schema'] = 'changed'
    with pytest.raises(ValueError, match='source definitions'):
        compare(before, after)
