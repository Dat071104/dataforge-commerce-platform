"""Regressions for missing classification and unsafe consumer projections."""
from __future__ import annotations

from copy import deepcopy

import pytest

from scripts.m3_classification_coverage import coverage
from scripts.m3_pii_guard import validate_interface


def classified():
    key = 'model.dataforge.dim_customer'
    manifest = {'nodes': {key: {'schema': 'm3_dev', 'resource_type': 'model', 'config': {}}}}
    catalog = {'nodes': {key: {'columns': {'customer_key': {}}}}}
    meta = {'classification': 'confidential', 'pii_type': 'synthetic_business_identifier',
            'purpose': 'Synthetic analytical joins.', 'retention_days': 30}
    registry = {'nodes': {key: {'columns': {'customer_key': meta}}}}
    return manifest, catalog, registry


def test_registry_coverage_rejects_new_undeclared_column():
    manifest, catalog, registry = classified()
    assert coverage(manifest, catalog, registry)['complete'] == 1
    catalog['nodes']['model.dataforge.dim_customer']['columns']['extra_id'] = {}
    with pytest.raises(ValueError, match='classification missing'):
        coverage(manifest, catalog, registry)


def test_metadata_registry_is_not_mistaken_for_dbt_declarations():
    manifest, catalog, registry = classified()
    with pytest.raises(ValueError):
        coverage(manifest, catalog, registry, require_dbt_meta=True)


def interface():
    return {'tables': [{'view': 'mart_bi_orders_v1', 'date_column': 'order_date',
        'date_bounds': ['2024-01-01', '2025-12-31'], 'columns': [
            {'name': 'order_id', 'transform': 'sha256_synthetic_business_id'}]}]}


@pytest.mark.parametrize('field', ['email', 'phone', 'national_id', 'salary'])
def test_direct_identity_column_never_reaches_consumer(field):
    data = interface()
    data['tables'][0]['columns'].append({'name': field, 'transform': 'passthrough'})
    with pytest.raises(ValueError, match='direct identity'):
        validate_interface(data)


def test_identifiers_and_partition_bounds_are_not_optional():
    good = interface()
    assert validate_interface(good)['status'] == 'PASS'
    bad = deepcopy(good)
    bad['tables'][0]['columns'][0]['transform'] = 'passthrough'
    with pytest.raises(ValueError, match='tokenized'):
        validate_interface(bad)
    bad = deepcopy(good)
    bad['tables'][0]['date_bounds'] = None
    with pytest.raises(ValueError, match='unbounded'):
        validate_interface(bad)
