"""Read-only SQL allowlist and pre-lifecycle rejection regressions."""
from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace as NS

import pytest
from google.api_core.exceptions import NotFound

from scripts import m3_dbt, m3_load_raw
from scripts.m3_preflight import BoundaryViolationError, validate_manifest_boundary


def manifest(sql='SELECT 1 AS id', config=None, kind='model'):
    return {'metadata': {}, 'nodes': {'model.dataforge.probe': {
        'resource_type': kind, 'schema': 'm3_dev', 'database': 'p1',
        'config': config or {}, 'raw_code': sql, 'compiled_code': sql}}}


@pytest.mark.parametrize('sql,config', [
    ('SELECT 1', {'sql_header': 'INSERT INTO `p1.dbt_week7.probe` SELECT 1;'}),
    ('DELETE `dbt_week7.probe` WHERE TRUE', {}),
    ('SELECT 1; SELECT 2', {}),
    ('MERGE `p1.m3_dev.probe` USING (SELECT 1) ON FALSE WHEN NOT MATCHED THEN INSERT ROW', {}),
    ("EXECUTE IMMEDIATE 'SELECT 1'", {}),
    ('SELECT 1', {'post-hook': [{'sql': '{{ unknown_hook() }}'}]}),
    ('WITH x AS (SELECT 1) DELETE `p1.m3_dev.probe` WHERE TRUE', {}),
    ("{% do run_query('DELETE `dbt_week7.probe` WHERE TRUE') %} SELECT 1", {}),
    ('NONSENSE UNKNOWN SQL', {}),
])
def test_wrapper_rejects_before_compile_or_run(sql, config, tmp_path, monkeypatch):
    monkeypatch.setattr(m3_dbt, 'ROOT', tmp_path)
    monkeypatch.setattr(m3_dbt, 'load_target_config', lambda: {'project_id': 'p1'})
    monkeypatch.setattr('sys.argv', ['m3_dbt.py', '--profiles-dir', str(tmp_path), 'build'])
    calls = []
    def invoke(argv, **kwargs):
        calls.append(argv[1])
        path = tmp_path / argv[argv.index('--target-path') + 1]
        (path / 'manifest.json').write_text(json.dumps(manifest(sql, config)))
        return 0
    monkeypatch.setattr(m3_dbt.subprocess, 'call', invoke)
    with pytest.raises(BoundaryViolationError):
        m3_dbt.main()
    assert calls == ['parse']


@pytest.mark.parametrize('kind', ['model', 'snapshot', 'seed', 'test'])
def test_readonly_compiled_nodes_are_compatible(kind):
    data = manifest("-- read only\nWITH x AS (SELECT 'DELETE; INSERT' AS v) SELECT * FROM x;", kind=kind)
    assert validate_manifest_boundary(data, expected_target_name='m3_dev',
        expected_project='p1', require_compiled=True)['status'] == 'PASS'


def test_unknown_operation_rejected():
    data = manifest('{{ unknown_hook() }}', kind='operation')
    with pytest.raises(BoundaryViolationError, match='operation'):
        validate_manifest_boundary(data, expected_target_name='m3_dev', expected_project='p1')


@pytest.mark.parametrize('name', ['not_null', 'unique', 'relationships', 'accepted_values'])
def test_exact_standard_generic_test_template_compiles_to_read_only(name):
    data = manifest('SELECT 1 AS violation', kind='test')
    data['nodes']['model.dataforge.probe']['raw_code'] = (
        '{{ test_' + name + '(**_dbt_generic_test_kwargs) }}{{ config(enabled=True) }}')
    assert validate_manifest_boundary(data, expected_target_name='m3_dev',
        expected_project='p1', require_compiled=True)['status'] == 'PASS'
    data['nodes']['model.dataforge.probe']['compiled_code'] = 'DELETE target WHERE TRUE'
    with pytest.raises(BoundaryViolationError):
        validate_manifest_boundary(data, expected_target_name='m3_dev',
                                  expected_project='p1', require_compiled=True)


@pytest.mark.parametrize('missing', ['job', 'time_travel'])
def test_missing_verification_never_submits_load_or_update(missing, monkeypatch):
    now = datetime.now(timezone.utc)
    table = NS(num_rows=10, schema=['typed'], labels={'phase': 'm3'},
               expires=now + timedelta(days=30), modified=now + timedelta(seconds=1))
    initial = dict(job_id='original', manifest_sha256='sha',
                   expiration_utc=table.expires.isoformat(), loaded_at_utc=now.isoformat())
    original = NS(state='DONE', error_result=None, errors=None, destination='p1.m3_dev.raw_orders',
                  source_uris=['gs://b/a'], schema=['typed'], write_disposition='WRITE_EMPTY',
                  output_rows=10, ended=now, job_id='original')
    writes = []
    def get_job(*args, **kwargs):
        if missing == 'job':
            raise NotFound('missing original job')
        return original
    def proof(*args, **kwargs):
        raise NotFound('missing time travel')
    monkeypatch.setattr(m3_load_raw, 'prove_unchanged_content', proof)
    client = NS(get_table=lambda _: table, get_job=get_job,
                load_table_from_uri=lambda *a, **k: writes.append('load'),
                update_table=lambda *a, **k: writes.append('update'))
    with pytest.raises(NotFound):
        m3_load_raw.load_gcs_csvs_to_bigquery(client, project_id='p1', dataset_id='m3_dev',
            table_name='raw_orders', gcs_uris=['gs://b/a'], schema=['typed'],
            expected_rows=10, labels={'phase': 'm3'}, initial_load=initial, manifest_sha='sha')
    assert writes == []
