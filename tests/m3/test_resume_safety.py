"""Adversarial resource-collision, immutable-load and time-travel controls."""
from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace as NS

import pytest

from scripts.m3_load_raw import (
    RawLoaderError,
    _check_creation,
    ensure_m3_bucket,
    ensure_m3_dataset,
    load_gcs_csvs_to_bigquery,
    prove_unchanged_content,
)
from scripts.m3_preflight import BoundaryViolationError, validate_manifest_boundary


@pytest.mark.parametrize('sql', [
    'INSERT INTO `dbt_week7.probe` SELECT 1',
    'INSERT INTO `other.m3_dev.probe` SELECT 1',
    'UPDATE `dbt_week7.probe` SET x=1',
])
def test_external_destinations(sql):
    node = dict(resource_type='model', schema='m3_dev', database='p1',
                config={}, compiled_code=sql)
    with pytest.raises(BoundaryViolationError):
        validate_manifest_boundary({'metadata': {}, 'nodes': {'probe': node}},
                                   expected_target_name='m3_dev', expected_project='p1')


@pytest.mark.parametrize('key', ['pre-hook', 'post-hook'])
def test_hook_rejected_before_dbt(key):
    node = dict(resource_type='model', schema='m3_dev', database='p1',
                config={key: [{'sql': 'INSERT INTO `p1.dbt_week7.probe` SELECT 1'}]})
    with pytest.raises(BoundaryViolationError, match='hook'):
        validate_manifest_boundary({'metadata': {}, 'nodes': {'probe': node}},
                                   expected_target_name='m3_dev', expected_project='p1')


def test_wrapper_never_starts_write_lifecycle_for_invalid_manifest(tmp_path, monkeypatch):
    from scripts import m3_dbt
    monkeypatch.setattr(m3_dbt, 'ROOT', tmp_path)
    monkeypatch.setattr(m3_dbt, 'load_target_config', lambda: {'project_id': 'p1'})
    monkeypatch.setattr('sys.argv', ['m3_dbt.py', '--profiles-dir', str(tmp_path), 'build'])
    invoked = []
    def invoke(argv, **kwargs):
        invoked.append(argv[1])
        target = tmp_path / argv[argv.index('--target-path') + 1]
        manifest = {'metadata': {}, 'nodes': {'probe': {
            'schema': 'm3_dev', 'database': 'other-project', 'config': {}}}}
        (target / 'manifest.json').write_text(json.dumps(manifest))
        return 0
    monkeypatch.setattr(m3_dbt.subprocess, 'call', invoke)
    with pytest.raises(BoundaryViolationError):
        m3_dbt.main()
    assert invoked == ['parse']


def test_direct_live_command_rejected_during_schema_generation():
    from pathlib import Path

    from jinja2 import Environment
    text = (Path(__file__).parents[2] / 'dbt/dataforge/macros/generate_schema_name.sql').read_text()
    def reject(message):
        raise BoundaryViolationError(message)
    module = Environment().from_string(text).make_module({
        'target': NS(name='m3_dev', schema='m3_dev'),
        'invocation_args_dict': {'which': 'run'}, 'env_var': lambda k, default='': default,
        'exceptions': NS(raise_compiler_error=reject),
    })
    with pytest.raises(BoundaryViolationError, match='before schema creation'):
        module.generate_schema_name(None, None)


def test_profile_requires_wrapper_project_even_when_manifest_is_cached():
    from pathlib import Path

    import yaml
    from jinja2 import Environment

    profile_path = Path(__file__).parents[2] / 'dbt/dataforge/profiles.example.yml'
    env = Environment()
    env.globals['env_var'] = lambda name, default='': (
        'demo-project' if name == 'DATAFORGE_M3_ENTRY_PROJECT' else default
    )
    profile = yaml.safe_load(env.from_string(profile_path.read_text()).render())
    assert profile['dataforge']['outputs']['m3_dev']['project'] == 'demo-project'


def test_schema_identity_preserves_precision_and_normalizes_api_aliases():
    from google.cloud import bigquery

    from scripts.m3_load_raw import schema_identity
    a = [bigquery.SchemaField('n', 'INT64'), bigquery.SchemaField('v', 'NUMERIC', precision=18, scale=2)]
    b = [bigquery.SchemaField.from_api_repr({'name': 'n', 'type': 'INTEGER', 'mode': 'NULLABLE'}),
         bigquery.SchemaField.from_api_repr({'name': 'v', 'type': 'NUMERIC', 'mode': 'NULLABLE',
                                             'precision': '18', 'scale': '2'})]
    assert schema_identity(a) == schema_identity(b)
    b[1] = bigquery.SchemaField('v', 'NUMERIC', precision=18, scale=4)
    assert schema_identity(a) != schema_identity(b)


def test_collision_and_identity_resume(tmp_path):
    resource = NS(id='bucket', time_created=datetime.now(timezone.utc))
    record = tmp_path / 'creation.json'
    with pytest.raises(RawLoaderError, match='collision'):
        _check_creation('bucket', resource, False, record)
    _check_creation('bucket', resource, True, record)
    _check_creation('bucket', resource, False, record)
    resource.time_created += timedelta(seconds=1)
    with pytest.raises(RawLoaderError, match='collision'):
        _check_creation('bucket', resource, False, record)


def test_resource_config_drift(tmp_path):
    now = datetime.now(timezone.utc)
    record = tmp_path / 'creation.json'
    bucket = NS(id='bucket', time_created=now, labels={}, storage_class='STANDARD',
                versioning_enabled=False, soft_delete_policy=NS(retention_duration_seconds=0),
                lifecycle_rules=[])
    dataset = NS(full_dataset_id='p1:m3_dev', created=now, labels={},
                 default_table_expiration_ms=None)
    record.write_text(json.dumps({'bucket': {'id': 'bucket', 'created': now.isoformat()},
                                 'dataset': {'id': 'p1:m3_dev', 'created': now.isoformat()}}))
    with pytest.raises(RawLoaderError, match='drift'):
        ensure_m3_bucket(NS(bucket=lambda _: bucket, get_bucket=lambda _: bucket),
                         bucket_name='dataforge-m3-test', target_bronze_bucket='retained-bronze',
                         region='us-central1', labels={'phase': 'm3'}, creation_record=record)
    with pytest.raises(RawLoaderError, match='drift'):
        ensure_m3_dataset(NS(get_dataset=lambda _: dataset), project_id='p1',
                          dataset_id='m3_dev', region='us-central1', labels={'phase': 'm3'},
                          creation_record=record)


def test_missing_recorded_resource_is_not_recreated(tmp_path):
    from google.api_core.exceptions import NotFound
    record = tmp_path / 'creation.json'
    record.write_text(json.dumps({'bucket': {}, 'dataset': {}}))
    def missing(_):
        raise NotFound('missing')
    with pytest.raises(RawLoaderError, match='refusing recreation'):
        ensure_m3_bucket(NS(bucket=lambda _: NS(), get_bucket=missing),
            bucket_name='dataforge-m3-test', target_bronze_bucket='retained-bronze',
            region='us-central1', labels={}, creation_record=record)
    with pytest.raises(RawLoaderError, match='refusing recreation'):
        ensure_m3_dataset(NS(get_dataset=missing), project_id='p1', dataset_id='m3_dev',
                          region='us-central1', labels={}, creation_record=record)


@pytest.mark.parametrize('mutation', ['schema', 'manifest', 'expiry', 'job_uri'])
def test_same_count_cannot_hide_bad_load(mutation):
    now = datetime.now(timezone.utc)
    table = NS(num_rows=10, schema=['typed'], labels={'phase': 'm3'},
               expires=now + timedelta(days=30), modified=now)
    original = dict(job_id='original', manifest_sha256='sha',
                    expiration_utc=table.expires.isoformat(), loaded_at_utc=now.isoformat())
    job = NS(state='DONE', error_result=None, errors=None, destination='p1.m3_dev.raw_orders',
             source_uris=['gs://b/a'], schema=['typed'], write_disposition='WRITE_EMPTY',
             output_rows=10, ended=now, job_id='original')
    if mutation == 'schema':
        table.schema = ['wrong']
    elif mutation == 'manifest':
        original['manifest_sha256'] = 'wrong'
    elif mutation == 'expiry':
        table.expires = None
    else:
        job.source_uris = ['gs://b/wrong']
    with pytest.raises(RawLoaderError):
        load_gcs_csvs_to_bigquery(NS(get_table=lambda _: table, get_job=lambda *a, **k: job),
            project_id='p1', dataset_id='m3_dev', table_name='raw_orders',
            gcs_uris=['gs://b/a'], schema=['typed'], expected_rows=10, labels={'phase': 'm3'},
            initial_load=original, manifest_sha='sha')


@pytest.mark.parametrize('changed', [False, True])
def test_duplicate_pair_requires_sum_not_only_xor(changed):
    # Two repeated rows can have equal COUNT and XOR but different numeric sums.
    rows = [{'n': 2, 'hash_sum': 4, 'hash_xor': 0},
            {'n': 2, 'hash_sum': 8 if changed else 4, 'hash_xor': 0}]
    def query(sql, **kwargs):
        result = ([{'n': 0}] if 'JOBS_BY_PROJECT' in sql else
                  [rows[1]] if 'SYSTEM_TIME' in sql else [rows[0]])
        return NS(result=lambda **k: result, job_id='proof', total_bytes_billed=1,
                  total_bytes_processed=1)
    client = NS(query=query)
    job = NS(ended=datetime.now(timezone.utc), job_id='initial')
    if changed:
        with pytest.raises(RawLoaderError, match='content mismatch'):
            prove_unchanged_content(client, 'p1.m3_dev.raw_orders', job)
    else:
        assert prove_unchanged_content(client, 'p1.m3_dev.raw_orders', job)['status'] == 'PASS'


def test_out_of_window_fails_without_query():
    with pytest.raises(RawLoaderError, match='seven-day'):
        prove_unchanged_content(NS(), 'p1.m3_dev.raw_orders',
                                NS(ended=datetime.now(timezone.utc) - timedelta(days=8)))


def test_provenance_noop_preserves_original_time_job_and_expiry():
    from dataforge.generator_v2.schema import COMMERCE_TABLES
    from scripts.m3_load_raw import _write_provenance_table
    now = datetime.now(timezone.utc)
    expiry = now + timedelta(days=29)
    records = [dict(table_name='raw_' + t, manifest_sha256='sha', gcs_prefix='gs://b/p',
                    load_job_id='job_' + t, physical_rows=2, loaded_at_utc=now)
               for t in COMMERCE_TABLES]
    table = NS(expires=expiry, labels={'phase': 'm3'})
    # No load/update methods: an attempted rewrite would fail this test.
    client = NS(get_table=lambda _: table, list_rows=lambda _: records)
    result = _write_provenance_table(client, project_id='p1', dataset_id='m3_dev',
        manifest_sha='sha', gcs_prefix='gs://b/p', labels={'phase': 'm3'},
        load_results={t: {'job_id': 'job_' + t} for t in COMMERCE_TABLES},
        plan=NS(tables={t: {'physical_rows': 2} for t in COMMERCE_TABLES}))
    assert result['action'] == 'NOOP'
    assert table.expires == expiry
    assert all(r['loaded_at_utc'] == now and r['load_job_id'].startswith('job_') for r in records)
