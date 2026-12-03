"""Static metadata publishing must not expose SQL, statistics or identities."""
from __future__ import annotations

import json

import pytest

from scripts.m3_package_docs import package
from scripts.m3_sanitize_catalog import sanitize


def data():
    key = 'model.dataforge.fct_order_line'
    node = {'unique_id': key, 'name': 'fct_order_line', 'resource_type': 'model',
            'database': 'private-project', 'schema': 'm3_dev', 'config': {'enabled': True},
            'raw_code': 'secret SQL', 'compiled_code': 'secret SQL',
            'description': '</script>fixture', 'depends_on': {'nodes': []}, 'columns': {}}
    catalog = {'nodes': {key: {'metadata': {'name': 'fct_order_line', 'schema': 'm3_dev',
        'database': 'private-project', 'owner': 'person@example.com'},
        'stats': {'row_count': {'value': 999}},
        'columns': {'fulfilled_sales_proxy': {'name': 'fulfilled_sales_proxy', 'type': 'NUMERIC',
                                            'index': 1}}}}, 'sources': {}}
    return {'nodes': {key: node}, 'sources': {}, 'metadata': {}}, catalog


def test_sanitized_catalog_is_metadata_only_and_packaged_inline():
    manifest, catalog = data()
    safe_manifest, safe_catalog = sanitize(manifest, catalog, 'private-project')
    encoded = json.dumps([safe_manifest, safe_catalog])
    assert all(x not in encoded for x in ('secret SQL', 'private-project', 'person@example.com', 'row_count'))
    template = 'const m="MANIFEST.JSON INLINE DATA"; const c="CATALOG.JSON INLINE DATA";'
    html = package(template, safe_manifest, safe_catalog)
    assert 'fulfilled_sales_proxy' in html and '</script>' not in html
    assert 'INLINE DATA' not in html
    restored = json.loads(html.split('const m=', 1)[1].split('; const c=', 1)[0])
    assert restored['nodes']['model.dataforge.fct_order_line']['description'] == '</script>fixture'


@pytest.mark.parametrize('template', ['', '"MANIFEST.JSON INLINE DATA"',
    '"MANIFEST.JSON INLINE DATA" "MANIFEST.JSON INLINE DATA" "CATALOG.JSON INLINE DATA"'])
def test_template_drift_rejects(template):
    m, c = data()
    m, c = sanitize(m, c, 'private-project')
    with pytest.raises(ValueError):
        package(template, m, c)


def test_docs_generate_options_follow_subcommand(tmp_path, monkeypatch):
    from scripts import m3_dbt
    monkeypatch.setattr(m3_dbt, 'ROOT', tmp_path)
    monkeypatch.setattr(m3_dbt, 'load_target_config', lambda: {'project_id': 'p1'})
    monkeypatch.setattr('sys.argv', ['m3_dbt.py', '--profiles-dir', str(tmp_path), 'docs', 'generate'])
    calls = []
    def invoke(argv, **kwargs):
        calls.append(argv)
        if argv[1] in ('parse', 'compile'):
            target = tmp_path / argv[argv.index('--target-path') + 1]
            m = {'metadata': {}, 'nodes': {'model.dataforge.probe': {'resource_type': 'model',
                'database': 'p1', 'schema': 'm3_dev', 'config': {}, 'compiled_code': 'SELECT 1'}}}
            (target / 'manifest.json').write_text(json.dumps(m))
        return 0
    monkeypatch.setattr(m3_dbt.subprocess, 'call', invoke)
    assert m3_dbt.main() == 0
    assert calls[-1][1:3] == ['docs', 'generate']
    assert calls[-1].index('--project-dir') > 2
