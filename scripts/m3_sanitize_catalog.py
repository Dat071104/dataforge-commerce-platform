"""Allowlist metadata-only dbt manifest/catalog artifacts for offline publishing."""
from __future__ import annotations

import argparse
import json
import re
from pathlib import Path
from typing import Any


def clean_text(value: Any, project: str) -> str:
    text = str(value or '').replace(project, '<PROJECT_ID>')
    if any(marker in text for marker in ('codex/', 'codex\\', 'M_PLAN/', 'M_PLAN\\')):
        return ''
    return re.sub(r'[\w.+-]+@[\w.-]+', '<REDACTED>', text)


def sanitize(manifest: dict[str, Any], catalog: dict[str, Any], project: str,
             legacy: dict[str, Any] | None = None) -> tuple[dict[str, Any], dict[str, Any]]:
    metadata = {key: manifest.get('metadata', {}).get(key) for key in
                ('dbt_schema_version', 'dbt_version', 'generated_at')}
    output: dict[str, Any] = {'metadata': metadata, 'nodes': {}, 'sources': {},
                              'exposures': {}, 'macros': {}, 'docs': {},
                              'parent_map': {}, 'child_map': {}, 'disabled': {}}
    safe_catalog: dict[str, Any] = {'metadata': {key: catalog.get('metadata', {}).get(key)
        for key in ('dbt_schema_version', 'dbt_version', 'generated_at')},
        'nodes': {}, 'sources': {}, 'errors': None}
    for section in ('nodes', 'sources', 'exposures'):
        combined = {**(legacy or {}).get(section, {}), **manifest.get(section, {})}
        for key, item in combined.items():
            if not item.get('config', {}).get('enabled', True):
                continue
            node = {field: item[field] for field in
                    ('unique_id', 'name', 'resource_type', 'alias', 'schema', 'package_name',
                     'version', 'latest_version', 'source_name', 'identifier', 'tags', 'type',
                     'maturity', 'label') if field in item}
            node['database'] = '<PROJECT_ID>'
            node['description'] = clean_text(item.get('description'), project)
            node['config'] = {field: item.get('config', {}).get(field) for field in
                              ('enabled', 'materialized', 'tags')}
            node['depends_on'] = {'nodes': item.get('depends_on', {}).get('nodes', [])}
            node['columns'] = {name: {'name': name,
                'data_type': col.get('data_type'),
                'description': clean_text(col.get('description'), project)}
                for name, col in item.get('columns', {}).items()}
            output[section][key] = node
    for section in ('nodes', 'sources'):
        for key, table in catalog.get(section, {}).items():
            if key not in output[section]:
                raise ValueError(f'catalog node missing from sanitized manifest: {key}')
            meta = table.get('metadata', {})
            safe_catalog[section][key] = {
                'unique_id': key,
                'metadata': {'type': meta.get('type'), 'schema': meta.get('schema'),
                             'name': meta.get('name'), 'database': '<PROJECT_ID>',
                             'comment': clean_text(meta.get('comment'), project)},
                'columns': {name: {'name': col.get('name', name), 'type': col.get('type'),
                    'index': col.get('index'), 'comment': clean_text(col.get('comment'), project)}
                    for name, col in table.get('columns', {}).items()},
            }
            for name, col in safe_catalog[section][key]['columns'].items():
                output[section][key]['columns'].setdefault(name, {'name': name,
                    'data_type': col.get('type'), 'description': col.get('comment') or ''})
    if not safe_catalog['nodes'] or not any(
        'fulfilled_sales_proxy' in table['columns'] for table in safe_catalog['nodes'].values()
    ):
        raise ValueError('empty catalog or required warehouse column absent')
    all_items = {**output['nodes'], **output['sources'], **output['exposures']}
    for key, item in all_items.items():
        parents = [parent for parent in item['depends_on']['nodes'] if parent in all_items]
        item['depends_on']['nodes'] = parents
        output['parent_map'][key] = parents
        for parent in parents:
            output['child_map'].setdefault(parent, []).append(key)
    return output, safe_catalog


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--manifest', type=Path, required=True)
    parser.add_argument('--catalog', type=Path, required=True)
    parser.add_argument('--legacy-manifest', type=Path)
    parser.add_argument('--output-dir', type=Path, required=True)
    parser.add_argument('--project', required=True)
    args = parser.parse_args()
    manifest, catalog = sanitize(json.loads(args.manifest.read_text(encoding='utf-8')),
        json.loads(args.catalog.read_text(encoding='utf-8')), args.project,
        json.loads(args.legacy_manifest.read_text(encoding='utf-8')) if args.legacy_manifest else None)
    args.output_dir.mkdir(parents=True, exist_ok=True)
    for name, data in [('manifest.json', manifest), ('catalog.json', catalog)]:
        (args.output_dir / name).write_bytes((json.dumps(data, indent=2) + '\n').encode('utf-8'))
    print(f"SANITIZED_CATALOG_PASS {len(catalog['nodes'])} nodes, {len(catalog['sources'])} sources")


if __name__ == '__main__':
    main()
