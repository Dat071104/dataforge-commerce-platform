"""Check the M3 registry against real manifest/catalog columns without weakening legacy gates."""
from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any

import sqlglot
import yaml

FIELDS = {'classification', 'pii_type', 'purpose', 'retention_days'}


def coverage(manifest: dict[str, Any], catalog: dict[str, Any], registry: dict[str, Any],
             require_dbt_meta: bool = False) -> dict[str, Any]:
    total = complete = 0
    missing = []
    nodes = 0
    for section in ('nodes', 'sources'):
        for key, node in manifest.get(section, {}).items():
            if node.get('schema') != 'm3_dev' or (
                section == 'sources' and node.get('source_name') not in ('commerce_raw', 'm3_consumer')
            ) or (section == 'nodes' and node['resource_type'] not in ('model', 'snapshot')):
                continue
            columns = catalog.get(section, {}).get(key, {}).get('columns', {})
            if not columns and node.get('config', {}).get('materialized') == 'ephemeral':
                query = sqlglot.parse_one(node['compiled_code'], read='bigquery')
                names = getattr(query, 'named_selects', None)
                if not names:
                    raise ValueError(f'ephemeral output columns unavailable: {key}')
                columns = dict.fromkeys(names)
            if not columns:
                raise ValueError(f'no verified columns for {key}')
            nodes += 1
            for name in columns:
                total += 1
                meta = registry.get('nodes', {}).get(key, {}).get('columns', {}).get(name, {})
                valid = (FIELDS <= set(meta) and meta['classification'] in
                         {'public', 'internal', 'confidential', 'restricted'}
                         and meta['retention_days'] == 30 and bool(meta['purpose']))
                if require_dbt_meta:
                    col = node.get('columns', {}).get(name, {})
                    declared = col.get('config', {}).get('meta') or col.get('meta', {})
                    valid = valid and all(declared.get(field) == meta.get(field) for field in FIELDS)
                if valid:
                    complete += 1
                else:
                    missing.append(f'{key}.{name}')
    if missing:
        raise ValueError(f'classification missing/drift: {missing}')
    return {'status': 'PASS', 'nodes': nodes, 'columns': total, 'complete': complete,
            'dbt_meta_checked': require_dbt_meta,
            'enforcement': 'Metadata coverage only; not an IAM or masking-access proof.'}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--manifest', type=Path, required=True)
    parser.add_argument('--catalog', type=Path, required=True)
    parser.add_argument('--registry', type=Path, default=Path('governance/m3/classification.yml'))
    parser.add_argument('--require-dbt-meta', action='store_true')
    parser.add_argument('--output', type=Path)
    args = parser.parse_args()
    result = coverage(json.loads(args.manifest.read_text(encoding='utf-8')),
        json.loads(args.catalog.read_text(encoding='utf-8')),
        yaml.safe_load(args.registry.read_text(encoding='utf-8')), args.require_dbt_meta)
    if args.output:
        args.output.write_text(json.dumps(result, indent=2) + '\n', encoding='utf-8')
    print(json.dumps(result))


if __name__ == '__main__':
    main()
