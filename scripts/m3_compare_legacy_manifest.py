"""Compare legacy relation identities across an SQL-only dbt relocation."""
from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any


def compare(before: dict[str, Any], after: dict[str, Any]) -> dict[str, Any]:
    old = before['nodes']
    new = after['nodes']
    if set(old) != set(new):
        raise ValueError('enabled legacy node identifiers changed')
    moved = 0
    for key, node in old.items():
        current = new[key]
        for field in ('resource_type', 'name', 'database', 'schema', 'alias', 'tags',
                      'version', 'latest_version'):
            if node.get(field) != current.get(field):
                raise ValueError(f'{key}: {field} changed')
        if node.get('depends_on', {}).get('nodes') != current.get('depends_on', {}).get('nodes'):
            raise ValueError(f'{key}: dependency identities changed')
        if node.get('config', {}) != current.get('config', {}):
            raise ValueError(f'{key}: effective model/test configuration changed')
        if node['resource_type'] == 'model' and '_week' in node['name']:
            if node.get('raw_code') != current.get('raw_code'):
                raise ValueError(f'{key}: legacy SQL bytes changed')
            if not current['original_file_path'].replace('\\', '/').startswith('models/legacy/'):
                raise ValueError(f'{key}: missing legacy destination')
            if not str(current.get('deprecation_date') or '').startswith('2027-01-02'):
                raise ValueError(f'{key}: native deprecation_date missing')
            moved += 1
        elif node.get('original_file_path') != current.get('original_file_path'):
            raise ValueError(f'{key}: unrelated path changed')
    def source_contracts(document: dict[str, Any]) -> dict[str, Any]:
        return {key: {field: value for field, value in source.items() if field != 'created_at'}
                for key, source in document['sources'].items()}
    if source_contracts(before) != source_contracts(after):
        # created_at is the parser's wall-clock time, not source data or metadata.
        # Every other source field must remain byte-equivalent.
        raise ValueError('source definitions changed')
    return {'status': 'PASS', 'enabled_nodes': len(old), 'moved_models': moved,
            'relation_identity': 'unchanged', 'sql': 'unchanged',
            'native_deprecation_date': '2027-01-02',
            'scope': 'Manifest/config/SQL compatibility; runtime value comparison is separate.'}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--before', type=Path, required=True)
    parser.add_argument('--after', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    result = compare(json.loads(args.before.read_text(encoding='utf-8')),
                     json.loads(args.after.read_text(encoding='utf-8')))
    args.output.write_text(json.dumps(result, indent=2) + '\n', encoding='utf-8')
    print(json.dumps(result))


if __name__ == '__main__':
    main()
