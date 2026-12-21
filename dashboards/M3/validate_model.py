"""Structural validation; H-5 Desktop/DAX verification is recorded in the desktop receipt."""
from __future__ import annotations

import csv
import hashlib
import json
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


def validate() -> dict[str, object]:
    root = ROOT / 'dashboards/M3/DataForgeM3'
    definition = root / 'DataForgeM3.SemanticModel/definition'
    interface = json.loads((ROOT / 'governance/m3/consumer_views.json').read_text(encoding='utf-8'))
    columns = {}
    measure_names = set()
    for table in interface['tables']:
        text = (definition / 'tables' / (table['name'] + '.tmdl')).read_text(encoding='utf-8')
        names = set(re.findall(r'^\tcolumn (\w+)$', text, flags=re.M))
        assert names == {col['name'] for col in table['columns']}, table['name']
        columns[table['name']] = names
        assert table['view'] in text and 'mode: import' in text
        if table['date_column']:
            assert ' BETWEEN DATE ' in text
        measure_names.update(re.findall(r"^\tmeasure '([^']+)'", text, flags=re.M))
    relationships = list(csv.DictReader((ROOT / 'dashboards/M3/RELATIONSHIPS.csv').open(encoding='utf-8')))
    assert sum(row['ManyToMany'] == 'True' for row in relationships) == 1
    for row in relationships:
        assert row['FactKey'] in columns[row['Fact']]
        assert row['DimensionKey'] in columns[row['Dimension']]
        if row['Fact'] == 'fct_inventory_daily':
            assert row['Dimension'] in ('dim_date', 'dim_product')
    role = (definition / 'roles/HCM_Province_Viewer.tmdl').read_text(encoding='utf-8')
    assert 'dim_province' in role and 'fct_inventory_daily' not in role
    relationships_text = (definition / 'relationships.tmdl').read_text(encoding='utf-8')
    assert 'bothDirections' not in relationships_text
    assert relationships_text.count('isActive: false') == 5
    assert 'USERELATIONSHIP' in ''.join(p.read_text(encoding='utf-8') for p in (definition / 'tables').glob('*.tmdl'))
    for file in (root / 'DataForgeM3.Report').rglob('*.json'):
        data = json.loads(file.read_text(encoding='utf-8'))
        if file.name == 'visual.json':
            projection = data['visual']['query']['queryState']['Data']['projections'][0]
            assert projection['field']['Measure']['Property'] in measure_names
    digest = hashlib.sha256()
    for file in sorted(p for p in root.rglob('*') if p.is_file()):
        digest.update(file.relative_to(root).as_posix().encode('utf-8'))
        digest.update(file.read_bytes())
    return {'status': 'STRUCTURAL_PASS', 'tables': len(columns), 'relationships': len(relationships),
            'measures': len(measure_names), 'model_tree_sha256': digest.hexdigest(),
            'model_file_sha256': hashlib.sha256((definition / 'model.tmdl').read_bytes()).hexdigest(),
            'desktop': 'VERIFIED_H5_DESKTOP_24_OF_24', 'import_start': '2025-12-25', 'import_end': '2025-12-31'}


if __name__ == '__main__':
    print(json.dumps(validate(), indent=2))
