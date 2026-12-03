"""Replace exactly one pair of pinned dbt static-template payload markers."""
from __future__ import annotations

import argparse
import importlib
import json
from pathlib import Path
from typing import Any


def package(template: str, manifest: dict[str, Any], catalog: dict[str, Any]) -> str:
    for section in ('nodes', 'sources'):
        if not set(catalog[section]).issubset(manifest[section]):
            raise ValueError('manifest/catalog unique IDs do not match')
    if not catalog['nodes']:
        raise ValueError('catalog is empty')
    for marker, data in [('"MANIFEST.JSON INLINE DATA"', manifest),
                         ('"CATALOG.JSON INLINE DATA"', catalog)]:
        if template.count(marker) != 1:
            raise ValueError(f'expected exactly one template marker: {marker}')
        payload = json.dumps(data, ensure_ascii=True, separators=(',', ':')).replace('<', chr(92) + 'u003c')
        template = template.replace(marker, payload, 1)
    if 'fulfilled_sales_proxy' not in template:
        raise ValueError('required warehouse column missing from static page')
    return template


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--manifest', type=Path, required=True)
    parser.add_argument('--catalog', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    template_path = importlib.import_module('dbt.task.docs').DOCS_INDEX_FILE_PATH
    html = package(Path(template_path).read_text(encoding='utf-8'),
                   json.loads(args.manifest.read_text(encoding='utf-8')),
                   json.loads(args.catalog.read_text(encoding='utf-8')))
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_bytes(html.encode('utf-8'))
    print('STATIC_CATALOG_PACKAGE_PASS')


if __name__ == '__main__':
    main()
