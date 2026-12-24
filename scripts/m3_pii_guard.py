"""Fail closed on direct identity columns in the synthetic M3 consumer interface."""
from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path
from typing import Any

DIRECT_FIELDS = {'email', 'phone', 'full_name', 'national_id', 'cccd', 'salary', 'birth_date'}
ROOT = Path(__file__).resolve().parents[1]


def validate_interface(interface: dict[str, Any]) -> dict[str, Any]:
    count = 0
    for table in interface['tables']:
        if not table['view'].startswith('mart_bi_') or not table['view'].endswith('_v1'):
            raise ValueError('consumer relation must be a versioned safe-view name')
        if table.get('date_column') and not table.get('date_bounds'):
            raise ValueError('unbounded partitioned consumer import')
        for col in table['columns']:
            count += 1
            if col['name'].lower() in DIRECT_FIELDS:
                raise ValueError(f'direct identity field in consumer view: {col["name"]}')
            if col['name'].endswith('_id') and col['name'] != 'province_id':
                if col.get('transform') != 'sha256_synthetic_business_id':
                    raise ValueError('natural business identifier must be tokenized')
    return {'status': 'PASS', 'tables': len(interface['tables']), 'columns': count,
            'scope': 'Synthetic consumer projection; raw-access denial is NOT VERIFIED.'}


def create_views(interface: dict[str, Any], record_path: Path) -> dict[str, Any]:
    """Create only the fixed synthetic consumer interfaces inside m3_dev."""
    from google.api_core.exceptions import NotFound
    from google.cloud import bigquery
    sys.path.insert(0, str(ROOT))
    from scripts.m3_preflight import _assert_read_only_query, load_target_config
    validate_interface(interface)
    project = load_target_config()['project_id']
    client = bigquery.Client(project=project)
    allowed = {'dim_date', 'dim_province', 'dim_product', 'dim_customer', 'dim_promotion',
               'dim_junk_flags', 'bridge_order_promotion', 'fct_order_line', 'fct_payment',
               'fct_return', 'fct_order_fulfillment', 'fct_inventory_daily', 'fct_weather_daily',
               'mart_order_reconciliation', 'mart_sales_weather_daily'}
    record = json.loads(record_path.read_text(encoding='utf-8')) if record_path.exists() else {}
    prepared = []
    for table in interface['tables']:
        source, view = table['source'], table['view']
        if source not in allowed or view != 'mart_bi_' + source + '_v1':
            raise ValueError('unapproved consumer source/destination')
        destination = f'{project}.m3_dev.{view}'
        try:
            existing = client.get_table(destination)
        except NotFound:
            existing = None
        if existing is not None and record.get(view, {}).get('created') != existing.created.isoformat():
            raise ValueError('existing consumer view lacks matching batch creation provenance')
        fields = []
        for col in table['columns']:
            name = col['name']
            if not re.fullmatch(r'[a-zA-Z_][a-zA-Z0-9_]*', name):
                raise ValueError('invalid consumer column')
            expression = (f'TO_HEX(SHA256(CAST(`{name}` AS STRING)))'
                          if col['transform'] == 'sha256_synthetic_business_id' else f'`{name}`')
            fields.append(expression + f' AS `{name}`')
        sql = 'SELECT ' + ', '.join(fields) + f' FROM `{project}.m3_dev.{source}`'
        if table.get('date_column'):
            date = table['date_column']
            if not re.fullmatch(r'[a-z_]+', date):
                raise ValueError('invalid consumer date')
            if table['date_bounds'] not in (['2024-01-01', '2025-12-31'], ['2022-01-01', '2026-12-31']):
                raise ValueError('unapproved consumer date bounds')
            start, end = table['date_bounds']
            sql += f" WHERE `{date}` BETWEEN DATE '{start}' AND DATE '{end}'"
        _assert_read_only_query(view, sql)
        dry = client.query(sql, job_config=bigquery.QueryJobConfig(
            dry_run=True, use_query_cache=False, maximum_bytes_billed=50 * 1024**3))
        if int(dry.total_bytes_processed or 0) > 50 * 1024**3:
            raise ValueError('consumer projection exceeds cap')
        prepared.append((view, destination, sql))
    # Verify all destinations and reads before the first view write.
    for view, destination, sql in prepared:
        ddl = (f'CREATE OR REPLACE VIEW `{destination}` OPTIONS('
            "expiration_timestamp=TIMESTAMP('2027-01-02 00:00:00+00'),"
            "labels=[('project','dataforge'),('phase','m3'),('managed_by','dataforge'),"
            "('data_classification','synthetic'),('ttl','2027-01-02')]) AS " + sql)
        job = client.query(ddl, job_config=bigquery.QueryJobConfig(
            maximum_bytes_billed=50 * 1024**3, labels={'phase': 'm3', 'purpose': 'consumer-view'}))
        job.result(timeout=120)
        created = client.get_table(destination)
        record[view] = {'created': created.created.isoformat(), 'job_id': job.job_id,
                        'expires': created.expires.isoformat(), 'source': sql}
        record_path.parent.mkdir(parents=True, exist_ok=True)
        record_path.write_text(json.dumps(record, indent=2) + '\n', encoding='utf-8')
    return {'status': 'PASS', 'views': len(prepared), 'scope': 'Projection only; no IAM/authorized-view grants.'}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('interface', type=Path)
    parser.add_argument('--create-views', action='store_true')
    parser.add_argument('--creation-record', type=Path, default=ROOT / 'codex/runs/M3.4/consumer_view_creation.json')
    args = parser.parse_args()
    interface = json.loads(args.interface.read_text(encoding='utf-8'))
    result = (create_views(interface, args.creation_record) if args.create_views
              else validate_interface(interface))
    print(json.dumps(result))


if __name__ == '__main__':
    main()
