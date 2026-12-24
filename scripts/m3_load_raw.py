"""Create isolated M3 cloud targets, upload verified inputs, and load raw BigQuery tables."""

from __future__ import annotations

import argparse
import hashlib
import importlib
import json
import re
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import yaml

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT / "src") not in sys.path:
    sys.path.insert(0, str(ROOT / "src"))
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from dataforge.generator_v2.schema import COMMERCE_TABLES, TABLE_COLUMNS  # noqa: E402
from scripts.m3_preflight import (  # noqa: E402
    M3_DATASET,
    M3_MAX_BYTES_BILLED,
    load_target_config,
    validate_destination_bucket,
    validate_destination_dataset,
)
from scripts.m3_verify_inputs import (  # noqa: E402
    EXPECTED_CANONICAL_MANIFEST_SHA256,
    VerifiedInputFile,
    VerifiedInputPlan,
    verify_input_directory,
)

CONTRACTS_DIR = ROOT / "contracts" / "commerce"
DEFAULT_EXPIRATION_DAYS = 30
DEFAULT_SOFT_DELETE_SECONDS = 7 * 86400
CREATION_RECORD = ROOT / 'codex/runs/M3/creation_record.json'


def _creation_identity(kind: str, resource: Any) -> dict[str, str]:
    if kind == 'bucket':
        return {'id': str(resource.id), 'created': resource.time_created.isoformat()}
    return {'id': str(resource.full_dataset_id), 'created': resource.created.isoformat()}


def _check_creation(kind: str, resource: Any, created: bool, path: Path) -> None:
    record = json.loads(path.read_text(encoding='utf-8')) if path.exists() else {}
    if not created and kind not in record:
        raise RawLoaderError(f'{kind} collision: missing batch creation record')
    identity = _creation_identity(kind, resource)
    if not created:
        if record.get(kind) != identity:
            raise RawLoaderError(f'{kind} collision: no matching batch creation record')
    else:
        if kind in record:
            raise RawLoaderError(f'{kind} identity already recorded; refuse replacement')
        record[kind] = identity
        path.parent.mkdir(parents=True, exist_ok=True)
        temporary = path.with_suffix('.tmp')
        temporary.write_text(json.dumps(record, indent=2), encoding='utf-8')
        temporary.replace(path)


def _assert_new_creation(kind: str, path: Path) -> None:
    record = json.loads(path.read_text(encoding='utf-8')) if path.exists() else {}
    if kind in record:
        raise RawLoaderError(f'{kind} disappeared after creation; refusing recreation')

_NUMERIC_PRECISION_SCALE: dict[tuple[str, str], tuple[int, int]] = {
    ("products", "base_price"): (18, 2),
    ("products", "unit_cogs"): (18, 2),
    ("order_items", "unit_price"): (18, 2),
    ("order_items", "discount_pct"): (8, 4),
    ("payments", "amount"): (18, 2),
    ("returns", "refund_amount"): (18, 2),
    ("promotions", "discount_pct"): (8, 4),
    ("weather_daily", "precipitation_mm"): (12, 3),
    ("weather_daily", "temp_max_c"): (8, 2),
}

_PHYSICAL_TO_BQ_TYPE: dict[str, str] = {
    "STRING": "STRING",
    "DATE": "DATE",
    "INT64": "INT64",
    "DECIMAL": "NUMERIC",
    "BOOLEAN": "BOOL",
    "TIMESTAMP": "TIMESTAMP",
}


class RawLoaderError(RuntimeError):
    """Raised when M3 raw upload, schema construction, or BigQuery load fails."""


@dataclass(frozen=True)
class ColumnSpec:
    name: str
    bq_type: str
    mode: str
    precision: int | None = None
    scale: int | None = None


def load_contract_column_specs(
    contracts_dir: Path = CONTRACTS_DIR,
) -> dict[str, tuple[ColumnSpec, ...]]:
    """Build explicit BigQuery column definitions from contracts/commerce/*.yaml."""
    specs: dict[str, tuple[ColumnSpec, ...]] = {}
    for table in COMMERCE_TABLES:
        path = contracts_dir / f"{table}.yaml"
        if not path.is_file():
            raise RawLoaderError(f"missing contract file: {path}")
        doc = yaml.safe_load(path.read_text(encoding="utf-8"))
        if not isinstance(doc, dict) or not isinstance(doc.get("schema"), list):
            raise RawLoaderError(f"invalid contract schema in {path.name}")
        table_block = next(
            (item for item in doc["schema"] if isinstance(item, dict) and item.get("name") == table),
            None,
        )
        if not isinstance(table_block, dict) or not isinstance(table_block.get("properties"), list):
            raise RawLoaderError(f"missing table properties for {table}")
        columns: list[ColumnSpec] = []
        for prop in table_block["properties"]:
            if not isinstance(prop, dict):
                raise RawLoaderError(f"invalid property entry in {path.name}")
            col_name = str(prop["name"])
            phys = str(prop["physicalType"]).upper()
            if phys not in _PHYSICAL_TO_BQ_TYPE:
                raise RawLoaderError(f"unsupported physicalType '{phys}' for {table}.{col_name}")
            bq_type = _PHYSICAL_TO_BQ_TYPE[phys]
            mode = "REQUIRED" if bool(prop.get("required", False)) else "NULLABLE"
            precision, scale = _NUMERIC_PRECISION_SCALE.get((table, col_name), (None, None))
            columns.append(
                ColumnSpec(
                    name=col_name,
                    bq_type=bq_type,
                    mode=mode,
                    precision=precision,
                    scale=scale,
                )
            )
        expected_cols = TABLE_COLUMNS[table]
        actual_cols = tuple(col.name for col in columns)
        if actual_cols != expected_cols:
            raise RawLoaderError(
                f"contract columns for {table} {actual_cols} != schema.py {expected_cols}"
            )
        specs[table] = tuple(columns)
    return specs


def to_bigquery_schema(columns: tuple[ColumnSpec, ...]) -> list[Any]:
    """Convert ColumnSpec tuple into google.cloud.bigquery.SchemaField list."""
    from google.cloud import bigquery

    fields: list[Any] = []
    for col in columns:
        if col.bq_type == "NUMERIC" and col.precision is not None and col.scale is not None:
            fields.append(
                bigquery.SchemaField(
                    col.name,
                    col.bq_type,
                    mode=col.mode,
                    precision=col.precision,
                    scale=col.scale,
                )
            )
        else:
            fields.append(bigquery.SchemaField(col.name, col.bq_type, mode=col.mode))
    return fields


def _load_isolated_credentials(project_id: str) -> Any:
    from dataforge.cloud.google_cloud import GoogleCloudBackend

    return GoogleCloudBackend._load_isolated_adc(project_id)


def _approved_labels(expiration_date: str) -> dict[str, str]:
    return {
        "project": "dataforge",
        "phase": "m3",
        "managed_by": "dataforge",
        "data_classification": "synthetic",
        "ttl": expiration_date,
    }


def schema_identity(fields: list[Any]) -> list[Any]:
    """Compare exact schemas after BigQuery's documented type/number serialization."""
    def normalize(value: Any) -> Any:
        if isinstance(value, list):
            return [normalize(item) for item in value]
        if isinstance(value, dict):
            result = {key: normalize(item) for key, item in value.items()}
            aliases = {'INT64': 'INTEGER', 'BOOL': 'BOOLEAN', 'FLOAT64': 'FLOAT'}
            if 'type' in result:
                result['type'] = aliases.get(result['type'], result['type'])
            for key in ('precision', 'scale', 'maxLength'):
                if key in result:
                    result[key] = int(result[key])
            return result
        return value
    return [normalize(f.to_api_repr()) if hasattr(f, 'to_api_repr') else f for f in fields]


def ensure_m3_bucket(
    storage_client: Any,
    *,
    bucket_name: str,
    target_bronze_bucket: str,
    region: str,
    labels: dict[str, str],
    creation_record: Path = CREATION_RECORD,
) -> dict[str, Any]:
    """Create the isolated M3 GCS bucket if absent, or verify matching existing config."""
    from google.api_core.exceptions import NotFound

    validate_destination_bucket(bucket_name, target_bronze_bucket)
    bucket_ref = storage_client.bucket(bucket_name)
    try:
        bucket = storage_client.get_bucket(bucket_name)
        created = False
    except NotFound:
        _assert_new_creation('bucket', creation_record)
        bucket = bucket_ref
        bucket.storage_class = "STANDARD"
        bucket.iam_configuration.uniform_bucket_level_access_enabled = True
        bucket.iam_configuration.public_access_prevention = "enforced"
        bucket.labels = dict(labels)
        bucket.lifecycle_rules = [
            {"action": {"type": "Delete"}, "condition": {"age": DEFAULT_EXPIRATION_DAYS}}
        ]
        bucket.versioning_enabled = False
        bucket.soft_delete_policy.retention_duration_seconds = DEFAULT_SOFT_DELETE_SECONDS
        bucket = storage_client.create_bucket(bucket, location=region)
        created = True

    _check_creation('bucket', bucket, created, creation_record)
    if (dict(bucket.labels or {}) != labels or bucket.storage_class != 'STANDARD'
            or bucket.versioning_enabled
            or int(bucket.soft_delete_policy.retention_duration_seconds or 0) != DEFAULT_SOFT_DELETE_SECONDS
            or list(bucket.lifecycle_rules or []) != [
                {'action': {'type': 'Delete'}, 'condition': {'age': DEFAULT_EXPIRATION_DAYS}}
            ]):
        raise RawLoaderError('bucket configuration drift')
    if str(bucket.location or "").upper() != region.upper():
        raise RawLoaderError(f"bucket {bucket_name} location {bucket.location} != {region}")
    if not bucket.iam_configuration.uniform_bucket_level_access_enabled:
        raise RawLoaderError(f"bucket {bucket_name} does not enforce uniform bucket-level access")
    if bucket.iam_configuration.public_access_prevention != "enforced":
        raise RawLoaderError(f"bucket {bucket_name} does not enforce public access prevention")
    return {
        "bucket_name": bucket_name,
        "created": created,
        "location": str(bucket.location),
        "storage_class": str(bucket.storage_class),
        "uniform_bucket_level_access": bool(bucket.iam_configuration.uniform_bucket_level_access_enabled),
        "public_access_prevention": str(bucket.iam_configuration.public_access_prevention),
        "soft_delete_retention_seconds": int(
            bucket.soft_delete_policy.retention_duration_seconds or 0
        ),
        "lifecycle_rules": list(bucket.lifecycle_rules or []),
        "labels": dict(bucket.labels or {}),
    }


def ensure_m3_dataset(
    bq_client: Any,
    *,
    project_id: str,
    dataset_id: str,
    region: str,
    labels: dict[str, str],
    creation_record: Path = CREATION_RECORD,
) -> dict[str, Any]:
    """Create the isolated m3_dev BigQuery dataset if absent, or verify existing metadata."""
    from google.api_core.exceptions import NotFound
    from google.cloud import bigquery

    validate_destination_dataset(dataset_id)
    full_id = f"{project_id}.{dataset_id}"
    try:
        dataset = bq_client.get_dataset(full_id)
        created = False
    except NotFound:
        _assert_new_creation('dataset', creation_record)
        dataset = bigquery.Dataset(full_id)
        dataset.location = region
        dataset.default_table_expiration_ms = DEFAULT_EXPIRATION_DAYS * 86400 * 1000
        dataset.labels = dict(labels)
        dataset = bq_client.create_dataset(dataset)
        created = True

    _check_creation('dataset', dataset, created, creation_record)
    if (dict(dataset.labels or {}) != labels
            or dataset.default_table_expiration_ms != DEFAULT_EXPIRATION_DAYS * 86400 * 1000):
        raise RawLoaderError('dataset configuration drift')
    if str(dataset.location or "") != region:
        raise RawLoaderError(f"dataset {dataset_id} location {dataset.location} != {region}")
    existing_labels = dict(dataset.labels or {})
    if existing_labels.get("phase") != "m3" or existing_labels.get("managed_by") != "dataforge":
        raise RawLoaderError(
            f"dataset {dataset_id} exists with unexpected ownership labels: {existing_labels}"
        )
    return {
        "dataset_id": dataset_id,
        "created": created,
        "location": str(dataset.location),
        "default_table_expiration_ms": int(dataset.default_table_expiration_ms or 0),
        "labels": existing_labels,
    }


def _verify_existing_noop(
    existing: Any,
    *,
    object_path: str,
    expected_bytes: int,
    expected_sha256: str,
) -> dict[str, Any]:
    existing_size = int(existing.size or -1)
    existing_sha = (existing.metadata or {}).get("sha256")
    if existing_size != expected_bytes or existing_sha != expected_sha256:
        raise RawLoaderError(
            f"create-only mismatch for {object_path}: "
            f"size={existing_size}/{expected_bytes}, sha={existing_sha}/{expected_sha256}"
        )
    return {
        "object_path": object_path,
        "action": "NOOP",
        "bytes": existing_size,
        "generation": int(existing.generation or 0),
        "sha256": expected_sha256,
    }


def upload_file_create_only(
    storage_client: Any,
    *,
    bucket_name: str,
    local_path: Path,
    object_path: str,
    expected_bytes: int,
    expected_sha256: str,
    metadata: dict[str, str] | None = None,
) -> dict[str, Any]:
    """Upload one file using if_generation_match=0; identical existing bytes are NOOP."""
    from google.api_core.exceptions import PreconditionFailed

    bucket = storage_client.bucket(bucket_name)
    existing = bucket.get_blob(object_path)
    if existing is not None:
        return _verify_existing_noop(
            existing,
            object_path=object_path,
            expected_bytes=expected_bytes,
            expected_sha256=expected_sha256,
        )

    blob = bucket.blob(object_path)
    blob.metadata = {
        "sha256": expected_sha256,
        "data_classification": "synthetic",
        **(metadata or {}),
    }
    try:
        blob.upload_from_filename(
            str(local_path),
            content_type="text/csv" if local_path.suffix == ".csv" else "application/json",
            if_generation_match=0,
            timeout=300,
        )
        return {
            "object_path": object_path,
            "action": "UPLOADED",
            "bytes": int(blob.size or expected_bytes),
            "generation": int(blob.generation or 0),
            "sha256": expected_sha256,
        }
    except PreconditionFailed:
        reloaded = bucket.get_blob(object_path)
        if reloaded is None:
            raise RawLoaderError(f"object {object_path} returned 412 but is missing on reload")
        return _verify_existing_noop(
            reloaded,
            object_path=object_path,
            expected_bytes=expected_bytes,
            expected_sha256=expected_sha256,
        )


def prove_unchanged_content(client: Any, table_id: str, job: Any) -> dict[str, Any]:
    """Bounded duplicate-sensitive time-travel control, authorized for M3 resume."""
    from google.cloud import bigquery

    ended = job.ended
    if not ended or datetime.now(timezone.utc) - ended > timedelta(days=7):
        raise RawLoaderError('time-travel content proof unavailable outside seven-day window')
    stamp = ended.isoformat()
    project, dataset, table = table_id.split('.')
    if dataset != M3_DATASET or not all(re.fullmatch(r'[\w-]+', x) for x in (project, dataset, table)):
        raise RawLoaderError('invalid content-proof destination')
    sql = f"""
      SELECT COUNT(*) AS n,
        SUM(CAST(FARM_FINGERPRINT(TO_JSON_STRING(t)) AS NUMERIC)) AS hash_sum,
        BIT_XOR(FARM_FINGERPRINT(TO_JSON_STRING(t))) AS hash_xor
      FROM `{table_id}` AS t
    """
    historical_sql = f"""
      SELECT COUNT(*) AS n,
        SUM(CAST(FARM_FINGERPRINT(TO_JSON_STRING(t)) AS NUMERIC)) AS hash_sum,
        BIT_XOR(FARM_FINGERPRINT(TO_JSON_STRING(t))) AS hash_xor
      FROM `{table_id}` AS t FOR SYSTEM_TIME AS OF TIMESTAMP('{stamp}')
    """
    config = bigquery.QueryJobConfig(maximum_bytes_billed=10 * 1024**3,
                                    labels={'phase': 'm3', 'purpose': 'resume-proof'})
    for statement in (sql, historical_sql):
        estimate = client.query(statement, job_config=bigquery.QueryJobConfig(
            dry_run=True, use_query_cache=False, maximum_bytes_billed=10 * 1024**3))
        if int(estimate.total_bytes_processed or 0) > 10 * 1024**3:
            raise RawLoaderError('content proof exceeds bounded query allowance')
    query = client.query(sql, job_config=config)
    rows = [dict(row.items()) for row in query.result(timeout=300)]
    historical = client.query(historical_sql, job_config=config)
    rows += [dict(row.items()) for row in historical.result(timeout=300)]
    if len(rows) != 2 or any(rows[0][key] != rows[1][key] for key in ('n', 'hash_sum', 'hash_xor')):
        raise RawLoaderError('time-travel content mismatch (count/sum/xor)')
    audit_sql = f"""
    SELECT COUNT(*) AS n FROM `{project}.region-us-central1.INFORMATION_SCHEMA.JOBS_BY_PROJECT`
    WHERE creation_time > TIMESTAMP('{stamp}') AND job_id != '{job.job_id}'
      AND destination_table.project_id = '{project}'
      AND destination_table.dataset_id = '{dataset}' AND destination_table.table_id = '{table}'
      AND (job_type IN ('LOAD', 'COPY') OR statement_type IN
        ('INSERT', 'UPDATE', 'DELETE', 'MERGE', 'TRUNCATE_TABLE', 'CREATE_TABLE_AS_SELECT'))
    """
    audit = client.query(audit_sql, job_config=config)
    audit_rows = list(audit.result(timeout=120))
    if int(audit_rows[0]['n']):
        raise RawLoaderError('write job after original load')
    return {'status': 'PASS', 'table': table, 'as_of': stamp,
            'rows': rows[0]['n'], 'hash_sum': str(rows[0]['hash_sum']),
            'hash_xor': rows[0]['hash_xor'], 'later_write_jobs': 0,
            'job_ids': [query.job_id, historical.job_id, audit.job_id],
            'bytes_billed': sum(int(q.total_bytes_billed or 0) for q in (query, historical, audit))}


def load_gcs_csvs_to_bigquery(
    bq_client: Any,
    *,
    project_id: str,
    dataset_id: str,
    table_name: str,
    gcs_uris: list[str],
    schema: list[Any],
    expected_rows: int,
    labels: dict[str, str],
    expiration_days: int = DEFAULT_EXPIRATION_DAYS,
    initial_load: dict[str, Any] | None = None,
    manifest_sha: str | None = None,
) -> dict[str, Any]:
    """Load CSV URIs into BigQuery with WRITE_EMPTY or checked NOOP; never blind append."""
    from google.api_core.exceptions import Conflict, NotFound
    from google.cloud import bigquery

    validate_destination_dataset(dataset_id)
    table_id = f"{project_id}.{dataset_id}.{table_name}"
    try:
        existing = bq_client.get_table(table_id)
    except NotFound:
        existing = None
    if existing is not None:
        actual_rows = int(existing.num_rows or 0)
        if actual_rows == expected_rows:
            if not initial_load or not initial_load.get('job_id'):
                raise RawLoaderError('existing table missing immutable initial load provenance')
            if initial_load.get('manifest_sha256') != manifest_sha or not manifest_sha:
                raise RawLoaderError('existing table manifest mismatch')
            if schema_identity(list(existing.schema)) != schema_identity(schema):
                raise RawLoaderError('existing table schema mismatch')
            if (dict(existing.labels or {}) != labels or not existing.expires
                    or existing.expires.isoformat() != initial_load.get('expiration_utc')):
                raise RawLoaderError('existing table labels/expiry mismatch')
            original = bq_client.get_job(initial_load['job_id'], location='us-central1')
            if (original.state != 'DONE' or original.error_result or original.errors
                    or str(original.destination) != table_id
                    or sorted(original.source_uris or []) != sorted(gcs_uris)
                    or schema_identity(list(original.schema or [])) != schema_identity(schema)
                    or original.write_disposition != 'WRITE_EMPTY'
                    or original.output_rows != expected_rows):
                raise RawLoaderError('original load job does not match verified manifest inputs')
            patch_time = initial_load.get('metadata_patch_at_utc')
            permitted_modified = datetime.fromisoformat(patch_time) if patch_time else original.ended
            proof = None
            if not permitted_modified or not existing.modified or existing.modified > permitted_modified:
                proof = prove_unchanged_content(bq_client, table_id, original)
            return {
                "table": table_name,
                "action": "NOOP",
                "job_id": str(original.job_id),
                "rows_loaded": actual_rows,
                "expected_rows": expected_rows,
                "input_file_bytes": None,
                "expiration_utc": existing.expires.isoformat() if existing.expires else None,
                "loaded_at_utc": initial_load['loaded_at_utc'],
                "manifest_sha256": manifest_sha,
                "content_proof": proof,
                "metadata_patch_at_utc": patch_time,
            }
        raise RawLoaderError(
            f"existing table {table_id} has {actual_rows} rows != expected {expected_rows}; "
            "refusing blind append"
        )

    job_config = bigquery.LoadJobConfig(
        schema=schema,
        source_format=bigquery.SourceFormat.CSV,
        skip_leading_rows=1,
        field_delimiter=",",
        quote_character='"',
        null_marker="",
        allow_quoted_newlines=False,
        autodetect=False,
        write_disposition=bigquery.WriteDisposition.WRITE_EMPTY,
        labels=labels,
    )
    job = bq_client.load_table_from_uri(
        gcs_uris,
        table_id,
        job_config=job_config,
        job_id_prefix=f"m3_raw_{table_name}_",
    )
    try:
        job.result(timeout=900)
    except Conflict as exc:
        raise RawLoaderError(f"WRITE_EMPTY conflict loading {table_id}: {exc}") from exc

    loaded = bq_client.get_table(table_id)
    expires_at = datetime.now(timezone.utc) + timedelta(days=expiration_days)
    loaded.expires = expires_at
    loaded.labels = dict(labels)
    loaded = bq_client.update_table(loaded, ["expires", "labels"])
    metadata_patch_at = loaded.modified.isoformat()
    actual_rows = int(loaded.num_rows or 0)
    if actual_rows != expected_rows:
        raise RawLoaderError(
            f"loaded {table_id} has {actual_rows} rows != expected {expected_rows}"
        )
    return {
        "table": table_name,
        "action": "LOADED",
        "job_id": str(job.job_id),
        "rows_loaded": actual_rows,
        "expected_rows": expected_rows,
        "input_file_bytes": int(getattr(job, "input_file_bytes", 0) or 0),
        "expiration_utc": loaded.expires.isoformat() if loaded.expires else None,
        "loaded_at_utc": job.ended.isoformat(),
        "manifest_sha256": manifest_sha,
        "metadata_patch_at_utc": metadata_patch_at,
        "metadata_patch_request": 'tables.patch expires,labels',
        "metadata_patch_etag": loaded.etag,
    }


def run_preflight_smoke(
    *,
    storage_client: Any,
    bq_client: Any,
    project_id: str,
    bucket_name: str,
    dataset_id: str,
    labels: dict[str, str],
    specs: dict[str, tuple[ColumnSpec, ...]],
    work_dir: Path,
) -> dict[str, Any]:
    """Load tiny smoke fixtures into m3_dev.test_* verifying nulls, decimals, dates, expiry, NOOP."""
    from google.cloud import bigquery

    fixtures: dict[str, str] = {
        "customer_segments": (
            "customer_id,segment,valid_from,valid_to\n"
            'C0001,Regular,2022-01-08,""\n'
            "C0002,VIP,2022-01-01,2023-06-01\n"
        ),
        "order_items": (
            "order_item_id,order_id,product_id,quantity,unit_price,discount_pct\n"
            "I0001-1,O0001,P0001,2,125000.50,0.1250\n"
        ),
        "weather_daily": (
            "province_id,observation_date,precipitation_mm,temp_max_c,source\n"
            'HCM,2024-01-01,"","",synthetic\n'
            "HN,2024-01-01,12.345,28.50,synthetic\n"
        ),
        "order_changes": (
            "change_seq,order_id,op,status,is_deleted,updated_at,recorded_at\n"
            "1,O0001,I,processing,false,2024-01-10T09:00:00Z,2024-01-10T09:00:00Z\n"
            "2,O0001,D,cancelled,true,2024-01-11T10:00:00Z,2024-01-11T10:05:00Z\n"
        ),
    }

    work_dir.mkdir(parents=True, exist_ok=True)
    smoke_results: dict[str, Any] = {}
    for entity, csv_text in fixtures.items():
        local_csv = work_dir / f"smoke_{entity}.csv"
        local_csv.write_bytes(csv_text.encode("utf-8"))
        file_bytes = local_csv.stat().st_size
        file_sha = hashlib.sha256(local_csv.read_bytes()).hexdigest()
        obj_path = f"m3/smoke-test/{file_sha}/table={entity}/smoke.csv"
        first_up = upload_file_create_only(
            storage_client,
            bucket_name=bucket_name,
            local_path=local_csv,
            object_path=obj_path,
            expected_bytes=file_bytes,
            expected_sha256=file_sha,
        )
        second_up = upload_file_create_only(
            storage_client,
            bucket_name=bucket_name,
            local_path=local_csv,
            object_path=obj_path,
            expected_bytes=file_bytes,
            expected_sha256=file_sha,
        )
        if second_up["action"] != "NOOP":
            raise RawLoaderError(f"smoke GCS rerun was not NOOP for {entity}")

        expected_rows = len(csv_text.strip().splitlines()) - 1
        bq_table = f"test_smoke_{entity}"
        schema = to_bigquery_schema(specs[entity])
        uri = f"gs://{bucket_name}/{obj_path}"
        initial_file = work_dir / f'{entity}_initial_load.json'
        initial = json.loads(initial_file.read_text(encoding='utf-8')) if initial_file.exists() else None
        first_load = load_gcs_csvs_to_bigquery(
            bq_client,
            project_id=project_id,
            dataset_id=dataset_id,
            table_name=bq_table,
            gcs_uris=[uri],
            schema=schema,
            expected_rows=expected_rows,
            labels=labels,
            manifest_sha=file_sha,
            initial_load=initial,
        )
        if not initial_file.exists():
            initial_file.write_text(json.dumps(first_load, indent=2), encoding='utf-8')
        second_load = load_gcs_csvs_to_bigquery(
            bq_client,
            project_id=project_id,
            dataset_id=dataset_id,
            table_name=bq_table,
            gcs_uris=[uri],
            schema=schema,
            expected_rows=expected_rows,
            labels=labels,
            manifest_sha=file_sha,
            initial_load=first_load,
        )
        if second_load["action"] != "NOOP":
            raise RawLoaderError(f"smoke BQ rerun was not NOOP for {bq_table}")
        smoke_results[entity] = {
            "upload_first": first_up["action"],
            "upload_second": second_up["action"],
            "load_first": first_load["action"],
            "load_second": second_load["action"],
            "load_job_id": first_load["job_id"],
            "rows": first_load["rows_loaded"],
            "expiration_utc": first_load["expiration_utc"],
        }

    check_sql = f"""
        SELECT
            (SELECT COUNTIF(valid_to IS NULL) FROM `{project_id}.{dataset_id}.test_smoke_customer_segments`) AS open_segments,
            (SELECT CAST(unit_price AS STRING) FROM `{project_id}.{dataset_id}.test_smoke_order_items` LIMIT 1) AS sample_price,
            (SELECT CAST(discount_pct AS STRING) FROM `{project_id}.{dataset_id}.test_smoke_order_items` LIMIT 1) AS sample_discount,
            (SELECT COUNTIF(precipitation_mm IS NULL AND temp_max_c IS NULL) FROM `{project_id}.{dataset_id}.test_smoke_weather_daily`) AS null_weather_rows,
            (SELECT COUNTIF(is_deleted) FROM `{project_id}.{dataset_id}.test_smoke_order_changes`) AS deleted_changes
    """
    qjob = bq_client.query(
        check_sql,
        job_config=bigquery.QueryJobConfig(
            maximum_bytes_billed=M3_MAX_BYTES_BILLED,
            labels=labels,
        ),
    )
    rows = list(qjob.result(timeout=120))
    row = dict(rows[0].items())
    from decimal import Decimal

    if (
        row["open_segments"] != 1
        or Decimal(str(row["sample_price"])) != Decimal("125000.50")
        or Decimal(str(row["sample_discount"])) != Decimal("0.1250")
        or row["null_weather_rows"] != 1
        or row["deleted_changes"] != 1
    ):
        raise RawLoaderError(f"smoke verification query failed: {row}")

    return {
        "status": "PASS",
        "recorded_at_ict": datetime.now().astimezone().isoformat(timespec="seconds"),
        "tables": smoke_results,
        "verification": {
            "open_segments": int(row["open_segments"]),
            "sample_price": str(row["sample_price"]),
            "sample_discount": str(row["sample_discount"]),
            "null_weather_rows": int(row["null_weather_rows"]),
            "deleted_changes": int(row["deleted_changes"]),
            "query_job_id": str(qjob.job_id),
            "bytes_processed": int(qjob.total_bytes_processed or 0),
            "bytes_billed": int(qjob.total_bytes_billed or 0),
        },
    }


def _upload_all_parts(
    storage_client: Any,
    *,
    bucket_name: str,
    source_dir: Path,
    plan: VerifiedInputPlan,
    max_workers: int = 4,
) -> list[dict[str, Any]]:
    results: list[dict[str, Any]] = []

    def _one(item: VerifiedInputFile) -> dict[str, Any]:
        return upload_file_create_only(
            storage_client,
            bucket_name=bucket_name,
            local_path=source_dir / item.relative_path,
            object_path=item.gcs_object_path,
            expected_bytes=item.bytes,
            expected_sha256=item.sha256,
            metadata={
                "manifest_sha256": plan.manifest_sha256,
                "table": item.table,
                "dt": item.dt_partition,
            },
        )

    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        futures = {pool.submit(_one, item): item for item in plan.files}
        for future in as_completed(futures):
            results.append(future.result())
    results.sort(key=lambda r: str(r["object_path"]))
    return results


def _write_provenance_table(
    bq_client: Any,
    *,
    project_id: str,
    dataset_id: str,
    manifest_sha: str,
    gcs_prefix: str,
    load_results: dict[str, dict[str, Any]],
    plan: VerifiedInputPlan,
    labels: dict[str, str],
) -> dict[str, Any]:
    from google.api_core.exceptions import NotFound
    from google.cloud import bigquery

    table_id = f"{project_id}.{dataset_id}.raw__load_provenance"
    try:
        existing = bq_client.get_table(table_id)
    except NotFound:
        existing = None
    if existing is not None:
        records_existing = [dict(r.items()) for r in bq_client.list_rows(existing)]
        expected_names = {f'raw_{t}' for t in COMMERCE_TABLES}
        if (len(records_existing) != len(COMMERCE_TABLES)
                or {r['table_name'] for r in records_existing} != expected_names
                or not existing.expires or dict(existing.labels or {}) != labels):
            raise RawLoaderError('existing provenance metadata mismatch')
        for record in records_existing:
            table = record['table_name'][4:]
            if (record['manifest_sha256'] != manifest_sha or record['gcs_prefix'] != gcs_prefix
                    or record['load_job_id'] != load_results[table]['job_id']
                    or record['physical_rows'] != plan.tables[table]['physical_rows']):
                raise RawLoaderError('existing provenance differs from immutable initial load')
        return {'table': 'raw__load_provenance', 'action': 'NOOP',
                'rows': len(records_existing), 'expiration_utc': existing.expires.isoformat()}
    schema = [
        bigquery.SchemaField("table_name", "STRING", mode="REQUIRED"),
        bigquery.SchemaField("manifest_sha256", "STRING", mode="REQUIRED"),
        bigquery.SchemaField("gcs_prefix", "STRING", mode="REQUIRED"),
        bigquery.SchemaField("load_job_id", "STRING", mode="NULLABLE"),
        bigquery.SchemaField("physical_rows", "INT64", mode="REQUIRED"),
        bigquery.SchemaField("logical_rows", "INT64", mode="REQUIRED"),
        bigquery.SchemaField("duplicate_rows", "INT64", mode="REQUIRED"),
        bigquery.SchemaField("loaded_at_utc", "TIMESTAMP", mode="REQUIRED"),
    ]
    now_iso = datetime.now(timezone.utc).isoformat()
    records = [
        {
            "table_name": f"raw_{table}",
            "manifest_sha256": manifest_sha,
            "gcs_prefix": gcs_prefix,
            "load_job_id": load_results[table]["job_id"],
            "physical_rows": plan.tables[table]["physical_rows"],
            "logical_rows": plan.tables[table]["logical_rows"],
            "duplicate_rows": plan.tables[table]["duplicate_rows"],
            "loaded_at_utc": load_results[table].get('loaded_at_utc', now_iso),
        }
        for table in COMMERCE_TABLES
    ]
    job_config = bigquery.LoadJobConfig(
        schema=schema,
        write_disposition=bigquery.WriteDisposition.WRITE_EMPTY,
        labels=labels,
    )
    job = bq_client.load_table_from_json(records, table_id, job_config=job_config)
    job.result(timeout=120)
    tbl = bq_client.get_table(table_id)
    tbl.expires = datetime.now(timezone.utc) + timedelta(days=DEFAULT_EXPIRATION_DAYS)
    tbl.labels = dict(labels)
    bq_client.update_table(tbl, ["expires", "labels"])
    return {"table": "raw__load_provenance", "rows": len(records), "job_id": str(job.job_id)}


def run_execute(
    *,
    source_dir: Path,
    approved_file: Path,
    smoke_only: bool,
    private_receipt_dir: Path,
) -> dict[str, Any]:
    """Execute verified create-only upload and BigQuery load inside approved M3 targets."""
    from google.cloud import bigquery

    storage_mod: Any = importlib.import_module("google.cloud.storage")
    approved = json.loads(approved_file.read_text(encoding="utf-8"))
    target_cfg = load_target_config()
    project_id = str(target_cfg["project_id"])
    region = str(target_cfg["region"])
    bronze_bucket = str(target_cfg["bucket"])

    if approved["target"]["project_id"] != project_id or approved["target"]["region"] != region:
        raise RawLoaderError("approved_resources.json does not match docs/cloud/target.json")

    bucket_name = str(approved["resources"]["gcs_bucket"]["bucket_name"])
    dataset_id = str(approved["resources"]["bigquery_dataset"]["dataset_id"])
    expiration_date = str(approved["expiration_deadline_date"])
    labels = _approved_labels(expiration_date)
    specs = load_contract_column_specs()

    credentials = _load_isolated_credentials(project_id)
    storage_client = storage_mod.Client(project=project_id, credentials=credentials)
    bq_client = bigquery.Client(project=project_id, credentials=credentials)

    started = time.perf_counter()
    bucket_info = ensure_m3_bucket(
        storage_client,
        bucket_name=bucket_name,
        target_bronze_bucket=bronze_bucket,
        region=region,
        labels=labels,
    )
    dataset_info = ensure_m3_dataset(
        bq_client,
        project_id=project_id,
        dataset_id=dataset_id,
        region=region,
        labels=labels,
    )

    initial_path = private_receipt_dir / 'raw_load_full.json'
    smoke_receipt = (json.loads((private_receipt_dir / 'smoke_receipt.json').read_text(encoding='utf-8'))
                     if initial_path.exists() and not smoke_only else run_preflight_smoke(
        storage_client=storage_client,
        bq_client=bq_client,
        project_id=project_id,
        bucket_name=bucket_name,
        dataset_id=dataset_id,
        labels=labels,
        specs=specs,
        work_dir=private_receipt_dir / "smoke_tmp",
    ))
    private_receipt_dir.mkdir(parents=True, exist_ok=True)
    (private_receipt_dir / "smoke_receipt.json").write_text(
        json.dumps(smoke_receipt, indent=2) + "\n", encoding="utf-8"
    )
    if smoke_only:
        return {"status": "SMOKE_PASS", "bucket": bucket_info, "dataset": dataset_info, "smoke": smoke_receipt}

    plan = verify_input_directory(
        source_dir, expected_manifest_sha256=EXPECTED_CANONICAL_MANIFEST_SHA256
    )
    upload_results = _upload_all_parts(
        storage_client,
        bucket_name=bucket_name,
        source_dir=source_dir,
        plan=plan,
        max_workers=4,
    )
    transfer_manifest_path = private_receipt_dir / "_TRANSFER_MANIFEST.json"
    canonical_objects = [
        {
            "object_path": r["object_path"],
            "bytes": r["bytes"],
            "generation": r["generation"],
            "sha256": r["sha256"],
        }
        for r in upload_results
    ]
    transfer_payload = {
        "manifest_sha256": plan.manifest_sha256,
        "total_files": plan.total_files,
        "total_data_bytes": plan.total_data_bytes,
        "total_physical_rows": plan.total_physical_rows,
        "total_logical_rows": plan.total_logical_rows,
        "objects": canonical_objects,
    }
    transfer_manifest_path.write_text(
        json.dumps(transfer_payload, indent=2) + "\n", encoding="utf-8"
    )
    transfer_raw = transfer_manifest_path.read_bytes()
    transfer_sha = hashlib.sha256(transfer_raw).hexdigest()

    prefix_base = f"m3/large-seed42/{plan.manifest_sha256}"
    manifest_up = upload_file_create_only(
        storage_client,
        bucket_name=bucket_name,
        local_path=source_dir / "_MANIFEST.json",
        object_path=f"{prefix_base}/_MANIFEST.json",
        expected_bytes=plan.manifest_file_bytes,
        expected_sha256=plan.manifest_file_sha256,
        metadata={"manifest_sha256": plan.manifest_sha256},
    )
    transfer_up = upload_file_create_only(
        storage_client,
        bucket_name=bucket_name,
        local_path=transfer_manifest_path,
        object_path=f"{prefix_base}/_TRANSFER_MANIFEST.json",
        expected_bytes=len(transfer_raw),
        expected_sha256=transfer_sha,
        metadata={"manifest_sha256": plan.manifest_sha256},
    )

    uris_by_table: dict[str, list[str]] = {table: [] for table in COMMERCE_TABLES}
    for item in plan.files:
        uris_by_table[item.table].append(f"gs://{bucket_name}/{item.gcs_object_path}")

    load_results: dict[str, dict[str, Any]] = {}
    initial_path = private_receipt_dir / 'raw_load_full.json'
    initial_receipt = json.loads(initial_path.read_text(encoding='utf-8')) if initial_path.exists() else {}
    for table in COMMERCE_TABLES:
        checkpoint_path = private_receipt_dir / f'initial_raw_{table}.json'
        original_table = initial_receipt.get('tables', {}).get(table, {})
        if checkpoint_path.exists():
            original_table = json.loads(checkpoint_path.read_text(encoding='utf-8'))
        load_results[table] = load_gcs_csvs_to_bigquery(
            bq_client,
            project_id=project_id,
            dataset_id=dataset_id,
            table_name=f"raw_{table}",
            gcs_uris=uris_by_table[table],
            schema=to_bigquery_schema(specs[table]),
            expected_rows=plan.tables[table]["physical_rows"],
            labels=labels,
            initial_load={**original_table,
                          'manifest_sha256': original_table.get('manifest_sha256', initial_receipt.get('manifest_sha256')),
                          'loaded_at_utc': original_table.get('loaded_at_utc', initial_receipt.get('recorded_at_ict'))},
            manifest_sha=plan.manifest_sha256,
        )
        if load_results[table]['action'] == 'LOADED' and not checkpoint_path.exists():
            checkpoint_path.write_text(json.dumps(load_results[table], indent=2), encoding='utf-8')

    prov_result = _write_provenance_table(
        bq_client,
        project_id=project_id,
        dataset_id=dataset_id,
        manifest_sha=plan.manifest_sha256,
        gcs_prefix=f"gs://{bucket_name}/{prefix_base}",
        load_results=load_results,
        plan=plan,
        labels=labels,
    )

    duration_seconds = round(time.perf_counter() - started, 3)
    full_receipt = {
        "status": "PASS",
        "recorded_at_ict": datetime.now().astimezone().isoformat(timespec="seconds"),
        "duration_seconds": duration_seconds,
        "manifest_sha256": plan.manifest_sha256,
        "total_files": plan.total_files,
        "total_data_bytes": plan.total_data_bytes,
        "total_physical_rows": plan.total_physical_rows,
        "total_logical_rows": plan.total_logical_rows,
        "bucket": bucket_info,
        "dataset": dataset_info,
        "manifest_upload": manifest_up,
        "transfer_manifest_upload": transfer_up,
        "uploaded_count": sum(1 for r in upload_results if r["action"] == "UPLOADED"),
        "noop_upload_count": sum(1 for r in upload_results if r["action"] == "NOOP"),
        "tables": {
            table: {
                **load_results[table],
                **plan.tables[table],
            }
            for table in COMMERCE_TABLES
        },
        "provenance_table": prov_result,
    }
    receipt_name = ('raw_load_full.json' if not initial_path.exists()
                    else 'raw_load_verify_' + datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S') + '.json')
    (private_receipt_dir / receipt_name).write_text(
        json.dumps(full_receipt, indent=2) + "\n", encoding="utf-8"
    )
    return full_receipt


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--source",
        type=Path,
        default=ROOT / ".local" / "m2" / "data" / "large-seed42",
    )
    parser.add_argument(
        "--approved-resources",
        type=Path,
        default=ROOT / "codex" / "runs" / "M3" / "approved_resources.json",
    )
    parser.add_argument(
        "--receipt-dir",
        type=Path,
        default=ROOT / "codex" / "runs" / "M3.1",
    )
    parser.add_argument("--smoke", action="store_true")
    parser.add_argument("--execute", action="store_true")
    args = parser.parse_args(argv)

    if not args.smoke and not args.execute:
        specs = load_contract_column_specs()
        print(
            "M3_RAW_LOADER_DRY_RUN="
            + json.dumps({"status": "READY", "tables": len(specs), "dataset": M3_DATASET})
        )
        return 0

    try:
        receipt = run_execute(
            source_dir=args.source,
            approved_file=args.approved_resources,
            smoke_only=args.smoke and not args.execute,
            private_receipt_dir=args.receipt_dir,
        )
    except Exception as exc:
        print(f"M3_RAW_LOADER_STATUS=FAIL reason={exc}", file=sys.stderr)
        return 1

    print(
        "M3_RAW_LOADER_STATUS="
        + json.dumps({"status": receipt["status"], "dataset": M3_DATASET}, sort_keys=True)
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
