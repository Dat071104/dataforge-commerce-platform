"""Live M5 soak boundary adapters constrained strictly to isolated M5 destinations."""

from __future__ import annotations

import hashlib
import json
import os
import re
import subprocess
import sys
import time
from collections.abc import Callable
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any
from uuid import uuid4
from zoneinfo import ZoneInfo

from dataforge.cloud.adapters import StoredObject
from dataforge.dq.observability import CloudLoggingEventSink
from dataforge.dq.results import DQResult, make_result
from dataforge.generator_v2.calendar import allocate_monthly_counts
from dataforge.generator_v2.commerce import build_static_data, generate_month
from dataforge.generator_v2.daily import build_daily_operations
from dataforge.generator_v2.profiles import PROFILES
from dataforge.incremental import source as op_source
from dataforge.incremental.batch import extract_batch
from dataforge.incremental.bronze import upload_batch
from dataforge.soak.adapters import (
    GateCheckOutcome,
    SoakBoundaryError,
    WapCheckpointState,
    apply_wap_publication_or_noop,
    build_soak_log_payload,
    classify_gate_verdicts,
    emit_soak_structured_log,
    evaluate_pre_materialization_scalar,
    reconcile_typed_equality,
    validate_soak_bucket,
    validate_weather_cloud_run_job,
)
from dataforge.soak.platform import (
    SOAK_TIMEZONE,
    normalize_enum_text,
    validate_soak_dataset,
)
from dataforge.weather import CITY_LOCATIONS

MAX_BYTES_BILLED = 50 * 1024 * 1024 * 1024  # 50 GiB runaway query guard
QUERY_TIMEOUT_SECONDS = 900
WEATHER_SETTLING_DAYS = 7
WEATHER_PROVINCES: tuple[str, ...] = tuple(CITY_LOCATIONS)
COMMERCE_EXTRACT_PAGE_EVENTS = 10_000
COMMERCE_EXTRACT_MAX_BYTES = 64 * 1024 * 1024
COMMERCE_EXTRACT_MAX_SECONDS = 600.0

_ALLOWED_OBJECT_PREFIXES: tuple[str, ...] = ("bronze/", "manifests/", "quarantine/")
_VALID_TABLE_NAME_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,127}$")
_EXECUTION_NAME_RE = re.compile(
    r"^projects/[a-z0-9-]+/locations/[a-z0-9-]+/jobs/[a-z0-9-]+/executions/[A-Za-z0-9_-]+$"
)
_G7_LABELS = {"team": "dataforge", "project": "dataforge", "phase": "m5", "purpose": "soak"}


def _medium_order_net_amounts(order_item_rows: list[tuple[Any, ...]]) -> dict[str, Decimal]:
    """Derive seeded order amounts from the verified medium profile's actual line items."""
    totals: dict[str, Decimal] = {}
    for row in order_item_rows:
        if len(row) != 6:
            raise SoakBoundaryError("medium profile order_items row has an unexpected shape")
        _item_id, order_id, _product_id, quantity, unit_price, discount_pct = row
        discount = Decimal(str(discount_pct))
        if discount < 0 or discount >= 1:
            raise SoakBoundaryError("medium profile item discount is outside the source contract")
        net_amount = Decimal(str(quantity)) * Decimal(str(unit_price)) * (Decimal("1") - discount)
        key = str(order_id)
        totals[key] = totals.get(key, Decimal("0")) + net_amount
    return {order_id: amount.quantize(Decimal("0.01")) for order_id, amount in totals.items()}


def _canonical_json_bytes(value: Any) -> bytes:
    return json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        default=str,
    ).encode("utf-8")


def validate_soak_table_id(table_id: str, *, project_id: str) -> tuple[str, str, str]:
    """Fail closed unless table_id targets <project_id>.<m_soak_*>.<table>."""
    parts = table_id.strip().split(".")
    if len(parts) != 3:
        raise SoakBoundaryError(f"invalid BigQuery table_id {table_id!r}")
    proj, dataset, table_name = parts
    if proj != project_id:
        raise SoakBoundaryError(
            f"BigQuery project {proj!r} mismatches authorized M5 project {project_id!r}"
        )
    validate_soak_dataset(dataset)
    if not _VALID_TABLE_NAME_RE.fullmatch(table_name):
        raise SoakBoundaryError(f"invalid BigQuery table name {table_name!r}")
    return proj, dataset, table_name


def parse_soak_relation_name(relation_name: str, *, project_id: str) -> str:
    """Parse dbt-bigquery's quoted or unquoted project.dataset.table relation safely."""
    from google.cloud.bigquery.table import TableReference

    try:
        relation = TableReference.from_string(relation_name)
    except (TypeError, ValueError) as exc:
        raise SoakBoundaryError(f"invalid dbt BigQuery relation name: {relation_name!r}") from exc

    def unquote(component: str | None) -> str:
        if component is None:
            return ""
        cleaned = component.strip()
        if len(cleaned) >= 2 and cleaned[0] == cleaned[-1] and cleaned[0] in {"`", '"'}:
            quote = cleaned[0]
            cleaned = cleaned[1:-1]
            if quote == "`":
                cleaned = cleaned.replace("``", "`")
        return cleaned

    project = unquote(relation.project)
    dataset = unquote(relation.dataset_id)
    table = unquote(relation.table_id)
    canonical = f"{project}.{dataset}.{table}"
    return ".".join(validate_soak_table_id(canonical, project_id=project_id))


def validate_soak_object_name(object_name: str) -> str:
    """Allow create-only GCS writes strictly under bronze/, manifests/, or quarantine/."""
    cleaned = object_name.strip().lstrip("/")
    if not cleaned or ".." in cleaned.split("/"):
        raise SoakBoundaryError(f"invalid M5 object path: {object_name!r}")
    if not any(cleaned.startswith(prefix) for prefix in _ALLOWED_OBJECT_PREFIXES):
        raise SoakBoundaryError(
            f"refusing GCS write outside bronze/, manifests/, or quarantine/: {cleaned!r}"
        )
    return cleaned


def resolve_r_expiration(
    raw_value: str | None = None,
) -> datetime:
    """Resolve the absolute R table expiry timestamp from the required config value."""
    candidate = (raw_value if raw_value is not None else os.environ.get("DATAFORGE_SOAK_R_TIMESTAMP", "")).strip()
    if not candidate:
        raise SoakBoundaryError("DATAFORGE_SOAK_R_TIMESTAMP is required for live M5 boundaries")
    try:
        parsed = datetime.fromisoformat(candidate.replace("Z", "+00:00"))
    except ValueError as exc:
        raise SoakBoundaryError(f"invalid soak R expiration timestamp: {candidate!r}") from exc
    if parsed.tzinfo is None:
        raise SoakBoundaryError("soak R expiration timestamp must be timezone-aware")
    return parsed.astimezone(timezone.utc)


def _normalize_pg_dsn(raw_dsn: str) -> str:
    cleaned = raw_dsn.strip()
    if cleaned.startswith("postgresql+psycopg2://"):
        return "postgresql://" + cleaned[len("postgresql+psycopg2://") :]
    return cleaned


class _M5ImmutableObjectStore:
    """ImmutableObjectStore bridge for incremental.bronze.upload_batch constrained to M5 prefixes."""

    def __init__(self, *, storage_client: Any, project_id: str, run_token: str) -> None:
        self._storage = storage_client
        self._project_id = project_id
        self._run_token = run_token

    def get_object(self, bucket: str, name: str) -> StoredObject | None:
        validate_soak_bucket(bucket, project_id=self._project_id, run_token=self._run_token)
        clean_name = validate_soak_object_name(name)
        blob = self._storage.bucket(bucket).blob(clean_name)
        try:
            blob.reload()
        except Exception as exc:
            if getattr(exc, "code", None) == 404 or type(exc).__name__ == "NotFound":
                return None
            raise
        payload = blob.download_as_bytes()
        return StoredObject(
            generation=int(blob.generation),
            size_bytes=int(getattr(blob, "size", len(payload)) or len(payload)),
            crc32c=str(getattr(blob, "crc32c", "") or ""),
            metadata=dict(getattr(blob, "metadata", None) or {}),
            payload=payload,
        )

    def get_object_generation(self, bucket: str, name: str, generation: int) -> StoredObject:
        validate_soak_bucket(bucket, project_id=self._project_id, run_token=self._run_token)
        clean_name = validate_soak_object_name(name)
        blob = self._storage.bucket(bucket).blob(clean_name, generation=int(generation))
        blob.reload()
        actual_gen = int(blob.generation)
        if actual_gen != int(generation):
            raise SoakBoundaryError(f"GCS generation mismatch for {clean_name}: {actual_gen} != {generation}")
        payload = blob.download_as_bytes()
        return StoredObject(
            generation=actual_gen,
            size_bytes=int(getattr(blob, "size", len(payload)) or len(payload)),
            crc32c=str(getattr(blob, "crc32c", "") or ""),
            metadata=dict(getattr(blob, "metadata", None) or {}),
            payload=payload,
        )

    def put_object(
        self,
        bucket: str,
        name: str,
        payload: bytes,
        metadata: dict[str, str],
        content_type: str,
        *,
        if_generation_match: int,
    ) -> None:
        validate_soak_bucket(bucket, project_id=self._project_id, run_token=self._run_token)
        if if_generation_match != 0:
            raise SoakBoundaryError("M5 GCS writes must always use create-only if_generation_match=0")
        clean_name = validate_soak_object_name(name)
        blob = self._storage.bucket(bucket).blob(clean_name)
        blob.metadata = metadata
        blob.upload_from_string(
            payload,
            content_type=content_type,
            if_generation_match=0,
            checksum="crc32c",
        )


def _create_only_upload_json(
    store: _M5ImmutableObjectStore,
    *,
    bucket: str,
    object_name: str,
    document: Any,
) -> dict[str, Any]:
    payload = _canonical_json_bytes(document)
    expected_sha = hashlib.sha256(payload).hexdigest()
    clean_name = validate_soak_object_name(object_name)
    try:
        store.put_object(
            bucket,
            clean_name,
            payload,
            {"dataforge-sha256": expected_sha},
            "application/json",
            if_generation_match=0,
        )
        stored = store.get_object(bucket, clean_name)
        if stored is None:
            raise SoakBoundaryError(f"GCS create-only upload disappeared: {clean_name}")
        return {"uri": f"gs://{bucket}/{clean_name}", "generation": stored.generation, "sha256": expected_sha}
    except Exception as exc:
        if type(exc).__name__ != "PreconditionFailed" and getattr(exc, "code", None) != 412:
            raise
        existing = store.get_object(bucket, clean_name)
        if existing is None:
            raise
        if existing.payload is None:
            raise SoakBoundaryError(f"immutable M5 object has no readable payload: {clean_name}")
        actual_sha = hashlib.sha256(existing.payload).hexdigest()
        if actual_sha != expected_sha:
            raise SoakBoundaryError(
                f"immutable M5 object conflict on {clean_name}: existing sha {actual_sha} != {expected_sha}"
            )
        return {"uri": f"gs://{bucket}/{clean_name}", "generation": existing.generation, "sha256": expected_sha}


def seed_pg16_commerce_baseline(
    dsn: str,
    *,
    seed: int = 42,
    pg_connect: Callable[..., Any] | None = None,
) -> dict[str, int]:
    """Idempotently seed PG16 commerce_source once from the verified medium profile (A-R1)."""
    op_source.initialize(dsn=dsn)
    if pg_connect is None:
        import psycopg

        connect_fn: Callable[..., Any] = psycopg.connect
    else:
        connect_fn = pg_connect

    seed_key = f"medium-seed-{seed}-v1"
    with connect_fn(dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS dataforge_operational.soak_seed_registry (
                    seed_key TEXT PRIMARY KEY,
                    profile_name TEXT NOT NULL,
                    seed INTEGER NOT NULL,
                    seeded_orders INTEGER NOT NULL,
                    seeded_payments INTEGER NOT NULL,
                    seeded_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                )
                """
            )
            cur.execute("SELECT pg_advisory_xact_lock(%s, %s)", (70925, 2))
            cur.execute(
                "SELECT seeded_orders, seeded_payments FROM dataforge_operational.soak_seed_registry WHERE seed_key = %s",
                (seed_key,),
            )
            existing = cur.fetchone()
            if existing is not None:
                return {"seeded_orders": int(existing[0]), "seeded_payments": int(existing[1]), "already_seeded": 1}

            spec = PROFILES["medium"]
            static = build_static_data(spec, seed)
            windows = allocate_monthly_counts(spec.orders, spec.start_date, spec.end_date)
            order_offset = 0
            change_seq = 0
            all_orders: list[tuple[str, str, str, str, str, Decimal]] = []
            all_payments: list[tuple[str, str, str, Decimal, str, str]] = []
            for m_start, m_end, m_count in windows:
                rows, change_seq, _ = generate_month(
                    spec=spec,
                    static=static,
                    seed=seed,
                    month_start=m_start,
                    month_end=m_end,
                    order_count=m_count,
                    order_offset=order_offset,
                    change_seq=change_seq,
                )
                order_offset += m_count
                order_amounts = _medium_order_net_amounts(list(rows["order_items"]))
                for pay_row in rows["payments"]:
                    payment_id, order_id, payment_date, amount_str, status, method = pay_row
                    amount_dec = Decimal(amount_str)
                    all_payments.append((payment_id, order_id, payment_date, amount_dec, status, method))
                for ord_row in rows["orders"]:
                    order_id, customer_id, order_date, province_id, status = ord_row
                    if order_id not in order_amounts:
                        raise SoakBoundaryError(
                            f"verified medium profile omitted line items for order {order_id!r}"
                        )
                    all_orders.append(
                        (order_id, customer_id, order_date, province_id, status, order_amounts[order_id])
                    )

            cur.executemany(
                """
                INSERT INTO dataforge_operational.orders
                  (order_id, customer_id, order_date, province_id, status, order_net_amount)
                VALUES (%s, %s, %s, %s, %s, %s)
                ON CONFLICT (order_id) DO NOTHING
                """,
                all_orders,
            )
            cur.executemany(
                """
                INSERT INTO dataforge_operational.payment_events
                  (payment_id, order_id, payment_date, amount, status, method)
                VALUES (%s, %s, %s, %s, %s, %s)
                ON CONFLICT (payment_id) DO NOTHING
                """,
                all_payments,
            )
            cur.execute(
                """
                INSERT INTO dataforge_operational.soak_seed_registry
                  (seed_key, profile_name, seed, seeded_orders, seeded_payments)
                VALUES (%s, %s, %s, %s, %s)
                """,
                (seed_key, spec.name, seed, len(all_orders), len(all_payments)),
            )
            return {"seeded_orders": len(all_orders), "seeded_payments": len(all_payments), "already_seeded": 0}


class LiveSoakBoundaries:
    """Authorized VM boundary client writing exclusively to M5 isolated resources."""

    def __init__(
        self,
        *,
        project_id: str,
        run_token: str,
        region: str = "us-central1",
        bucket_name: str | None = None,
        source_dsn: str | None = None,
        r_timestamp: str | None = None,
        soak_start_date: str | None = None,
        dbt_project_dir: str | None = None,
        dbt_profiles_dir: str | None = None,
        dbt_bin: str | None = None,
        storage_client: Any | None = None,
        bigquery_client: Any | None = None,
        pg_connect: Callable[..., Any] | None = None,
        cloud_run_http: Any | None = None,
        cloud_logging_sink: CloudLoggingEventSink | None = None,
        dbt_runner: Callable[[list[str], dict[str, str], Path], tuple[int, str, str, dict[str, Any]]] | None = None,
        access_token_fn: Callable[[], str] | None = None,
    ) -> None:
        self.project_id = project_id.strip()
        self.run_token = run_token.strip()
        self.region = region.strip() or "us-central1"
        resolved_bucket = bucket_name or f"{self.project_id}-dataforge-m5-{self.run_token}"
        self.bucket_name = validate_soak_bucket(
            resolved_bucket, project_id=self.project_id, run_token=self.run_token
        )
        self._source_dsn = source_dsn
        self.r_expiration = resolve_r_expiration(r_timestamp)
        self.soak_start_date = (
            soak_start_date
            or os.environ.get("DATAFORGE_SOAK_START_DATE", "2026-12-05").strip()
            or "2026-12-05"
        )
        self.dbt_project_dir = Path(
            dbt_project_dir
            or os.environ.get("DATAFORGE_DBT_PROJECT_DIR", "/opt/dataforge/dbt/dataforge")
        )
        self.dbt_profiles_dir = Path(
            dbt_profiles_dir
            or os.environ.get("DATAFORGE_DBT_PROFILES_DIR", str(self.dbt_project_dir))
        )
        self.dbt_bin = dbt_bin or os.environ.get("DATAFORGE_DBT_BIN", "/opt/dataforge/dbtenv/bin/dbt")
        self._storage_client = storage_client
        self._bigquery_client = bigquery_client
        self._pg_connect = pg_connect
        self._cloud_run_http = cloud_run_http
        self._cloud_logging_sink = cloud_logging_sink
        self._dbt_runner = dbt_runner
        self._access_token_fn = access_token_fn

    def _storage(self) -> Any:
        if self._storage_client is None:
            from google.cloud import storage

            self._storage_client = storage.Client(project=self.project_id)
        return self._storage_client

    def _bq(self) -> Any:
        if self._bigquery_client is None:
            from google.cloud import bigquery

            self._bigquery_client = bigquery.Client(project=self.project_id, location=self.region)
        return self._bigquery_client

    def _store(self) -> _M5ImmutableObjectStore:
        return _M5ImmutableObjectStore(
            storage_client=self._storage(),
            project_id=self.project_id,
            run_token=self.run_token,
        )

    def _read_weather_json(self, object_name: str) -> dict[str, Any] | None:
        stored = self._store().get_object(self.bucket_name, object_name)
        if stored is None:
            return None
        if stored.payload is None:
            raise SoakBoundaryError(f"M5 weather manifest has no readable payload: {object_name}")
        try:
            value = json.loads(stored.payload)
        except (json.JSONDecodeError, UnicodeDecodeError) as exc:
            raise SoakBoundaryError(f"M5 weather manifest is invalid JSON: {object_name}") from exc
        if not isinstance(value, dict):
            raise SoakBoundaryError(f"M5 weather manifest must be an object: {object_name}")
        return value

    def _mark_weather_manual_recovery(
        self,
        *,
        object_name: str,
        run_id: str,
        business_date: str,
        attempt: int,
        reason: str,
    ) -> None:
        """Record an ambiguous Cloud Run submission without making a second request."""
        document = {
            "run_id": run_id,
            "business_date": business_date,
            "attempt": attempt,
            "status": "MANUAL_RECOVERY_REQUIRED",
            "reason": reason,
            "marked_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        }
        try:
            _create_only_upload_json(
                self._store(),
                bucket=self.bucket_name,
                object_name=object_name,
                document=document,
            )
        except SoakBoundaryError:
            existing = self._read_weather_json(object_name)
            if (
                existing is None
                or existing.get("run_id") != run_id
                or existing.get("business_date") != business_date
            ):
                raise

    def _resolve_source_dsn(self) -> str:
        if self._source_dsn:
            return _normalize_pg_dsn(self._source_dsn)
        env_dsn = os.environ.get("DATAFORGE_SOURCE_DB_DSN", "").strip()
        if env_dsn:
            return _normalize_pg_dsn(env_dsn)
        cmd = [sys.executable, "/opt/dataforge/airflow_vm/m5_soak/secret_command_soak.py", "source-database-url"]
        proc = subprocess.run(cmd, capture_output=True, text=True, check=False)
        if proc.returncode != 0 or not proc.stdout.strip():
            raise SoakBoundaryError("unable to resolve PG16 commerce_source DSN from secret_command_soak.py")
        return _normalize_pg_dsn(proc.stdout)

    def _metadata_access_token(self) -> str:
        if self._access_token_fn is not None:
            return self._access_token_fn()
        import requests

        resp = requests.get(
            "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token",
            headers={"Metadata-Flavor": "Google"},
            timeout=10,
        )
        resp.raise_for_status()
        token = resp.json()["access_token"]
        if not isinstance(token, str) or not token:
            raise SoakBoundaryError("metadata server returned empty access token")
        return token

    def _ensure_table(
        self,
        table_id: str,
        schema: list[Any],
        *,
        partition_field: str | None = None,
        clustering_fields: list[str] | None = None,
        expiration: datetime | None = None,
    ) -> Any:
        from google.api_core.exceptions import NotFound
        from google.cloud import bigquery

        validate_soak_table_id(table_id, project_id=self.project_id)
        bq = self._bq()
        target_exp = expiration or self.r_expiration
        try:
            table = bq.get_table(table_id)
            if table.expires != target_exp:
                table.expires = target_exp
                bq.update_table(table, ["expires"])
            return table
        except NotFound:
            table = bigquery.Table(table_id, schema=schema)
            table.expires = target_exp
            if partition_field:
                table.time_partitioning = bigquery.TimePartitioning(
                    type_=bigquery.TimePartitioningType.DAY,
                    field=partition_field,
                )
            if clustering_fields:
                table.clustering_fields = clustering_fields
            table.labels = dict(_G7_LABELS)
            return bq.create_table(table, exists_ok=True)

    def _run_bq_query(self, sql: str) -> tuple[list[Any], int, int, str]:
        from google.cloud import bigquery

        bq = self._bq()
        cfg = bigquery.QueryJobConfig(maximum_bytes_billed=MAX_BYTES_BILLED)
        job = bq.query(sql, job_config=cfg, location=self.region)
        rows = list(job.result(timeout=QUERY_TIMEOUT_SECONDS))
        bytes_billed = int(getattr(job, "total_bytes_billed", 0) or 0)
        slot_ms = int(getattr(job, "slot_millis", 0) or 0)
        job_id = str(getattr(job, "job_id", "") or "")
        return rows, bytes_billed, slot_ms, job_id

    def _set_r_expiration(self, table_id: str) -> None:
        """Set the exact configured absolute R expiry on a created M5 relation."""
        validate_soak_table_id(table_id, project_id=self.project_id)
        table = self._bq().get_table(table_id)
        if table.expires != self.r_expiration:
            table.expires = self.r_expiration
            self._bq().update_table(table, ["expires"])

    def _query_content_hash(self, table_id: str) -> tuple[str, int, int, str]:
        """Return a deterministic content hash and the BigQuery query job ID."""
        validate_soak_table_id(table_id, project_id=self.project_id)
        rows, billed_bytes, slot_ms, job_id = self._run_bq_query(
            f"""
            SELECT TO_HEX(SHA256(COALESCE(STRING_AGG(row_json, '\\n' ORDER BY row_json), ''))) AS content_hash
            FROM (
              SELECT TO_JSON_STRING(row_data) AS row_json
              FROM `{table_id}` AS row_data
            )
            """
        )
        if not rows or not rows[0].get("content_hash"):
            raise SoakBoundaryError(f"BigQuery did not return a content hash for {table_id}")
        return str(rows[0]["content_hash"]).lower(), billed_bytes, slot_ms, job_id

    @staticmethod
    def _run_metadata_schema() -> list[Any]:
        from google.cloud import bigquery

        return [
            bigquery.SchemaField("run_id", "STRING", mode="REQUIRED"),
            bigquery.SchemaField("attempt", "INT64", mode="REQUIRED"),
            bigquery.SchemaField("dag_run_id", "STRING", mode="REQUIRED"),
            bigquery.SchemaField("logical_date", "DATE", mode="REQUIRED"),
            bigquery.SchemaField("business_date", "DATE", mode="REQUIRED"),
            bigquery.SchemaField("run_classification", "STRING", mode="REQUIRED"),
            bigquery.SchemaField("slo_qualifying", "BOOL", mode="REQUIRED"),
            bigquery.SchemaField("is_late_recovery", "BOOL", mode="REQUIRED"),
            bigquery.SchemaField("started_at", "TIMESTAMP", mode="REQUIRED"),
            bigquery.SchemaField("ended_at", "TIMESTAMP", mode="REQUIRED"),
            bigquery.SchemaField("published_at", "TIMESTAMP", mode="NULLABLE"),
            bigquery.SchemaField("slo_deadline_utc", "TIMESTAMP", mode="NULLABLE"),
            bigquery.SchemaField("completeness_ok", "BOOL", mode="REQUIRED"),
            bigquery.SchemaField("layer_counts_json", "STRING", mode="REQUIRED"),
            bigquery.SchemaField("expected_controls_json", "STRING", mode="REQUIRED"),
            bigquery.SchemaField("actual_controls_json", "STRING", mode="REQUIRED"),
            bigquery.SchemaField("gate_verdicts_json", "STRING", mode="REQUIRED"),
            bigquery.SchemaField("job_ids_json", "STRING", mode="REQUIRED"),
            bigquery.SchemaField("enforced_safety_verdict", "STRING", mode="REQUIRED"),
            bigquery.SchemaField("shadow_dq_verdict", "STRING", mode="REQUIRED"),
            bigquery.SchemaField("publication_version", "STRING", mode="REQUIRED"),
            bigquery.SchemaField("status", "STRING", mode="REQUIRED"),
            bigquery.SchemaField("error", "STRING", mode="NULLABLE"),
            bigquery.SchemaField("billed_bytes", "INT64", mode="REQUIRED"),
            bigquery.SchemaField("slot_ms", "INT64", mode="REQUIRED"),
            bigquery.SchemaField("head_sha", "STRING", mode="REQUIRED"),
            bigquery.SchemaField("image_digest", "STRING", mode="REQUIRED"),
            bigquery.SchemaField("contract_version", "STRING", mode="REQUIRED"),
            bigquery.SchemaField("estimated_cost_usd", "FLOAT64", mode="REQUIRED"),
        ]

    def _copy_table_safe(
        self,
        source_table_id: str,
        target_table_id: str,
        *,
        write_disposition: Any,
    ) -> str:
        from google.cloud import bigquery

        validate_soak_table_id(source_table_id, project_id=self.project_id)
        validate_soak_table_id(target_table_id, project_id=self.project_id)
        copy_cfg = bigquery.CopyJobConfig(write_disposition=write_disposition)
        copy_job = self._bq().copy_table(
            source_table_id,
            target_table_id,
            job_config=copy_cfg,
            location=self.region,
        )
        copy_job.result(timeout=QUERY_TIMEOUT_SECONDS)
        if getattr(copy_job, "errors", None):
            raise SoakBoundaryError(
                f"BigQuery copy job failed {source_table_id} -> {target_table_id}: {copy_job.errors}"
            )
        target = self._bq().get_table(target_table_id)
        update_fields: list[str] = []
        if target.expires != self.r_expiration:
            target.expires = self.r_expiration
            update_fields.append("expires")
        existing_labels = dict(getattr(target, "labels", None) or {})
        merged_labels = {**existing_labels, **_G7_LABELS}
        if existing_labels != merged_labels:
            target.labels = merged_labels
            update_fields.append("labels")
        if update_fields:
            self._bq().update_table(target, update_fields)
        return str(getattr(copy_job, "job_id", "") or "")

    def _materialize_wap_candidate(
        self, source_table_id: str, content_hash: str
    ) -> tuple[str, str, int, int, str]:
        """Copy an immutable dbt result into a hash-addressed M5 candidate table."""
        from google.api_core.exceptions import Conflict
        from google.cloud import bigquery

        validate_soak_table_id(source_table_id, project_id=self.project_id)
        if not re.fullmatch(r"[0-9a-f]{64}", content_hash):
            raise SoakBoundaryError("WAP candidate content hash is malformed")
        source = self._bq().get_table(source_table_id)
        if int(getattr(source, "num_rows", 0) or 0) <= 0:
            raise SoakBoundaryError("WAP refuses to snapshot an empty mart candidate")
        candidate_id = f"{self.project_id}.m_soak_marts.candidate_{content_hash[:24]}"
        validate_soak_table_id(candidate_id, project_id=self.project_id)
        try:
            candidate = bigquery.Table(candidate_id, schema=source.schema)
            candidate.expires = self.r_expiration
            candidate.labels = dict(_G7_LABELS)
            self._bq().create_table(candidate)
        except Conflict:
            existing = self._bq().get_table(candidate_id)
            if int(getattr(existing, "num_rows", 0) or 0) <= 0:
                self._set_r_expiration(candidate_id)
                copy_job_id = self._copy_table_safe(
                    source_table_id,
                    candidate_id,
                    write_disposition=bigquery.WriteDisposition.WRITE_EMPTY,
                )
            else:
                copy_job_id = ""
        else:
            copy_job_id = self._copy_table_safe(
                source_table_id,
                candidate_id,
                write_disposition=bigquery.WriteDisposition.WRITE_EMPTY,
            )

        self._set_r_expiration(candidate_id)
        actual_hash, billed_bytes, slot_ms, hash_job_id = self._query_content_hash(candidate_id)
        if actual_hash != content_hash:
            raise SoakBoundaryError("hash-addressed WAP candidate does not match its source content hash")
        return candidate_id, copy_job_id, billed_bytes, slot_ms, hash_job_id

    def _load_json_into_table(
        self,
        table_id: str,
        rows: list[dict[str, Any]],
        schema: list[Any],
        *,
        write_disposition: str = "WRITE_APPEND",
    ) -> str:
        from google.cloud import bigquery

        validate_soak_table_id(table_id, project_id=self.project_id)
        cfg = bigquery.LoadJobConfig(
            schema=schema,
            create_disposition=bigquery.CreateDisposition.CREATE_NEVER,
            write_disposition=write_disposition,
        )
        job = self._bq().load_table_from_json(rows, table_id, job_config=cfg, location=self.region)
        job.result(timeout=QUERY_TIMEOUT_SECONDS)
        if getattr(job, "errors", None):
            raise SoakBoundaryError(f"BigQuery load job failed on {table_id}: {job.errors}")
        return str(getattr(job, "job_id", "") or "")

    def generate_daily_commerce(self, spec: dict[str, Any]) -> dict[str, Any]:
        business_dt = date.fromisoformat(str(spec["business_date"]))
        seed = int(os.environ.get("DATAFORGE_SOAK_COMMERCE_SEED", "42"))
        raw_ops, duplicate_count, summary = build_daily_operations(seed, business_dt, PROFILES["daily"])
        evaluate_pre_materialization_scalar(
            int(summary["orders"]), source_name="commerce_generator_daily"
        )
        deduped_ops: list[dict[str, Any]] = []
        seen_ids: set[str] = set()
        for op in raw_ops:
            cid = str(op["change_id"])
            if cid not in seen_ids:
                seen_ids.add(cid)
                deduped_ops.append(op)

        operations_doc = {
            "run_id": spec["run_id"],
            "business_date": spec["business_date"],
            "operations": raw_ops,
        }
        operations_receipt = _create_only_upload_json(
            self._store(),
            bucket=self.bucket_name,
            object_name=(
                f"manifests/commerce/business_date={business_dt.isoformat()}"
                f"/run_id={spec['run_id']}/daily_operations.json"
            ),
            document=operations_doc,
        )
        manifest_doc = {
            "run_id": spec["run_id"],
            "logical_date": spec["logical_date"],
            "business_date": spec["business_date"],
            "profile": "daily",
            "seed": seed,
            "raw_operation_count": len(raw_ops),
            "unique_operation_count": len(deduped_ops),
            "deterministic_resends": duplicate_count,
            "summary": summary,
            "operations_uri": operations_receipt["uri"],
            "operations_sha256": operations_receipt["sha256"],
        }
        receipt = _create_only_upload_json(
            self._store(),
            bucket=self.bucket_name,
            object_name=f"manifests/commerce/{spec['run_id']}/daily_generation.json",
            document=manifest_doc,
        )
        expected_orders = int(summary["orders"])
        return {
            **spec,
            "stage": "commerce_generator_daily",
            "orders_generated": expected_orders,
            "unique_operations": len(deduped_ops),
            "generation_manifest_uri": receipt["uri"],
            "daily_operations_uri": operations_receipt["uri"],
            "daily_operations_sha256": operations_receipt["sha256"],
            "expected_controls": {
                "commerce_orders": expected_orders,
                "weather_rows": len(WEATHER_PROVINCES),
            },
            "status": "LIVE_READY",
        }

    def load_pg16_commerce(self, spec: dict[str, Any], generated: dict[str, Any]) -> dict[str, Any]:
        dsn = self._resolve_source_dsn()
        seed = int(os.environ.get("DATAFORGE_SOAK_COMMERCE_SEED", "42"))
        baseline_info = seed_pg16_commerce_baseline(
            dsn, seed=seed, pg_connect=self._pg_connect
        )
        generation_uri = str(generated.get("generation_manifest_uri") or "")
        expected_uri_prefix = f"gs://{self.bucket_name}/manifests/commerce/"
        if not generation_uri.startswith(expected_uri_prefix):
            raise SoakBoundaryError("daily generation manifest must be in the M5 commerce manifest prefix")
        generation_name = validate_soak_object_name(generation_uri[len(f"gs://{self.bucket_name}/"):])
        generation_object = self._store().get_object(self.bucket_name, generation_name)
        if generation_object is None or generation_object.payload is None:
            raise SoakBoundaryError("daily generation manifest object is missing")
        generation_doc = json.loads(generation_object.payload)
        if (
            not isinstance(generation_doc, dict)
            or generation_doc.get("run_id") != spec.get("run_id")
            or generation_doc.get("business_date") != spec.get("business_date")
            or generation_doc.get("profile") != "daily"
        ):
            raise SoakBoundaryError("daily generation manifest coordinates/profile do not match this run")
        summary = generation_doc.get("summary")
        if not isinstance(summary, dict) or isinstance(summary.get("orders"), bool):
            raise SoakBoundaryError("daily generation manifest is missing its expected order count")
        expected_order_count = int(summary.get("orders", 0))
        expected_controls = {
            "commerce_orders": expected_order_count,
            "weather_rows": len(WEATHER_PROVINCES),
        }
        operations_uri = str(generated.get("daily_operations_uri") or "")
        expected_uri_prefix = f"gs://{self.bucket_name}/manifests/commerce/"
        if not operations_uri.startswith(expected_uri_prefix):
            raise SoakBoundaryError("daily commerce operations must come from the M5 manifest prefix")
        operations_name = validate_soak_object_name(operations_uri[len(f"gs://{self.bucket_name}/"):])
        operations_object = self._store().get_object(self.bucket_name, operations_name)
        if operations_object is None or operations_object.payload is None:
            raise SoakBoundaryError("daily commerce operations manifest object is missing")
        actual_operations_sha = hashlib.sha256(operations_object.payload).hexdigest()
        if actual_operations_sha != generated.get("daily_operations_sha256"):
            raise SoakBoundaryError("daily commerce operations manifest SHA-256 does not match")
        operations_doc = json.loads(operations_object.payload)
        if (
            not isinstance(operations_doc, dict)
            or operations_doc.get("run_id") != spec.get("run_id")
            or operations_doc.get("business_date") != spec.get("business_date")
        ):
            raise SoakBoundaryError("daily commerce operations manifest coordinates do not match this run")
        operations_value = operations_doc.get("operations")
        if not isinstance(operations_value, list) or not all(isinstance(op, dict) for op in operations_value):
            raise SoakBoundaryError("daily commerce operations manifest has an invalid operations list")
        operations = operations_value
        evaluate_pre_materialization_scalar(len(operations), source_name="commerce_pg16_load")
        appended_events = op_source.append_changes(operations, dsn=dsn)
        loaded_events = len(appended_events)
        orders_generated = int(generated.get("orders_generated", 0))
        if orders_generated != expected_order_count:
            raise SoakBoundaryError("daily generator XCom count does not match the immutable generation manifest")
        return {
            **spec,
            "stage": "commerce_pg16_load",
            "pg_database": "commerce_source",
            "baseline_seed": baseline_info,
            "rows_loaded": orders_generated,
            "events_replayed": loaded_events,
            "expected_controls": expected_controls,
            "status": "LIVE_READY",
        }

    def _read_commerce_checkpoint(self, checkpoint_table: str) -> int:
        from google.cloud import bigquery

        schema = [
            bigquery.SchemaField("checkpoint_key", "STRING", mode="REQUIRED"),
            bigquery.SchemaField("committed_seq", "INT64", mode="REQUIRED"),
            bigquery.SchemaField("run_id", "STRING", mode="REQUIRED"),
            bigquery.SchemaField("updated_at", "TIMESTAMP", mode="REQUIRED"),
        ]
        self._ensure_table(checkpoint_table, schema)
        rows, _, _, _ = self._run_bq_query(
            f"SELECT committed_seq FROM `{checkpoint_table}` WHERE checkpoint_key = 'commerce_journal' LIMIT 1"
        )
        if not rows:
            return 0
        return int(rows[0]["committed_seq"])

    def _advance_commerce_checkpoint(
        self, checkpoint_table: str, *, committed_seq: int, run_id: str
    ) -> tuple[str, int, int]:
        from google.cloud import bigquery

        stage_id = f"{self.project_id}.m_soak_dq._cp_stage_{uuid4().hex[:12]}"
        schema = [
            bigquery.SchemaField("checkpoint_key", "STRING", mode="REQUIRED"),
            bigquery.SchemaField("committed_seq", "INT64", mode="REQUIRED"),
            bigquery.SchemaField("run_id", "STRING", mode="REQUIRED"),
            bigquery.SchemaField("updated_at", "TIMESTAMP", mode="REQUIRED"),
        ]
        self._ensure_table(
            stage_id, schema, expiration=self.r_expiration
        )
        now_str = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
        try:
            self._load_json_into_table(
                stage_id,
                [{"checkpoint_key": "commerce_journal", "committed_seq": committed_seq, "run_id": run_id, "updated_at": now_str}],
                schema,
                write_disposition="WRITE_TRUNCATE",
            )
            merge_sql = f"""
            MERGE `{checkpoint_table}` AS target
            USING `{stage_id}` AS src
            ON target.checkpoint_key = src.checkpoint_key
            WHEN MATCHED AND src.committed_seq >= target.committed_seq THEN UPDATE SET
              committed_seq = src.committed_seq,
              run_id = src.run_id,
              updated_at = src.updated_at
            WHEN NOT MATCHED THEN INSERT (checkpoint_key, committed_seq, run_id, updated_at)
            VALUES (src.checkpoint_key, src.committed_seq, src.run_id, src.updated_at)
            """
            _, billed, slot_ms, job_id = self._run_bq_query(merge_sql)
            return job_id, billed, slot_ms
        finally:
            self._bq().delete_table(stage_id, not_found_ok=True)

    def extract_bronze_commerce(self, spec: dict[str, Any], pg_loaded: dict[str, Any]) -> dict[str, Any]:
        from google.cloud import bigquery

        dsn = self._resolve_source_dsn()
        checkpoint_table = f"{self.project_id}.m_soak_dq.commerce_checkpoints"
        committed_seq = self._read_commerce_checkpoint(checkpoint_table)

        all_events: list[dict[str, Any]] = []
        cursor = committed_seq
        high_water: int | None = None
        total_event_bytes = 0
        total_parquet_bytes = 0
        extract_started = time.monotonic()
        store = self._store()
        batch_ids: list[str] = []
        new_committed = committed_seq
        while True:
            if time.monotonic() - extract_started > COMMERCE_EXTRACT_MAX_SECONDS:
                raise SoakBoundaryError("commerce catch-up exceeded the bounded 600-second limit")
            seq_batch = op_source.read_normal_batch(
                cursor,
                max_events=COMMERCE_EXTRACT_PAGE_EVENTS,
                upper_bound=high_water,
                dsn=dsn,
            )
            if high_water is None:
                high_water = seq_batch.captured_upper_seq
            if not seq_batch.events:
                break
            page_events = [
                {
                    "change_seq": journal_event.change_seq,
                    "change_id": journal_event.change_id,
                    "source_table": journal_event.source_table,
                    "business_key": journal_event.business_key,
                    "operation": journal_event.operation,
                    "source_updated_at": journal_event.source_updated_at,
                    "business_event_at": journal_event.business_event_at,
                    "schema_version": journal_event.schema_version,
                    "payload": journal_event.payload,
                    "payload_sha256": journal_event.payload_sha256,
                }
                for journal_event in seq_batch.events
            ]
            batch = extract_batch(
                page_events,
                checkpoint=cursor,
                max_events=COMMERCE_EXTRACT_PAGE_EVENTS,
                captured_upper_seq=high_water,
            )
            if batch is None:
                break
            page_bytes = len(_canonical_json_bytes(batch.events))
            if total_event_bytes + page_bytes > COMMERCE_EXTRACT_MAX_BYTES:
                raise SoakBoundaryError("commerce catch-up exceeded the bounded 64 MiB payload limit")
            if time.monotonic() - extract_started > COMMERCE_EXTRACT_MAX_SECONDS:
                raise SoakBoundaryError("commerce catch-up exceeded the bounded 600-second limit")
            receipt = upload_batch(
                batch,
                store,
                bucket=self.bucket_name,
                object_prefix=f"bronze/commerce/{spec['run_id']}",
                manifest_prefix=f"manifests/commerce/{spec['run_id']}",
            )
            total_event_bytes += page_bytes
            total_parquet_bytes += receipt.parquet_size_bytes + receipt.manifest_size_bytes
            if total_event_bytes + total_parquet_bytes > COMMERCE_EXTRACT_MAX_BYTES:
                raise SoakBoundaryError("commerce catch-up exceeded the bounded 64 MiB transfer limit")
            batch_ids.append(receipt.batch_id)
            all_events.extend(batch.events)
            new_committed = batch.upper_seq
            cursor = batch.upper_seq
            if cursor >= high_water:
                break

        selected_events = all_events
        if high_water is not None and cursor < high_water:
            raise SoakBoundaryError("commerce journal page ended before the captured high-water mark")

        order_latest: dict[str, dict[str, Any]] = {}
        payment_latest: dict[str, dict[str, Any]] = {}
        for event_row in selected_events:
            # The validated batch contract stores canonical JSON text so the
            # payload hash is independent of Python's dict serialization order.
            p = json.loads(str(event_row["payload"]))
            is_del = event_row["operation"] == "D"
            seq_num = int(event_row["change_seq"])
            ts_str = (
                event_row["source_updated_at"].isoformat().replace("+00:00", "Z")
                if isinstance(event_row["source_updated_at"], datetime)
                else str(event_row["source_updated_at"])
            )
            if event_row["source_table"] == "orders":
                order_latest[str(p["order_id"])] = {
                    "order_id": str(p["order_id"]),
                    "customer_id": str(p["customer_id"]),
                    "order_date": str(p["order_date"]),
                    "province_id": str(p["province_id"]),
                    "status": str(p["status"]),
                    "order_net_amount": str(p["order_net_amount"]),
                    "is_deleted": is_del,
                    "change_seq": seq_num,
                    "source_updated_at": ts_str,
                }
            elif event_row["source_table"] == "payment_events":
                payment_latest[str(p["payment_id"])] = {
                    "payment_id": str(p["payment_id"]),
                    "order_id": str(p["order_id"]),
                    "payment_date": str(p["payment_date"]),
                    "amount": str(p["amount"]),
                    "status": str(p["status"]),
                    "method": str(p["method"]),
                    "is_deleted": is_del,
                    "change_seq": seq_num,
                }

        orders_table = f"{self.project_id}.m_soak_raw.commerce_orders"
        payments_table = f"{self.project_id}.m_soak_raw.commerce_payment_events"
        order_schema = [
            bigquery.SchemaField("order_id", "STRING", mode="REQUIRED"),
            bigquery.SchemaField("customer_id", "STRING", mode="REQUIRED"),
            bigquery.SchemaField("order_date", "DATE", mode="REQUIRED"),
            bigquery.SchemaField("province_id", "STRING", mode="REQUIRED"),
            bigquery.SchemaField("status", "STRING", mode="REQUIRED"),
            bigquery.SchemaField("order_net_amount", "NUMERIC", mode="REQUIRED"),
            bigquery.SchemaField("is_deleted", "BOOL", mode="REQUIRED"),
            bigquery.SchemaField("change_seq", "INT64", mode="REQUIRED"),
            bigquery.SchemaField("source_updated_at", "TIMESTAMP", mode="REQUIRED"),
        ]
        payment_schema = [
            bigquery.SchemaField("payment_id", "STRING", mode="REQUIRED"),
            bigquery.SchemaField("order_id", "STRING", mode="REQUIRED"),
            bigquery.SchemaField("payment_date", "DATE", mode="REQUIRED"),
            bigquery.SchemaField("amount", "NUMERIC", mode="REQUIRED"),
            bigquery.SchemaField("status", "STRING", mode="REQUIRED"),
            bigquery.SchemaField("method", "STRING", mode="REQUIRED"),
            bigquery.SchemaField("is_deleted", "BOOL", mode="REQUIRED"),
            bigquery.SchemaField("change_seq", "INT64", mode="REQUIRED"),
        ]
        self._ensure_table(orders_table, order_schema, partition_field="order_date")
        self._ensure_table(payments_table, payment_schema, partition_field="payment_date")

        job_ids: list[str] = []
        billed_total = 0
        slot_total = 0

        if order_latest:
            stage_ord = f"{self.project_id}.m_soak_raw._ord_stage_{uuid4().hex[:12]}"
            self._ensure_table(
                stage_ord, order_schema, expiration=self.r_expiration
            )
            try:
                self._load_json_into_table(
                    stage_ord, list(order_latest.values()), order_schema, write_disposition="WRITE_TRUNCATE"
                )
                _, billed, slot_ms, jid = self._run_bq_query(
                    f"""
                    MERGE `{orders_table}` AS target
                    USING `{stage_ord}` AS src
                    ON target.order_id = src.order_id
                    WHEN MATCHED AND src.change_seq >= target.change_seq THEN UPDATE SET
                      customer_id = src.customer_id, order_date = src.order_date,
                      province_id = src.province_id, status = src.status,
                      order_net_amount = src.order_net_amount, is_deleted = src.is_deleted,
                      change_seq = src.change_seq, source_updated_at = src.source_updated_at
                    WHEN NOT MATCHED THEN INSERT (
                      order_id, customer_id, order_date, province_id, status,
                      order_net_amount, is_deleted, change_seq, source_updated_at
                    ) VALUES (
                      src.order_id, src.customer_id, src.order_date, src.province_id, src.status,
                      src.order_net_amount, src.is_deleted, src.change_seq, src.source_updated_at
                    )
                    """
                )
                job_ids.append(jid)
                billed_total += billed
                slot_total += slot_ms
            finally:
                self._bq().delete_table(stage_ord, not_found_ok=True)

        if payment_latest:
            stage_pay = f"{self.project_id}.m_soak_raw._pay_stage_{uuid4().hex[:12]}"
            self._ensure_table(
                stage_pay, payment_schema, expiration=self.r_expiration
            )
            try:
                self._load_json_into_table(
                    stage_pay, list(payment_latest.values()), payment_schema, write_disposition="WRITE_TRUNCATE"
                )
                _, billed, slot_ms, jid = self._run_bq_query(
                    f"""
                    MERGE `{payments_table}` AS target
                    USING `{stage_pay}` AS src
                    ON target.payment_id = src.payment_id
                    WHEN MATCHED AND src.change_seq >= target.change_seq THEN UPDATE SET
                      order_id = src.order_id, payment_date = src.payment_date,
                      amount = src.amount, status = src.status, method = src.method,
                      is_deleted = src.is_deleted, change_seq = src.change_seq
                    WHEN NOT MATCHED THEN INSERT (
                      payment_id, order_id, payment_date, amount, status, method, is_deleted, change_seq
                    ) VALUES (
                      src.payment_id, src.order_id, src.payment_date, src.amount,
                      src.status, src.method, src.is_deleted, src.change_seq
                    )
                    """
                )
                job_ids.append(jid)
                billed_total += billed
                slot_total += slot_ms
            finally:
                self._bq().delete_table(stage_pay, not_found_ok=True)

        # Advance cursor only AFTER raw loads succeed
        if new_committed > committed_seq:
            cp_jid, cp_billed, cp_slots = self._advance_commerce_checkpoint(
                checkpoint_table, committed_seq=new_committed, run_id=str(spec["run_id"])
            )
            job_ids.append(cp_jid)
            billed_total += cp_billed
            slot_total += cp_slots

        # Count current orders on target business_date for downstream control reconciliation
        rows_cnt, c_billed, c_slots, c_jid = self._run_bq_query(
            f"SELECT COUNT(*) AS cnt FROM `{orders_table}` WHERE order_date = DATE('{spec['business_date']}') AND NOT is_deleted"
        )
        job_ids.append(c_jid)
        billed_total += c_billed
        slot_total += c_slots
        rows_for_date = int(rows_cnt[0]["cnt"]) if rows_cnt else len(order_latest)
        evaluate_pre_materialization_scalar(rows_for_date, source_name="commerce_incremental_extract_bronze")
        return {
            **spec,
            "stage": "commerce_incremental_extract_bronze",
            "rows_extracted": rows_for_date,
            "events_extracted": len(all_events),
            "bronze_prefix": f"bronze/commerce/{spec['run_id']}/",
            "batch_ids": batch_ids,
            "job_id": job_ids[0] if job_ids else "bq_commerce_noop",
            "job_ids": job_ids,
            "billed_bytes": billed_total,
            "slot_ms": slot_total,
            "expected_controls": pg_loaded.get("expected_controls", spec.get("expected_controls")),
            "status": "LIVE_READY",
        }

    def invoke_weather_cloud_run(self, spec: dict[str, Any]) -> dict[str, Any]:
        weather_gate_enabled = (
            os.environ.get("DATAFORGE_WEATHER_CLOUD_ENABLED", "false").strip().lower() == "true"
        )
        explicit_manual_smoke = (
            normalize_enum_text(spec.get("run_type")) == "manual"
            and spec.get("allow_weather_cloud_smoke") is True
        )
        if not weather_gate_enabled and not explicit_manual_smoke:
            raise SoakBoundaryError(
                "weather Cloud Run execution is disabled by the VM weather-cloud gate"
            )
        job_name = f"m5-weather-{self.run_token}"
        validate_weather_cloud_run_job(job_name)

        now_utc = datetime.now(timezone.utc)
        hcm_today = now_utc.astimezone(ZoneInfo(SOAK_TIMEZONE)).date()
        latest_settled = hcm_today - timedelta(days=WEATHER_SETTLING_DAYS)
        biz_date = date.fromisoformat(str(spec["business_date"]))
        obs_date = min(biz_date, latest_settled)
        run_id = str(spec["run_id"])
        dispatch_name = (
            f"manifests/weather/dispatch/dispatch_date={hcm_today.isoformat()}"
            f"/business_date={biz_date.isoformat()}/run_id={run_id}/manifest.json"
        )

        dispatch_doc = self._read_weather_json(dispatch_name)
        if dispatch_doc is None:
            dispatch_doc = {
                "dispatch_date": hcm_today.isoformat(),
                "observation_date": obs_date.isoformat(),
                "business_date": biz_date.isoformat(),
                "run_id": run_id,
                "dispatch_created_at": now_utc.isoformat().replace("+00:00", "Z"),
                "provinces": list(WEATHER_PROVINCES),
                "r_timestamp": self.r_expiration.isoformat().replace("+00:00", "Z"),
            }
            _create_only_upload_json(
                self._store(),
                bucket=self.bucket_name,
                object_name=dispatch_name,
                document=dispatch_doc,
            )
        elif (
            dispatch_doc.get("run_id") != run_id
            or dispatch_doc.get("business_date") != biz_date.isoformat()
            or dispatch_doc.get("dispatch_date") != hcm_today.isoformat()
        ):
            raise SoakBoundaryError("existing weather dispatch manifest does not match this run")

        http = self._cloud_run_http
        if http is None:
            import requests

            http = requests
        token = self._metadata_access_token()
        headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
        run_url = (
            f"https://run.googleapis.com/v2/projects/{self.project_id}"
            f"/locations/{self.region}/jobs/{job_name}:run"
        )
        execution_prefix = (
            f"manifests/weather/executions/business_date={biz_date.isoformat()}/run_id={run_id}"
        )
        submission_name = f"{execution_prefix}/submission.json"
        manual_recovery_name = f"{execution_prefix}/manual_recovery.json"
        launch_name = f"{execution_prefix}/launch.json"
        receipt_name = f"{execution_prefix}/landing_receipt.json"
        submission_doc = self._read_weather_json(submission_name)
        manual_recovery_doc = self._read_weather_json(manual_recovery_name)
        launch_doc = self._read_weather_json(launch_name)
        receipt_doc = self._read_weather_json(receipt_name)
        exec_name = str((launch_doc or {}).get("execution_name") or "").strip()
        if not exec_name and receipt_doc is not None:
            receipt_exec = str(
                receipt_doc.get("execution_name") or receipt_doc.get("execution_id") or ""
            ).strip()
            if receipt_exec and not _EXECUTION_NAME_RE.fullmatch(receipt_exec):
                receipt_exec = f"projects/{self.project_id}/locations/{self.region}/jobs/{job_name}/executions/{receipt_exec}"
            exec_name = receipt_exec

        if not exec_name and receipt_doc is None:
            if submission_doc is not None and (
                submission_doc.get("run_id") != run_id
                or submission_doc.get("business_date") != biz_date.isoformat()
            ):
                raise SoakBoundaryError("existing weather submission manifest does not match this run")
            if submission_doc is None:
                submission_doc = {
                    "run_id": run_id,
                    "business_date": biz_date.isoformat(),
                    "created_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
                }
                try:
                    _create_only_upload_json(
                        self._store(),
                        bucket=self.bucket_name,
                        object_name=submission_name,
                        document=submission_doc,
                    )
                except SoakBoundaryError:
                    submission_doc = self._read_weather_json(submission_name)
                    if submission_doc is None:
                        raise
                if (
                    submission_doc.get("run_id") != run_id
                    or submission_doc.get("business_date") != biz_date.isoformat()
                ):
                    raise SoakBoundaryError("weather submission manifest conflicts with this run")

            if manual_recovery_doc is not None:
                raise SoakBoundaryError(
                    "weather submission is marked for manual recovery; refusing another jobs.run"
                )

            try_number = max(1, int(spec.get("try_number", 1) or 1))
            for prior_attempt in range(1, try_number):
                prior_prefix = f"{execution_prefix}/submissions/attempt={prior_attempt}"
                prior_request = self._read_weather_json(f"{prior_prefix}/request.json")
                prior_rejection = self._read_weather_json(f"{prior_prefix}/rejected.json")
                if prior_request is not None and prior_rejection is None:
                    self._mark_weather_manual_recovery(
                        object_name=manual_recovery_name,
                        run_id=run_id,
                        business_date=biz_date.isoformat(),
                        attempt=prior_attempt,
                        reason="prior jobs.run outcome is ambiguous",
                    )
                    raise SoakBoundaryError(
                        "prior jobs.run outcome is ambiguous; day marked for manual recovery"
                    )

            attempt_prefix = f"{execution_prefix}/submissions/attempt={try_number}"
            request_name = f"{attempt_prefix}/request.json"
            rejected_name = f"{attempt_prefix}/rejected.json"
            attempt_request = self._read_weather_json(request_name)
            attempt_rejection = self._read_weather_json(rejected_name)
            if attempt_request is not None:
                if attempt_rejection is not None:
                    raise SoakBoundaryError(
                        "jobs.run was rejected on this task attempt; allow Airflow to retry with a new try_number"
                    )
                self._mark_weather_manual_recovery(
                    object_name=manual_recovery_name,
                    run_id=run_id,
                    business_date=biz_date.isoformat(),
                    attempt=try_number,
                    reason="jobs.run request marker exists without a rejection or execution marker",
                )
                raise SoakBoundaryError(
                    "jobs.run outcome is ambiguous; day marked for manual recovery"
                )

            attempt_request = {
                "run_id": run_id,
                "business_date": biz_date.isoformat(),
                "attempt": try_number,
                "request_id": uuid4().hex,
                "requested_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
            }
            try:
                _create_only_upload_json(
                    self._store(),
                    bucket=self.bucket_name,
                    object_name=request_name,
                    document=attempt_request,
                )
            except SoakBoundaryError:
                if self._read_weather_json(request_name) is not None:
                    self._mark_weather_manual_recovery(
                        object_name=manual_recovery_name,
                        run_id=run_id,
                        business_date=biz_date.isoformat(),
                        attempt=try_number,
                        reason="another task attempt already claimed this jobs.run request",
                    )
                    raise SoakBoundaryError(
                        "weather submission attempt is already claimed; day marked for manual recovery"
                    )
                raise

            # The create-only request marker establishes at-most-once submission for
            # this Airflow try_number before the API call.
            try:
                run_resp = http.post(run_url, headers=headers, json={}, timeout=30)
            except Exception as exc:
                self._mark_weather_manual_recovery(
                    object_name=manual_recovery_name,
                    run_id=run_id,
                    business_date=biz_date.isoformat(),
                    attempt=try_number,
                    reason=f"jobs.run transport outcome is ambiguous ({type(exc).__name__})",
                )
                raise SoakBoundaryError(
                    "jobs.run transport outcome is ambiguous; day marked for manual recovery"
                ) from None

            status_code = int(getattr(run_resp, "status_code", 500))
            if 400 <= status_code < 500:
                rejected_doc = {
                    "run_id": run_id,
                    "business_date": biz_date.isoformat(),
                    "attempt": try_number,
                    "status_code": status_code,
                    "rejected_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
                }
                _create_only_upload_json(
                    self._store(),
                    bucket=self.bucket_name,
                    object_name=rejected_name,
                    document=rejected_doc,
                )
                raise SoakBoundaryError(
                    f"Cloud Run jobs.run was definitely rejected (HTTP {status_code}); retry may submit under the same run intent"
                )
            if status_code >= 500:
                self._mark_weather_manual_recovery(
                    object_name=manual_recovery_name,
                    run_id=run_id,
                    business_date=biz_date.isoformat(),
                    attempt=try_number,
                    reason=f"jobs.run returned ambiguous server status {status_code}",
                )
                raise SoakBoundaryError(
                    f"Cloud Run jobs.run outcome is ambiguous (HTTP {status_code}); day marked for manual recovery"
                )

            try:
                op_body = run_resp.json()
                if not isinstance(op_body, dict):
                    raise TypeError("operation response is not an object")
            except Exception as exc:
                self._mark_weather_manual_recovery(
                    object_name=manual_recovery_name,
                    run_id=run_id,
                    business_date=biz_date.isoformat(),
                    attempt=try_number,
                    reason=f"jobs.run response could not be parsed ({type(exc).__name__})",
                )
                raise SoakBoundaryError(
                    "Cloud Run jobs.run response is ambiguous; day marked for manual recovery"
                ) from None
            op_metadata = op_body.get("metadata") or {}
            if not isinstance(op_metadata, dict):
                op_metadata = {}
            exec_name = str(op_metadata.get("name") or "").strip()
            if not _EXECUTION_NAME_RE.fullmatch(exec_name):
                self._mark_weather_manual_recovery(
                    object_name=manual_recovery_name,
                    run_id=run_id,
                    business_date=biz_date.isoformat(),
                    attempt=try_number,
                    reason="jobs.run returned no valid Execution name in operation metadata",
                )
                raise SoakBoundaryError(
                    "jobs.run response omitted a valid Execution name; day marked for manual recovery"
                )
            launch_doc = {
                "run_id": run_id,
                "business_date": biz_date.isoformat(),
                "execution_name": exec_name,
                "submission_attempt": try_number,
            }
            try:
                # Persist metadata.name immediately, before polling the Execution.
                _create_only_upload_json(
                    self._store(),
                    bucket=self.bucket_name,
                    object_name=launch_name,
                    document=launch_doc,
                )
            except SoakBoundaryError:
                existing_launch = self._read_weather_json(launch_name)
                if not existing_launch or existing_launch.get("execution_name") != exec_name:
                    self._mark_weather_manual_recovery(
                        object_name=manual_recovery_name,
                        run_id=run_id,
                        business_date=biz_date.isoformat(),
                        attempt=try_number,
                        reason="jobs.run succeeded but its Execution name could not be persisted",
                    )
                    raise SoakBoundaryError(
                        "jobs.run succeeded but its Execution marker could not be persisted; day marked for manual recovery"
                    )
        if not _EXECUTION_NAME_RE.fullmatch(exec_name):
            raise SoakBoundaryError(f"Cloud Run jobs.run returned unexpected execution name: {exec_name!r}")

        if launch_doc is None:
            launch_doc = {
                "run_id": run_id,
                "business_date": biz_date.isoformat(),
                "execution_name": exec_name,
            }
            try:
                _create_only_upload_json(
                    self._store(),
                    bucket=self.bucket_name,
                    object_name=launch_name,
                    document=launch_doc,
                )
            except SoakBoundaryError:
                existing_launch = self._read_weather_json(launch_name)
                if not existing_launch or existing_launch.get("execution_name") != exec_name:
                    raise

        exec_url = f"https://run.googleapis.com/v2/{exec_name}"
        deadline = time.monotonic() + 600.0
        terminal_ok = False
        while time.monotonic() < deadline:
            exec_resp = http.get(exec_url, headers=headers, timeout=20)
            if getattr(exec_resp, "status_code", 500) >= 400:
                raise SoakBoundaryError(f"Cloud Run executions.get failed ({getattr(exec_resp, 'status_code', 'err')})")
            edata = exec_resp.json()
            conditions = edata.get("conditions") or []
            completed = next((c for c in conditions if c.get("type") == "Completed"), None)
            if completed is not None:
                state = str(completed.get("state") or "")
                if state == "CONDITION_SUCCEEDED":
                    terminal_ok = True
                    break
                if state == "CONDITION_FAILED":
                    raise SoakBoundaryError(
                        f"weather Cloud Run execution failed: {completed.get('message') or exec_name}"
                    )
            if edata.get("completionTime") and int(edata.get("succeededCount", 0) or 0) >= 1 and int(edata.get("failedCount", 0) or 0) == 0:
                terminal_ok = True
                break
            time.sleep(5.0)
        if not terminal_ok:
            raise SoakBoundaryError(f"weather Cloud Run execution {exec_name} timed out")

        weather_table = f"{self.project_id}.m_soak_raw.weather_landing"
        rows_cnt, w_billed, w_slots, w_jid = self._run_bq_query(
            f"SELECT COUNT(*) AS cnt FROM `{weather_table}` WHERE observation_date = DATE('{obs_date.isoformat()}') AND business_date = DATE('{biz_date.isoformat()}')"
        )
        weather_rows = int(rows_cnt[0]["cnt"]) if rows_cnt else 0
        evaluate_pre_materialization_scalar(weather_rows, source_name="weather_cloud_run")
        return {
            **spec,
            "stage": "weather_cloud_run",
            "job_name": job_name,
            "execution_name": exec_name,
            "observation_date": obs_date.isoformat(),
            "dispatch_manifest_uri": f"gs://{self.bucket_name}/{dispatch_name}",
            "weather_rows": weather_rows,
            "expected_controls": {"weather_rows": len(WEATHER_PROVINCES)},
            "job_id": exec_name,
            "job_ids": [exec_name, w_jid],
            "billed_bytes": w_billed,
            "slot_ms": w_slots,
            "status": "LIVE_READY",
        }

    def run_dbt_soak_candidate(
        self, spec: dict[str, Any], upstreams: list[dict[str, Any]]
    ) -> dict[str, Any]:
        from dataforge.soak.adapters import MockSoakBoundaries

        raw_envelope = spec.get("run_envelope")
        envelope: dict[str, Any] = raw_envelope if isinstance(raw_envelope, dict) else {}
        raw_dbt_vars = envelope.get("dbt_vars") or spec.get("dbt_vars")
        dbt_vars: dict[str, Any] = dict(raw_dbt_vars) if isinstance(raw_dbt_vars, dict) else {}
        ds = (
            dbt_vars.get("ds")
            or spec.get("ds")
            or envelope.get("ds")
            or spec.get("logical_date")
            or envelope.get("logical_date")
        )
        if not ds or not str(ds).strip():
            raise ValueError(
                "live dbt candidate build requires ds or logical_date in the run envelope"
            )
        cli_vars = {
            **dbt_vars,
            "ds": str(ds).strip(),
            "soak_t0_date": self.soak_start_date,
        }

        summary = MockSoakBoundaries._aggregate_upstreams(spec, upstreams)
        actual_controls = summary["actual_controls"]
        evaluate_pre_materialization_scalar(
            int(actual_controls["commerce_orders"]), source_name="dbt_soak_commerce_orders"
        )
        evaluate_pre_materialization_scalar(
            int(actual_controls["weather_rows"]), source_name="dbt_soak_weather_landing"
        )

        target_path = self.dbt_project_dir / "target"
        metadata_table = f"{self.project_id}.m_soak_dq.run_metadata"
        self._ensure_table(metadata_table, self._run_metadata_schema(), partition_field="logical_date")
        dbt_env = {
            **os.environ,
            "DBT_DATAFORGE_PROJECT_ID": self.project_id,
            "DBT_DATAFORGE_LOCATION": self.region,
            "DBT_PROFILES_DIR": str(self.dbt_profiles_dir),
            "DBT_TARGET_PATH": str(target_path),
            "DATAFORGE_DQ_RESULTS_ENABLED": "false",
        }
        cmd = [
            self.dbt_bin,
            "build",
            "--project-dir",
            str(self.dbt_project_dir),
            "--profiles-dir",
            str(self.dbt_profiles_dir),
            "--target-path",
            str(target_path),
            "--target",
            "soak",
            "--selector",
            "m5_soak",
            "--vars",
            json.dumps(cli_vars, sort_keys=True),
        ]
        if self._dbt_runner is not None:
            rc, stdout, stderr, run_results = self._dbt_runner(cmd, dbt_env, target_path)
        else:
            proc = subprocess.run(cmd, env=dbt_env, capture_output=True, text=True, check=False, timeout=900)
            rc, stdout, stderr = proc.returncode, proc.stdout, proc.stderr
            rr_path = target_path / "run_results.json"
            run_results = json.loads(rr_path.read_text(encoding="utf-8")) if rr_path.is_file() else {}
        if rc != 0:
            raise SoakBoundaryError(f"dbt build --target soak failed (rc={rc}): {(stderr or stdout)[-400:]}")

        job_ids: list[str] = list(summary["job_ids"])
        billed_bytes = 0
        slot_ms = 0
        for item in upstreams:
            if isinstance(item, dict):
                billed_bytes += int(item.get("billed_bytes", 0) or 0)
                slot_ms += int(item.get("slot_ms", 0) or 0)
        for res in run_results.get("results", []):
            if not isinstance(res, dict):
                continue
            relation_name = res.get("relation_name")
            if isinstance(relation_name, str) and relation_name.strip():
                clean_relation = parse_soak_relation_name(relation_name, project_id=self.project_id)
                self._set_r_expiration(clean_relation)
            ar = res.get("adapter_response") or {}
            if isinstance(ar, dict):
                if ar.get("job_id"):
                    job_ids.append(str(ar["job_id"]))
                billed_bytes += int(ar.get("bytes_billed", 0) or 0)
                slot_ms += int(ar.get("slot_ms", 0) or 0)

        cand_mart_table = f"{self.project_id}.m_soak_marts.cand_mart_soak_commerce_weather_daily"
        consumer_mart_table = f"{self.project_id}.m_soak_marts.mart_soak_commerce_weather_daily"
        content_hash, hash_billed, hash_slots, hash_job_id = self._query_content_hash(cand_mart_table)
        candidate_table, copy_job_id, candidate_hash_billed, candidate_hash_slots, candidate_hash_job_id = (
            self._materialize_wap_candidate(cand_mart_table, content_hash)
        )
        job_ids.extend(job_id for job_id in (hash_job_id, copy_job_id, candidate_hash_job_id) if job_id)
        billed_bytes += hash_billed + candidate_hash_billed
        slot_ms += hash_slots + candidate_hash_slots

        estimated_cost_usd = round((billed_bytes / (1024**4)) * 6.25, 6)
        return {
            **spec,
            "stage": "dbt_candidate_build",
            "target": "soak",
            "dbt_status": "PASS",
            "expected_controls": summary["expected_controls"],
            "actual_controls": actual_controls,
            "layer_counts": summary["layer_counts"],
            "job_ids": job_ids,
            "billed_bytes": billed_bytes,
            "slot_ms": slot_ms,
            "estimated_cost_usd": estimated_cost_usd,
            "content_hash": content_hash,
            "cand_mart_table": cand_mart_table,
            "mart_table": consumer_mart_table,
            "candidate_table": candidate_table,
        }

    def evaluate_dq_gates(
        self, spec: dict[str, Any], dbt_build: dict[str, Any]
    ) -> dict[str, Any]:
        from google.cloud import bigquery

        orders_table = f"{self.project_id}.m_soak_raw.commerce_orders"
        payments_table = f"{self.project_id}.m_soak_raw.commerce_payment_events"
        weather_table = f"{self.project_id}.m_soak_raw.weather_landing"
        dq_table = f"{self.project_id}.m_soak_dq.dq_results"
        checkpoint_table = f"{self.project_id}.m_soak_dq.commerce_checkpoints"
        candidate_table = str(dbt_build.get("candidate_table") or "")
        if not candidate_table:
            raise SoakBoundaryError("DQ gates require the materialized M5 WAP candidate table")
        for table_id in (orders_table, payments_table, weather_table, dq_table, checkpoint_table, candidate_table):
            validate_soak_table_id(table_id, project_id=self.project_id)

        expected_schema = {
            orders_table: {
                "order_id": "STRING", "customer_id": "STRING", "order_date": "DATE",
                "province_id": "STRING", "status": "STRING", "order_net_amount": "NUMERIC",
                "is_deleted": "BOOL", "change_seq": "INT64", "source_updated_at": "TIMESTAMP",
            },
            payments_table: {
                "payment_id": "STRING", "order_id": "STRING", "payment_date": "DATE",
                "amount": "NUMERIC", "status": "STRING", "method": "STRING",
                "is_deleted": "BOOL", "change_seq": "INT64",
            },
            weather_table: {
                "province_id": "STRING", "observation_date": "DATE", "business_date": "DATE",
                "precipitation_mm": "FLOAT64", "temp_max_c": "FLOAT64", "source": "STRING",
                "model": "STRING", "request_id": "STRING", "source_sha256": "STRING",
                "manifest_uri": "STRING", "manifest_generation": "INT64", "landed_at": "TIMESTAMP",
            },
        }

        def schema_matches(table_id: str, expected: dict[str, str]) -> bool:
            actual_fields = {
                field.name: str(field.field_type).upper()
                for field in self._bq().get_table(table_id).schema
            }
            aliases = {"INTEGER": "INT64", "BOOLEAN": "BOOL", "FLOAT": "FLOAT64"}
            return all(
                aliases.get(actual_fields.get(name, ""), actual_fields.get(name, "")) == field_type
                for name, field_type in expected.items()
            )

        schema_ok = all(schema_matches(table_id, fields) for table_id, fields in expected_schema.items())
        dq_schema = [
            bigquery.SchemaField("run_id", "STRING", mode="REQUIRED"),
            bigquery.SchemaField("check_id", "STRING", mode="REQUIRED"),
            bigquery.SchemaField("layer", "STRING", mode="REQUIRED"),
            bigquery.SchemaField("severity", "STRING", mode="REQUIRED"),
            bigquery.SchemaField("status", "STRING", mode="REQUIRED"),
            bigquery.SchemaField("observed", "STRING"),
            bigquery.SchemaField("threshold", "STRING"),
            bigquery.SchemaField("failing_rows", "INT64", mode="REQUIRED"),
            bigquery.SchemaField("contract_version", "STRING", mode="REQUIRED"),
            bigquery.SchemaField("ts", "TIMESTAMP", mode="REQUIRED"),
        ]
        self._ensure_table(dq_table, dq_schema, partition_field="ts", clustering_fields=["check_id", "layer", "severity"])

        dup_rows, d_billed, d_slots, d_jid = self._run_bq_query(
            f"""
            SELECT COUNT(*) AS dup_cnt FROM (
              SELECT order_id FROM `{orders_table}` GROUP BY order_id HAVING COUNT(*) > 1
            )
            """
        )
        dup_count = int(dup_rows[0]["dup_cnt"]) if dup_rows else 0

        mart_dup_rows, md_billed, md_slots, md_jid = self._run_bq_query(
            f"""
            SELECT COUNT(*) AS dup_cnt FROM (
              SELECT order_date, province_id
              FROM `{candidate_table}`
              GROUP BY order_date, province_id
              HAVING COUNT(*) > 1
            )
            """
        )
        mart_dup_count = int(mart_dup_rows[0]["dup_cnt"]) if mart_dup_rows else 0

        cursor_rows, c_billed, c_slots, c_jid = self._run_bq_query(
            f"""
            SELECT
              GREATEST(
                COALESCE((SELECT MAX(change_seq) FROM `{orders_table}`), 0),
                COALESCE((SELECT MAX(change_seq) FROM `{payments_table}`), 0)
              ) AS raw_max_seq,
              COALESCE((SELECT MAX(committed_seq) FROM `{checkpoint_table}`), 0) AS committed_seq
            """
        )
        cursor_ok = bool(cursor_rows) and int(cursor_rows[0]["raw_max_seq"]) <= int(cursor_rows[0]["committed_seq"])

        business_date = date.fromisoformat(str(spec["business_date"]))
        reconciliation_rows, r_billed, r_slots, r_jid = self._run_bq_query(
            f"""
            WITH source_rows AS (
              SELECT COUNT(*) AS order_count, COALESCE(SUM(order_net_amount), 0) AS net_sales_vnd
              FROM `{orders_table}`
              WHERE order_date = DATE('{business_date.isoformat()}') AND NOT is_deleted
            ), mart_rows AS (
              SELECT COALESCE(SUM(order_count), 0) AS order_count,
                     COALESCE(SUM(net_sales_vnd), 0) AS net_sales_vnd
              FROM `{candidate_table}`
              WHERE order_date = DATE('{business_date.isoformat()}')
            )
            SELECT source_rows.order_count AS source_order_count,
                   mart_rows.order_count AS mart_order_count,
                   source_rows.net_sales_vnd AS source_net_sales_vnd,
                   mart_rows.net_sales_vnd AS mart_net_sales_vnd
            FROM source_rows CROSS JOIN mart_rows
            """
        )
        reconciliation = reconciliation_rows[0] if reconciliation_rows else {}
        source_order_count = int(reconciliation.get("source_order_count", 0) or 0)
        mart_order_count = int(reconciliation.get("mart_order_count", 0) or 0)
        sales_equal = reconcile_typed_equality(
            Decimal(str(reconciliation.get("source_net_sales_vnd", 0) or 0)),
            Decimal(str(reconciliation.get("mart_net_sales_vnd", 0) or 0)),
        )
        g2_reconciled = source_order_count == mart_order_count and sales_equal

        expected = dbt_build.get("expected_controls") or {"commerce_orders": 0, "weather_rows": 0}
        actual = dbt_build.get("actual_controls") or {"commerce_orders": 0, "weather_rows": 0}
        commerce_ok = reconcile_typed_equality(
            int(actual.get("commerce_orders", 0)), int(expected.get("commerce_orders", 0))
        )
        weather_ok = reconcile_typed_equality(
            int(actual.get("weather_rows", 0)), int(expected.get("weather_rows", 0))
        )

        checks: list[GateCheckOutcome] = [
            GateCheckOutcome(
                check_id="SAFETY_PROTECTED_DATASET",
                passed=True,
                category="ENFORCED_SAFETY",
                detail="All live boundary table IDs passed the m_soak_* project and dataset allowlist.",
            ),
            GateCheckOutcome(
                check_id="SAFETY_TYPE_DRIFT",
                passed=schema_ok,
                category="ENFORCED_SAFETY",
                detail="m_soak_raw commerce and weather columns match their typed landing contracts.",
            ),
            GateCheckOutcome(
                check_id="SAFETY_CURSOR_CONFLICT",
                passed=cursor_ok,
                category="ENFORCED_SAFETY",
                detail=f"committed_seq={cursor_rows[0]['committed_seq'] if cursor_rows else 'missing'}",
            ),
            GateCheckOutcome(
                check_id="SAFETY_EMPTY_SOURCE",
                passed=(
                    int(actual.get("commerce_orders", 0)) > 0
                    and int(actual.get("weather_rows", 0)) > 0
                    and mart_order_count > 0
                ),
                category="ENFORCED_SAFETY",
                detail=f"actual={actual} mart_orders={mart_order_count}",
            ),
            GateCheckOutcome(
                check_id="SAFETY_DUPLICATE_PK",
                passed=dup_count == 0 and mart_dup_count == 0,
                category="ENFORCED_SAFETY",
                detail=f"raw_dup_count={dup_count} mart_dup_count={mart_dup_count}",
            ),
            GateCheckOutcome(
                check_id="G0_RAW_SCHEMA_CONTRACT",
                passed=schema_ok,
                category="ENFORCED_SAFETY",
                detail="m_soak_raw required commerce and weather fields match their contracts.",
            ),
            GateCheckOutcome(
                check_id="G1_COMMERCE_CONTROLS",
                passed=commerce_ok,
                category="SHADOW_ADVISORY",
                detail=f"expected={expected['commerce_orders']} actual={actual['commerce_orders']}",
            ),
            GateCheckOutcome(
                check_id="G1_WEATHER_COMPLETENESS",
                passed=weather_ok,
                category="SHADOW_ADVISORY",
                detail=f"expected={expected['weather_rows']} actual={actual['weather_rows']}",
            ),
            GateCheckOutcome(
                check_id="G2_MART_RECONCILIATION",
                passed=g2_reconciled,
                category="ENFORCED_SAFETY",
                detail=f"source_orders={source_order_count} mart_orders={mart_order_count} net_sales_match={sales_equal}",
            ),
        ]
        raw_envelope = spec.get("run_envelope")
        envelope: dict[str, Any] = raw_envelope if isinstance(raw_envelope, dict) else {}
        dq_mode = str(
            envelope.get("dq_mode") or spec.get("dq_mode") or dbt_build.get("dq_mode") or "enforce"
        )
        verdicts = classify_gate_verdicts(checks, dq_mode=dq_mode)

        def _failing_rows(check: GateCheckOutcome) -> int:
            if check.passed:
                return 0
            if check.check_id == "SAFETY_DUPLICATE_PK":
                return max(1, dup_count + mart_dup_count)
            return 1

        dq_rows: list[DQResult] = [
            make_result(
                run_id=str(spec["run_id"]),
                check_id=chk.check_id,
                layer=("G1" if chk.check_id.startswith("G1_") else ("G2" if chk.check_id.startswith("G2_") else "G0")),
                severity="P1" if chk.category == "ENFORCED_SAFETY" else "P2",
                status="PASS" if chk.passed else ("FAIL" if chk.category == "ENFORCED_SAFETY" else "WARN"),
                observed={"detail": chk.detail},
                threshold={"expected": expected},
                failing_rows=_failing_rows(chk),
                contract_version="1.0.0",
            )
            for chk in checks
        ]
        dq_jid = self._load_json_into_table(
            dq_table, [r.as_row() for r in dq_rows], dq_schema, write_disposition="WRITE_APPEND"
        )
        if verdicts["publication_blocked"]:
            _create_only_upload_json(
                self._store(),
                bucket=self.bucket_name,
                object_name=f"quarantine/{spec['run_id']}/gate_failure_{uuid4().hex[:8]}.json",
                document={"run_id": spec["run_id"], "verdicts": verdicts},
            )
        total_billed = int(dbt_build.get("billed_bytes", 0)) + d_billed + md_billed + c_billed + r_billed
        total_slots = int(dbt_build.get("slot_ms", 0)) + d_slots + md_slots + c_slots + r_slots
        return {
            **spec,
            "stage": "dq_gates_enforce",
            **verdicts,
            "gate_verdicts": {
                c.check_id: (
                    "PASS" if c.passed else ("FAIL" if c.category == "ENFORCED_SAFETY" else "WARN")
                )
                for c in checks
            },
            "expected_controls": expected,
            "actual_controls": actual,
            "layer_counts": dbt_build.get("layer_counts"),
            "job_ids": [*list(dbt_build.get("job_ids") or []), d_jid, md_jid, c_jid, r_jid, dq_jid],
            "billed_bytes": total_billed,
            "slot_ms": total_slots,
            "estimated_cost_usd": round((total_billed / (1024**4)) * 6.25, 6),
            "content_hash": dbt_build.get("content_hash"),
            "cand_mart_table": dbt_build.get("cand_mart_table"),
            "mart_table": dbt_build.get("mart_table"),
            "candidate_table": candidate_table,
        }

    def publish_wap(self, spec: dict[str, Any], gate_result: dict[str, Any]) -> dict[str, Any]:
        """Publish consumer mart via convergent WRITE_TRUNCATE copy then pointer MERGE."""
        if (
            gate_result.get("publication_blocked") is True
            or str(gate_result.get("enforced_safety_verdict") or "").upper() == "FAIL"
        ):
            raise SoakBoundaryError(
                "WAP publication aborted: safety/blocking DQ check failed; last-good pointer preserved"
            )
        from google.cloud import bigquery

        pointer_table = f"{self.project_id}.m_soak_marts.wap_publication_pointer"
        pointer_schema = [
            bigquery.SchemaField("pointer_key", "STRING", mode="REQUIRED"),
            bigquery.SchemaField("run_id", "STRING", mode="REQUIRED"),
            bigquery.SchemaField("business_date", "DATE", mode="REQUIRED"),
            bigquery.SchemaField("content_hash", "STRING", mode="REQUIRED"),
            bigquery.SchemaField("publication_version", "STRING", mode="REQUIRED"),
            bigquery.SchemaField("candidate_table", "STRING", mode="NULLABLE"),
            bigquery.SchemaField("published_at", "TIMESTAMP", mode="REQUIRED"),
        ]
        pointer = self._ensure_table(pointer_table, pointer_schema)
        pointer_fields = list(pointer.schema or [])
        if not any(field.name == "candidate_table" for field in pointer_fields):
            pointer.schema = [*pointer_fields, bigquery.SchemaField("candidate_table", "STRING", mode="NULLABLE")]
            self._bq().update_table(pointer, ["schema"])

        existing_rows, _, _, _ = self._run_bq_query(
            f"""
            SELECT run_id, CAST(business_date AS STRING) AS business_date, content_hash,
                   publication_version, candidate_table, CAST(published_at AS STRING) AS published_at
            FROM `{pointer_table}`
            WHERE pointer_key = 'm_soak_marts'
            LIMIT 1
            """
        )
        existing_cp: WapCheckpointState | None = None
        if existing_rows:
            r0 = existing_rows[0]
            existing_cp = WapCheckpointState(
                run_id=str(r0["run_id"]),
                business_date=str(r0["business_date"]),
                content_hash=str(r0["content_hash"]),
                publication_version=str(r0["publication_version"]),
                published=True,
            )

        content_hash = str(gate_result.get("content_hash") or "")
        candidate_table = str(gate_result.get("candidate_table") or "")
        consumer_mart_table = str(
            gate_result.get("mart_table")
            or f"{self.project_id}.m_soak_marts.mart_soak_commerce_weather_daily"
        )
        if not re.fullmatch(r"[0-9a-f]{64}", content_hash):
            raise SoakBoundaryError("WAP requires the validated mart content hash")
        for table_id in (candidate_table, consumer_mart_table):
            validate_soak_table_id(table_id, project_id=self.project_id)
        next_version = f"v{content_hash[:24]}"
        updated_cp, action = apply_wap_publication_or_noop(
            existing_checkpoint=existing_cp,
            run_id=str(spec["run_id"]),
            business_date=str(spec["business_date"]),
            content_hash=content_hash,
            gate_summary=gate_result,
            next_version=next_version,
        )
        job_ids = list(gate_result.get("job_ids") or [])
        billed = int(gate_result.get("billed_bytes", 0))
        slots = int(gate_result.get("slot_ms", 0))
        published_at = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
        published_candidate = candidate_table
        if action == "PUBLISHED":
            stage_ptr = f"{self.project_id}.m_soak_marts._ptr_stage_{uuid4().hex[:12]}"
            self._ensure_table(
                stage_ptr, pointer_schema, expiration=self.r_expiration
            )
            try:
                # Stage the pointer row before copying to the consumer mart so only the
                # pointer MERGE transaction remains after the copy; stale pointer hashes
                # converge via idempotent WRITE_TRUNCATE re-copy on retry.
                self._load_json_into_table(
                    stage_ptr,
                    [
                        {
                            "pointer_key": "m_soak_marts",
                            "run_id": updated_cp.run_id,
                            "business_date": updated_cp.business_date,
                            "content_hash": updated_cp.content_hash,
                            "publication_version": updated_cp.publication_version,
                            "candidate_table": candidate_table,
                            "published_at": published_at,
                        }
                    ],
                    pointer_schema,
                    write_disposition="WRITE_TRUNCATE",
                )
                mart_promote_jid = self._copy_table_safe(
                    candidate_table,
                    consumer_mart_table,
                    write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
                )
                if mart_promote_jid:
                    job_ids.append(mart_promote_jid)
                tx_sql = f"""
                BEGIN TRANSACTION;
                MERGE `{pointer_table}` AS target
                USING `{stage_ptr}` AS src
                ON target.pointer_key = src.pointer_key
                WHEN MATCHED THEN UPDATE SET
                  run_id = src.run_id,
                  business_date = src.business_date,
                  content_hash = src.content_hash,
                  publication_version = src.publication_version,
                  candidate_table = src.candidate_table,
                  published_at = src.published_at
                WHEN NOT MATCHED THEN INSERT (
                  pointer_key, run_id, business_date, content_hash, publication_version, candidate_table, published_at
                ) VALUES (
                  src.pointer_key, src.run_id, src.business_date, src.content_hash, src.publication_version,
                  src.candidate_table, src.published_at
                );
                COMMIT TRANSACTION;
                """
                _, p_billed, p_slots, p_jid = self._run_bq_query(tx_sql)
                job_ids.append(p_jid)
                billed += p_billed
                slots += p_slots
            finally:
                self._bq().delete_table(stage_ptr, not_found_ok=True)
        elif existing_rows:
            published_at = str(existing_rows[0]["published_at"])
            published_candidate = str(existing_rows[0]["candidate_table"] or candidate_table)

        return {
            **spec,
            "stage": "wap_publish",
            "status": "SUCCESS",
            "wap_action": action,
            "publication_version": updated_cp.publication_version,
            "candidate_table": published_candidate,
            "published_at": published_at,
            "published": True,
            "completeness_ok": True,
            "expected_controls": gate_result.get("expected_controls"),
            "actual_controls": gate_result.get("actual_controls"),
            "layer_counts": gate_result.get("layer_counts"),
            "gate_verdicts": gate_result.get("gate_verdicts"),
            "job_ids": job_ids,
            "billed_bytes": billed,
            "slot_ms": slots,
            "estimated_cost_usd": round((billed / (1024**4)) * 6.25, 6),
            "enforced_safety_verdict": gate_result.get("enforced_safety_verdict", "PASS"),
            "shadow_dq_verdict": gate_result.get("shadow_dq_verdict", "PASS"),
        }

    def persist_run_metadata(
        self, spec: dict[str, Any], publish_result: dict[str, Any] | None
    ) -> dict[str, Any]:
        run_envelope = spec.get("run_envelope")
        envelope = dict(run_envelope) if isinstance(run_envelope, dict) else dict(spec)
        upstream_status = spec.get("upstream_status")
        upstream_error = spec.get("upstream_error")
        published_flag = bool((publish_result or {}).get("published", False))
        expected_controls = {
            "commerce_orders": int(((publish_result or {}).get("expected_controls") or envelope.get("expected_controls") or {}).get("commerce_orders", 0)),
            "weather_rows": int(((publish_result or {}).get("expected_controls") or envelope.get("expected_controls") or {}).get("weather_rows", 0)),
        }
        actual_controls = {
            "commerce_orders": int(((publish_result or {}).get("actual_controls") or {}).get("commerce_orders", 0)),
            "weather_rows": int(((publish_result or {}).get("actual_controls") or {}).get("weather_rows", 0)),
        }
        if upstream_status in {"FAILED", "TIMEOUT"}:
            status = str(upstream_status)
            completeness_ok = False
            enforced_safety = "FAIL"
            shadow_dq = str((publish_result or {}).get("shadow_dq_verdict", "FAIL"))
            publication_version = str((publish_result or {}).get("publication_version") or "unpublished")
            published_at = (publish_result or {}).get("published_at")
            error_msg = str(upstream_error or "upstream stage failed")[:512]
        else:
            status = str((publish_result or {}).get("status") or "SUCCESS")
            completeness_ok = bool((publish_result or {}).get("completeness_ok", True))
            enforced_safety = str((publish_result or {}).get("enforced_safety_verdict", "PASS"))
            shadow_dq = str((publish_result or {}).get("shadow_dq_verdict", "PASS"))
            publication_version = str((publish_result or {}).get("publication_version") or f"v-{spec['run_id'][:8]}")
            published_at = (publish_result or {}).get("published_at")
            error_msg = None

        now_str = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
        attempt = int(spec.get("attempt") or envelope.get("attempt") or 1)
        layer_counts = dict((publish_result or {}).get("layer_counts") or {"raw": 0, "core": 0, "marts": 0, "dq": 0})
        gate_verdicts = dict(
            (publish_result or {}).get("gate_verdicts")
            or spec.get("upstream_gate_verdicts")
            or {"status": status}
        )
        job_ids = list((publish_result or {}).get("job_ids") or [])
        billed_bytes = int((publish_result or {}).get("billed_bytes", 0))
        slot_ms = int((publish_result or {}).get("slot_ms", 0))
        est_cost = float((publish_result or {}).get("estimated_cost_usd", round((billed_bytes / (1024**4)) * 6.25, 6)))
        head_sha = str(envelope.get("head_sha") or os.environ.get("DATAFORGE_HEAD_SHA", "")).strip()
        image_digest = str(envelope.get("image_digest") or os.environ.get("DATAFORGE_IMAGE_DIGEST", "")).strip()
        if envelope.get("dry_run", spec.get("dry_run")) is False and (
            not re.fullmatch(r"[0-9a-f]{40}", head_sha)
            or not re.fullmatch(r"sha256:[0-9a-f]{64}", image_digest)
        ):
            raise SoakBoundaryError("live run metadata requires the VM-provided head SHA and image digest")

        record: dict[str, Any] = {
            "run_id": str(spec["run_id"]),
            "attempt": attempt,
            "dag_run_id": str(spec["dag_run_id"]),
            "logical_date": str(spec["logical_date"]),
            "business_date": str(spec["business_date"]),
            "run_classification": str(envelope.get("run_classification", "SCHEDULED")),
            "slo_qualifying": bool(envelope.get("slo_qualifying", True)),
            "is_late_recovery": bool(envelope.get("is_late_recovery", False)),
            "started_at": str(envelope.get("started_at") or now_str),
            "ended_at": now_str,
            "published_at": published_at,
            "slo_deadline_utc": envelope.get("slo_deadline_utc"),
            "completeness_ok": completeness_ok,
            "layer_counts_json": json.dumps(layer_counts, sort_keys=True),
            "expected_controls_json": json.dumps(expected_controls, sort_keys=True),
            "actual_controls_json": json.dumps(actual_controls, sort_keys=True),
            "gate_verdicts_json": json.dumps(gate_verdicts, sort_keys=True),
            "job_ids_json": json.dumps(job_ids, sort_keys=True),
            "enforced_safety_verdict": enforced_safety,
            "shadow_dq_verdict": shadow_dq,
            "publication_version": publication_version,
            "status": status,
            "error": error_msg,
            "billed_bytes": billed_bytes,
            "slot_ms": slot_ms,
            "head_sha": head_sha or "local-dry-run",
            "image_digest": image_digest or "local-dry-run",
            "contract_version": "1.0.0",
            "estimated_cost_usd": est_cost,
        }

        meta_table = f"{self.project_id}.m_soak_dq.run_metadata"
        meta_schema = self._run_metadata_schema()
        self._ensure_table(meta_table, meta_schema, partition_field="logical_date")
        stage_meta = f"{self.project_id}.m_soak_dq._meta_stage_{uuid4().hex[:12]}"
        self._ensure_table(
            stage_meta, meta_schema, expiration=self.r_expiration
        )
        try:
            self._load_json_into_table(stage_meta, [record], meta_schema, write_disposition="WRITE_TRUNCATE")
            merge_cols = [f.name for f in meta_schema]
            update_assignments = ", ".join(f"{c} = src.{c}" for c in merge_cols if c not in {"run_id", "attempt"})
            insert_cols = ", ".join(merge_cols)
            insert_vals = ", ".join(f"src.{c}" for c in merge_cols)
            _, meta_billed, meta_slots, meta_merge_id = self._run_bq_query(
                f"""
                MERGE `{meta_table}` AS target
                USING `{stage_meta}` AS src
                ON target.run_id = src.run_id AND target.attempt = src.attempt
                WHEN MATCHED THEN UPDATE SET {update_assignments}
                WHEN NOT MATCHED THEN INSERT ({insert_cols}) VALUES ({insert_vals})
                """
            )
            job_ids.append(meta_merge_id)
            billed_bytes += meta_billed
            slot_ms += meta_slots

            # Refresh the fixed-denominator SLO mart after this attempt's row is
            # present, so the daily chart does not lag the live smoke by one run.
            target_path = self.dbt_project_dir / "target"
            dbt_env = {
                **os.environ,
                "DBT_DATAFORGE_PROJECT_ID": self.project_id,
                "DBT_DATAFORGE_LOCATION": self.region,
                "DBT_PROFILES_DIR": str(self.dbt_profiles_dir),
                "DBT_TARGET_PATH": str(target_path),
                "DATAFORGE_DQ_RESULTS_ENABLED": "false",
            }
            slo_cmd = [
                self.dbt_bin,
                "run",
                "--project-dir",
                str(self.dbt_project_dir),
                "--profiles-dir",
                str(self.dbt_profiles_dir),
                "--target-path",
                str(target_path),
                "--target",
                "soak",
                "--select",
                "mart_ops_slo_daily",
                "--vars",
                json.dumps({"soak_t0_date": self.soak_start_date}),
            ]
            if self._dbt_runner is not None:
                slo_rc, slo_stdout, slo_stderr, slo_results = self._dbt_runner(slo_cmd, dbt_env, target_path)
            else:
                slo_proc = subprocess.run(
                    slo_cmd,
                    env=dbt_env,
                    capture_output=True,
                    text=True,
                    check=False,
                    timeout=900,
                )
                slo_rc, slo_stdout, slo_stderr = slo_proc.returncode, slo_proc.stdout, slo_proc.stderr
                slo_results_path = target_path / "run_results.json"
                slo_results = json.loads(slo_results_path.read_text(encoding="utf-8")) if slo_results_path.is_file() else {}
            if slo_rc != 0:
                raise SoakBoundaryError(
                    f"dbt run mart_ops_slo_daily failed (rc={slo_rc}): {(slo_stderr or slo_stdout)[-400:]}"
                )
            slo_job_ids: list[str] = []
            for result in slo_results.get("results", []):
                if not isinstance(result, dict):
                    continue
                relation_name = result.get("relation_name")
                if isinstance(relation_name, str) and relation_name.strip():
                    clean_relation = parse_soak_relation_name(relation_name, project_id=self.project_id)
                    self._set_r_expiration(clean_relation)
                adapter_response = result.get("adapter_response") or {}
                if isinstance(adapter_response, dict):
                    if adapter_response.get("job_id"):
                        slo_job_ids.append(str(adapter_response["job_id"]))
                    billed_bytes += int(adapter_response.get("bytes_billed", 0) or 0)
                    slot_ms += int(adapter_response.get("slot_ms", 0) or 0)
            record["job_ids_json"] = json.dumps([*job_ids, *slo_job_ids], sort_keys=True)
            record["billed_bytes"] = billed_bytes
            record["slot_ms"] = slot_ms
            record["estimated_cost_usd"] = est_cost = round((billed_bytes / (1024**4)) * 6.25, 6)
            record["ended_at"] = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
            self._load_json_into_table(stage_meta, [record], meta_schema, write_disposition="WRITE_TRUNCATE")
            self._run_bq_query(
                f"""
                MERGE `{meta_table}` AS target
                USING `{stage_meta}` AS src
                ON target.run_id = src.run_id AND target.attempt = src.attempt
                WHEN MATCHED THEN UPDATE SET {update_assignments}
                WHEN NOT MATCHED THEN INSERT ({insert_cols}) VALUES ({insert_vals})
                """
            )
        finally:
            self._bq().delete_table(stage_meta, not_found_ok=True)

        return {
            **record,
            "destination": "m_soak_dq.run_metadata",
            "published": published_flag,
            "dq_mode": str(envelope.get("dq_mode") or spec.get("dq_mode") or "enforce"),
            "dry_run": bool(envelope.get("dry_run", spec.get("dry_run", False))),
        }

    def notify_status(self, metadata: dict[str, Any] | None) -> dict[str, Any]:
        sink = self._cloud_logging_sink or CloudLoggingEventSink(
            project=self.project_id,
            log_name=f"dataforge-m5-{self.run_token}",
        )
        if metadata is None:
            payload = build_soak_log_payload(
                event_type="DQ_GATE_FAILED",
                severity="P1",
                run_id=None,
                status="FAILED",
                notified=True,
                failure_scope="MISSING_RUN_METADATA",
            )
            emit_soak_structured_log(payload, dry_run=False, cloud_sink=sink, raise_on_cloud_error=True)
            raise SoakBoundaryError("Live notifier received empty metadata after upstream failure")

        status = str(metadata.get("status", ""))
        try_num = metadata.get("attempt") or metadata.get("try_number") or 1
        if status in {"FAILED", "TIMEOUT"}:
            payload = build_soak_log_payload(
                event_type="DQ_GATE_FAILED",
                severity="P1",
                run_id=metadata.get("run_id"),
                try_number=try_num,
                status=status,
                error=metadata.get("error"),
                notified=True,
                failure_scope="UPSTREAM_RUN_FAILED",
            )
            emit_soak_structured_log(payload, dry_run=False, cloud_sink=sink, raise_on_cloud_error=True)
            raise SoakBoundaryError(
                f"soak DAG run ended in {status}: {metadata.get('error') or 'upstream failure'}"
            )

        payload = build_soak_log_payload(
            event_type="SOAK_HEARTBEAT",
            severity="INFO",
            run_id=metadata.get("run_id"),
            try_number=try_num,
            status=status or "SUCCESS",
            notified=True,
            cloud_logged=True,
            cloud_writes=1,
        )
        emit_soak_structured_log(payload, dry_run=False, cloud_sink=sink, raise_on_cloud_error=True)
        return payload
