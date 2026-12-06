"""Isolated M5 soak Open-Meteo -> GCS Bronze -> BigQuery landing Cloud Run job.

Reads only DATAFORGE_SOAK_* configuration, writes create-only objects to the
isolated M5 transport bucket, and idempotently lands typed rows into
m_soak_raw.weather_landing with an explicit R table expiration. Never takes
per-run CLI overrides when invoked via Cloud Run run.jobs.run.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import math
import os
import re
import sys
from collections.abc import Callable
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any
from uuid import uuid4
from zoneinfo import ZoneInfo

import pyarrow as pa
import pyarrow.parquet as pq

from dataforge.weather import (
    API,
    CITY_LOCATIONS,
    DAILY_FIELDS,
    MODEL,
    TIMEZONE,
    fetch,
)

WEATHER_SOURCE = "open_meteo_era5"
SETTLING_DAYS = 7
REGION = "us-central1"
LOCAL_ZONE = ZoneInfo(TIMEZONE)
MAX_BYTES_BILLED = 50 * 1024 * 1024 * 1024  # 50 GiB guard
QUERY_TIMEOUT_SECONDS = 900

_BUCKET_RE = re.compile(r"^([a-z][a-z0-9-]{4,28}[a-z0-9])-dataforge-m5-([a-z0-9]{8})$")
_ALLOWED_SOAK_RAW_DATASET = "m_soak_raw"
_ALLOWED_SOAK_DQ_DATASET = "m_soak_dq"
_RUN_ID_RE = re.compile(r"^[0-9a-f]{24}$")

PARQUET_SCHEMA = pa.schema(
    [
        pa.field("province_id", pa.string(), nullable=False),
        pa.field("observation_date", pa.date32(), nullable=False),
        pa.field("business_date", pa.date32(), nullable=False),
        pa.field("precipitation_mm", pa.float64()),
        pa.field("temp_max_c", pa.float64()),
        pa.field("source", pa.string(), nullable=False),
        pa.field("model", pa.string(), nullable=False),
    ]
)

LANDING_FIELDS: tuple[tuple[str, str, bool], ...] = (
    ("province_id", "STRING", False),
    ("observation_date", "DATE", False),
    ("business_date", "DATE", False),
    ("precipitation_mm", "FLOAT64", True),
    ("temp_max_c", "FLOAT64", True),
    ("source", "STRING", False),
    ("model", "STRING", False),
    ("request_id", "STRING", False),
    ("source_sha256", "STRING", False),
    ("manifest_uri", "STRING", False),
    ("manifest_generation", "INT64", False),
    ("landed_at", "TIMESTAMP", False),
)


class M5WeatherJobError(RuntimeError):
    """Raised when M5 soak weather inputs, targets, or writes fail closed."""


@dataclass(frozen=True)
class M5WeatherConfig:
    project_id: str
    run_token: str
    bucket: str
    raw_dataset: str
    dq_dataset: str
    r_expiration: datetime
    region: str = REGION

    @property
    def landing_table(self) -> str:
        return f"{self.project_id}.{self.raw_dataset}.weather_landing"


@dataclass(frozen=True)
class GcsObject:
    uri: str
    generation: int
    sha256: str
    byte_size: int


def _canonical_json(value: Any) -> bytes:
    return json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")


def _sha256(payload: bytes) -> str:
    return hashlib.sha256(payload).hexdigest()


def parse_r_expiration(raw_value: str | None = None) -> datetime:
    """Resolve the required absolute R table expiration timestamp from config."""
    cleaned = (raw_value or "").strip()
    if not cleaned:
        raise M5WeatherJobError("DATAFORGE_SOAK_R_TIMESTAMP is required for the M5 weather job")
    try:
        parsed = datetime.fromisoformat(cleaned.replace("Z", "+00:00"))
    except ValueError as exc:
        raise M5WeatherJobError(f"invalid DATAFORGE_SOAK_R_TIMESTAMP: {cleaned!r}") from exc
    if parsed.tzinfo is None:
        raise M5WeatherJobError("DATAFORGE_SOAK_R_TIMESTAMP must be timezone-aware")
    return parsed.astimezone(timezone.utc)


def resolve_config(environ: dict[str, str] | None = None) -> M5WeatherConfig:
    """Validate and resolve strictly isolated M5 soak Cloud Run destinations."""
    env = environ if environ is not None else dict(os.environ)
    bucket = env.get("DATAFORGE_SOAK_BUCKET", "").strip()
    match = _BUCKET_RE.fullmatch(bucket)
    if match is None:
        raise M5WeatherJobError(
            "DATAFORGE_SOAK_BUCKET must match <project_id>-dataforge-m5-<8char_token>"
        )
    project_from_bucket, run_token = match.groups()
    configured_project = env.get("DATAFORGE_SOAK_PROJECT_ID", "").strip() or project_from_bucket
    if configured_project != project_from_bucket:
        raise M5WeatherJobError(
            "DATAFORGE_SOAK_PROJECT_ID does not match DATAFORGE_SOAK_BUCKET project"
        )
    raw_dataset = env.get("DATAFORGE_SOAK_RAW_DATASET", _ALLOWED_SOAK_RAW_DATASET).strip()
    if raw_dataset != _ALLOWED_SOAK_RAW_DATASET:
        raise M5WeatherJobError(
            f"M5 weather job may write landing data only to {_ALLOWED_SOAK_RAW_DATASET}"
        )
    dq_dataset = env.get("DATAFORGE_SOAK_DQ_DATASET", _ALLOWED_SOAK_DQ_DATASET).strip()
    if dq_dataset != _ALLOWED_SOAK_DQ_DATASET:
        raise M5WeatherJobError(
            f"M5 weather job may reference DQ dataset only as {_ALLOWED_SOAK_DQ_DATASET}"
        )
    r_expiration = parse_r_expiration(env.get("DATAFORGE_SOAK_R_TIMESTAMP"))
    return M5WeatherConfig(
        project_id=configured_project,
        run_token=run_token,
        bucket=bucket,
        raw_dataset=raw_dataset,
        dq_dataset=dq_dataset,
        r_expiration=r_expiration,
    )


def default_observation_date(now: datetime | None = None) -> date:
    """Return latest conservative settled ERA5 date in Asia/Ho_Chi_Minh."""
    current = now or datetime.now(timezone.utc)
    if current.tzinfo is None:
        raise M5WeatherJobError("current time must be timezone-aware")
    return current.astimezone(LOCAL_ZONE).date() - timedelta(days=SETTLING_DAYS)


def validate_observation_date(value: str | date, *, today: date | None = None) -> date:
    if isinstance(value, datetime):
        raise M5WeatherJobError("observation date must be YYYY-MM-DD")
    try:
        parsed = value if isinstance(value, date) else date.fromisoformat(value)
    except (TypeError, ValueError) as exc:
        raise M5WeatherJobError("observation date must be YYYY-MM-DD") from exc
    if isinstance(value, str) and parsed.isoformat() != value:
        raise M5WeatherJobError("observation date must use canonical YYYY-MM-DD")
    latest = (today or datetime.now(LOCAL_ZONE).date()) - timedelta(days=SETTLING_DAYS)
    if parsed > latest:
        raise M5WeatherJobError(
            f"observation date {parsed.isoformat()} exceeds {SETTLING_DAYS}-day ERA5 settling lag"
        )
    return parsed


def validate_provinces(raw: str | list[str] | tuple[str, ...]) -> list[str]:
    provinces = [item.strip() for item in (raw.split(",") if isinstance(raw, str) else list(raw))]
    if not provinces or any(not item for item in provinces):
        raise M5WeatherJobError("at least one province is required")
    if len(set(provinces)) != len(provinces):
        raise M5WeatherJobError("provinces must not contain duplicates")
    if any(item not in CITY_LOCATIONS for item in provinces):
        raise M5WeatherJobError(f"unsupported province in {provinces!r}")
    return provinces


def dispatch_manifest_object_name(dispatch_date: date, business_date: date, run_id: str) -> str:
    if not _RUN_ID_RE.fullmatch(run_id):
        raise M5WeatherJobError("dispatch run_id must be a 24-character lowercase hex key")
    return (
        f"manifests/weather/dispatch/dispatch_date={dispatch_date.isoformat()}"
        f"/business_date={business_date.isoformat()}/run_id={run_id}/manifest.json"
    )


def _read_dispatch_manifest(
    bucket: Any,
    *,
    dispatch_date: date,
    today: date,
) -> tuple[date, date, list[str], datetime, str, datetime]:
    prefix = f"manifests/weather/dispatch/dispatch_date={dispatch_date.isoformat()}/"
    try:
        blobs = list(bucket.list_blobs(prefix=prefix))
    except Exception as exc:
        raise M5WeatherJobError(f"failed to list DAG-written weather dispatch manifests: {exc}") from exc
    candidates: list[tuple[datetime, str, dict[str, Any]]] = []
    for blob in blobs:
        object_name = str(getattr(blob, "name", ""))
        if not object_name.endswith("/manifest.json"):
            continue
        try:
            blob.reload()
            raw_doc = json.loads(blob.download_as_bytes())
        except Exception as exc:
            raise M5WeatherJobError(f"failed to read weather dispatch manifest {object_name}: {exc}") from exc
        if not isinstance(raw_doc, dict):
            raise M5WeatherJobError("weather dispatch manifest must be a JSON object")
        if raw_doc.get("dispatch_date") != dispatch_date.isoformat():
            raise M5WeatherJobError("dispatch manifest path/date mismatch")
        run_id = str(raw_doc.get("run_id", ""))
        if not _RUN_ID_RE.fullmatch(run_id):
            raise M5WeatherJobError("dispatch manifest has an invalid run_id")
        created_raw = str(raw_doc.get("dispatch_created_at", ""))
        try:
            created_at = datetime.fromisoformat(created_raw.replace("Z", "+00:00"))
        except ValueError as exc:
            raise M5WeatherJobError("dispatch manifest has an invalid dispatch_created_at") from exc
        if created_at.tzinfo is None:
            raise M5WeatherJobError("dispatch_created_at must be timezone-aware")
        candidates.append((created_at.astimezone(timezone.utc), object_name, raw_doc))
    if not candidates:
        raise M5WeatherJobError(
            "DAG-written M5 weather dispatch manifest is required; refusing to infer business_date"
        )
    dispatch_created_at, selected_object_name, doc = max(candidates, key=lambda item: item[0])
    obs_date = validate_observation_date(str(doc.get("observation_date", "")), today=today)
    raw_biz = str(doc.get("business_date", ""))
    try:
        biz_date = date.fromisoformat(raw_biz)
    except ValueError as exc:
        raise M5WeatherJobError(f"invalid business_date in dispatch manifest: {raw_biz!r}") from exc
    run_id = str(doc["run_id"])
    if selected_object_name != dispatch_manifest_object_name(dispatch_date, biz_date, run_id):
        raise M5WeatherJobError("dispatch manifest path must include its business_date and run_id")
    provinces = validate_provinces(doc.get("provinces") or ["HCM", "HN", "DN"])
    r_exp = parse_r_expiration(str(doc.get("r_timestamp", "")))
    return obs_date, biz_date, provinces, r_exp, run_id, dispatch_created_at


def _upload_if_absent(
    bucket: Any,
    *,
    bucket_name: str,
    object_name: str,
    payload: bytes,
    content_type: str,
) -> GcsObject:
    from google.api_core.exceptions import PreconditionFailed

    if not (object_name.startswith("bronze/weather/") or object_name.startswith("manifests/weather/")):
        raise M5WeatherJobError(f"refusing GCS write outside bronze/weather or manifests/weather: {object_name!r}")
    blob = bucket.blob(object_name)
    expected_sha = _sha256(payload)
    try:
        blob.upload_from_string(
            payload,
            content_type=content_type,
            if_generation_match=0,
            checksum="crc32c",
        )
        generation = int(blob.generation)
    except PreconditionFailed:
        stored_blob = bucket.blob(object_name)
        stored_blob.reload()
        generation = int(stored_blob.generation)
        existing = stored_blob.download_as_bytes()
        if _sha256(existing) != expected_sha:
            raise M5WeatherJobError(
                f"immutable M5 weather object already exists with different bytes: {object_name}"
            )
    return GcsObject(
        uri=f"gs://{bucket_name}/{object_name}",
        generation=generation,
        sha256=expected_sha,
        byte_size=len(payload),
    )


def _parse_csv_rows(
    csv_path: Path,
    *,
    observation_date: date,
    business_date: date,
    provinces: list[str],
) -> list[dict[str, Any]]:
    expected_header = ["province_id", "observation_date", "precipitation_mm", "temp_max_c", "source"]
    rows: list[dict[str, Any]] = []
    with csv_path.open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        if reader.fieldnames != expected_header:
            raise M5WeatherJobError("unexpected Open-Meteo adapter CSV header")
        for raw in reader:
            province = raw["province_id"]
            if province not in provinces or raw["source"] != WEATHER_SOURCE:
                raise M5WeatherJobError("unexpected province or source in weather CSV")
            if raw["observation_date"] != observation_date.isoformat():
                raise M5WeatherJobError("unexpected observation_date in weather CSV")
            rain = _optional_float(raw["precipitation_mm"], "precipitation_mm")
            temp = _optional_float(raw["temp_max_c"], "temp_max_c")
            if rain is not None and rain < 0:
                raise M5WeatherJobError("negative precipitation_mm rejected")
            rows.append(
                {
                    "province_id": province,
                    "observation_date": observation_date,
                    "business_date": business_date,
                    "precipitation_mm": rain,
                    "temp_max_c": temp,
                    "source": WEATHER_SOURCE,
                    "model": MODEL,
                }
            )
    keys = [(r["province_id"], r["observation_date"]) for r in rows]
    expected_keys = [(p, observation_date) for p in provinces]
    if keys != expected_keys:
        raise M5WeatherJobError("weather CSV row keys do not match expected provinces and date")
    return rows


def _optional_float(raw: str | None, field: str) -> float | None:
    if raw is None or raw == "":
        return None
    try:
        val = float(raw)
    except (TypeError, ValueError) as exc:
        raise M5WeatherJobError(f"{field} must be float or null") from exc
    if not math.isfinite(val):
        raise M5WeatherJobError(f"{field} must be finite")
    return val


def _rows_to_parquet(rows: list[dict[str, Any]]) -> bytes:
    table = pa.Table.from_pylist(rows, schema=PARQUET_SCHEMA)
    sink = pa.BufferOutputStream()
    pq.write_table(table, sink, compression="zstd", use_dictionary=False, write_statistics=True, version="2.6")
    return sink.getvalue().to_pybytes()


def _validate_raw_responses(provenance: dict[str, Any], scratch: Path, provinces: list[str]) -> dict[str, dict[str, Any]]:
    by_province: dict[str, dict[str, Any]] = {}
    for entry in provenance.get("responses", []):
        if entry.get("http_status") == 200 and entry.get("raw_response_json"):
            by_province[entry["province_id"]] = entry
    if set(by_province) != set(provinces):
        raise M5WeatherJobError("missing Open-Meteo 200 response for requested province")
    for prov, entry in by_province.items():
        rel = Path(entry["raw_response_json"])
        if rel.is_absolute() or ".." in rel.parts:
            raise M5WeatherJobError("unsafe raw response relative path")
        raw_bytes = (scratch / rel).read_bytes()
        if _sha256(raw_bytes) != entry.get("response_sha256"):
            raise M5WeatherJobError(f"raw Open-Meteo response digest mismatch for {prov}")
    return by_province


def _ensure_landing_table(bq_client: Any, config: M5WeatherConfig) -> None:
    from google.api_core.exceptions import NotFound
    from google.cloud import bigquery

    schema = [
        bigquery.SchemaField(name, dtype, mode="REQUIRED" if not nullable else "NULLABLE")
        for name, dtype, nullable in LANDING_FIELDS
    ]
    try:
        table = bq_client.get_table(config.landing_table)
        if table.expires != config.r_expiration:
            table.expires = config.r_expiration
            bq_client.update_table(table, ["expires"])
    except NotFound:
        table = bigquery.Table(config.landing_table, schema=schema)
        table.expires = config.r_expiration
        table.time_partitioning = bigquery.TimePartitioning(
            type_=bigquery.TimePartitioningType.DAY,
            field="observation_date",
        )
        table.clustering_fields = ["province_id", "source", "model"]
        table.labels = {"team": "dataforge", "project": "dataforge", "phase": "m5", "purpose": "soak"}
        bq_client.create_table(table, exists_ok=True)


def run_m5_weather_job(
    *,
    environ: dict[str, str] | None = None,
    storage_client: Any | None = None,
    bigquery_client: Any | None = None,
    requester: Callable[..., Any] | None = None,
    now_utc: datetime | None = None,
) -> dict[str, Any]:
    """Execute one bounded idempotent M5 soak weather ingest + BigQuery m_soak_raw landing."""
    config = resolve_config(environ)
    current_utc = now_utc or datetime.now(timezone.utc)
    today_hcm = current_utc.astimezone(LOCAL_ZONE).date()

    if storage_client is None:
        from google.cloud import storage

        storage_client = storage.Client(project=config.project_id)
    bucket = storage_client.bucket(config.bucket)

    obs_date, biz_date, provinces, manifest_r, run_id, _dispatch_created_at = _read_dispatch_manifest(
        bucket, dispatch_date=today_hcm, today=today_hcm
    )
    if manifest_r != config.r_expiration:
        raise M5WeatherJobError("dispatch manifest R does not match DATAFORGE_SOAK_R_TIMESTAMP")

    with TemporaryDirectory(prefix="m5_weather_") as tmp_dir:
        scratch = Path(tmp_dir)
        row_count = fetch(obs_date, obs_date, provinces=provinces, dest=scratch, requester=requester)
        if row_count <= 0:
            raise M5WeatherJobError("Open-Meteo fetch returned zero weather rows")
        provenance = json.loads((scratch / ".open_meteo" / "weather_provenance.json").read_text(encoding="utf-8"))
        responses = _validate_raw_responses(provenance, scratch, provinces)
        rows = _parse_csv_rows(
            scratch / "weather_daily.csv",
            observation_date=obs_date,
            business_date=biz_date,
            provinces=provinces,
        )
        parquet_bytes = _rows_to_parquet(rows)

        response_digests = {p: responses[p]["response_sha256"] for p in provinces}
        request_id = _sha256(
            _canonical_json(
                {
                    "api": API,
                    "observation_date": obs_date.isoformat(),
                    "business_date": biz_date.isoformat(),
                    "provinces": [{p: response_digests[p]} for p in provinces],
                    "daily_fields": list(DAILY_FIELDS),
                    "timezone": TIMEZONE,
                    "model": MODEL,
                }
            )
        )
        raw_objects: dict[str, dict[str, Any]] = {}
        for prov in provinces:
            raw_payload = (scratch / responses[prov]["raw_response_json"]).read_bytes()
            obj = _upload_if_absent(
                bucket,
                bucket_name=config.bucket,
                object_name=f"bronze/weather/observation_date={obs_date.isoformat()}/request_id={request_id}/raw_{prov}.json",
                payload=raw_payload,
                content_type="application/json",
            )
            raw_objects[prov] = {"uri": obj.uri, "generation": obj.generation, "sha256": obj.sha256}

        pq_obj = _upload_if_absent(
            bucket,
            bucket_name=config.bucket,
            object_name=f"bronze/weather/observation_date={obs_date.isoformat()}/request_id={request_id}/weather.parquet",
            payload=parquet_bytes,
            content_type="application/vnd.apache.parquet",
        )
        manifest_doc = {
            "status": "COMPLETE",
            "source": WEATHER_SOURCE,
            "model": MODEL,
            "observation_date": obs_date.isoformat(),
            "business_date": biz_date.isoformat(),
            "provinces": provinces,
            "request_id": request_id,
            "row_count": len(rows),
            "raw_objects": raw_objects,
            "parquet": {"uri": pq_obj.uri, "generation": pq_obj.generation, "sha256": pq_obj.sha256},
        }
        manifest_obj = _upload_if_absent(
            bucket,
            bucket_name=config.bucket,
            object_name=f"manifests/weather/observation_date={obs_date.isoformat()}/request_id={request_id}/manifest.json",
            payload=_canonical_json(manifest_doc),
            content_type="application/json",
        )

    if bigquery_client is None:
        from google.cloud import bigquery

        bigquery_client = bigquery.Client(project=config.project_id, location=config.region)
    else:
        from google.cloud import bigquery

    _ensure_landing_table(bigquery_client, config)
    landed_at = current_utc.isoformat().replace("+00:00", "Z")
    stage_table_id = f"{config.project_id}.{config.raw_dataset}._weather_stage_{uuid4().hex[:16]}"
    stage_rows = [
        {
            "province_id": r["province_id"],
            "observation_date": r["observation_date"].isoformat(),
            "business_date": r["business_date"].isoformat(),
            "precipitation_mm": r["precipitation_mm"],
            "temp_max_c": r["temp_max_c"],
            "source": r["source"],
            "model": r["model"],
            "request_id": request_id,
            "source_sha256": pq_obj.sha256,
            "manifest_uri": manifest_obj.uri,
            "manifest_generation": manifest_obj.generation,
            "landed_at": landed_at,
        }
        for r in rows
    ]
    stage_schema = [
        bigquery.SchemaField(name, dtype, mode="REQUIRED" if not nullable else "NULLABLE")
        for name, dtype, nullable in LANDING_FIELDS
    ]
    stage_table = bigquery.Table(stage_table_id, schema=stage_schema)
    stage_table.expires = config.r_expiration
    bigquery_client.create_table(stage_table, exists_ok=True)
    bytes_billed = 0
    try:
        load_cfg = bigquery.LoadJobConfig(
            schema=stage_schema,
            create_disposition=bigquery.CreateDisposition.CREATE_NEVER,
            write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        )
        load_job = bigquery_client.load_table_from_json(stage_rows, stage_table_id, job_config=load_cfg)
        load_job.result(timeout=QUERY_TIMEOUT_SECONDS)

        merge_sql = f"""
        MERGE `{config.landing_table}` AS target
        USING `{stage_table_id}` AS src
        ON target.province_id = src.province_id
           AND target.observation_date = src.observation_date
           AND target.business_date = src.business_date
           AND target.source = src.source
           AND target.model = src.model
        WHEN MATCHED THEN UPDATE SET
          business_date = src.business_date,
          precipitation_mm = src.precipitation_mm,
          temp_max_c = src.temp_max_c,
          request_id = src.request_id,
          source_sha256 = src.source_sha256,
          manifest_uri = src.manifest_uri,
          manifest_generation = src.manifest_generation,
          landed_at = src.landed_at
        WHEN NOT MATCHED THEN INSERT (
          province_id, observation_date, business_date, precipitation_mm, temp_max_c,
          source, model, request_id, source_sha256, manifest_uri, manifest_generation, landed_at
        ) VALUES (
          src.province_id, src.observation_date, src.business_date, src.precipitation_mm, src.temp_max_c,
          src.source, src.model, src.request_id, src.source_sha256, src.manifest_uri, src.manifest_generation, src.landed_at
        )
        """
        query_cfg = bigquery.QueryJobConfig(maximum_bytes_billed=MAX_BYTES_BILLED)
        merge_job = bigquery_client.query(merge_sql, job_config=query_cfg, location=config.region)
        merge_job.result(timeout=QUERY_TIMEOUT_SECONDS)
        bytes_billed = int(getattr(merge_job, "total_bytes_billed", 0) or 0)
    finally:
        bigquery_client.delete_table(stage_table_id, not_found_ok=True)

    receipt = {
        "status": "PASS",
        "project_id": config.project_id,
        "region": config.region,
        "bucket": config.bucket,
        "landing_table": config.landing_table,
        "run_id": run_id,
        "execution_id": os.environ.get("CLOUD_RUN_EXECUTION", ""),
        "observation_date": obs_date.isoformat(),
        "business_date": biz_date.isoformat(),
        "provinces": provinces,
        "row_count": len(rows),
        "request_id": request_id,
        "source_sha256": pq_obj.sha256,
        "manifest_uri": manifest_obj.uri,
        "manifest_generation": manifest_obj.generation,
        "bytes_billed": bytes_billed,
        "table_expires_utc": config.r_expiration.isoformat().replace("+00:00", "Z"),
    }
    _upload_if_absent(
        bucket,
        bucket_name=config.bucket,
        object_name=(
            f"manifests/weather/executions/business_date={biz_date.isoformat()}"
            f"/run_id={run_id}/landing_receipt.json"
        ),
        payload=_canonical_json(receipt),
        content_type="application/json",
    )
    return receipt


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run isolated M5 soak weather job (no per-run overrides required).")
    parser.parse_args(argv)
    try:
        receipt = run_m5_weather_job()
    except Exception as exc:
        safe_err = str(exc) if isinstance(exc, M5WeatherJobError) else type(exc).__name__
        print(json.dumps({"status": "FAILED", "error": safe_err}, sort_keys=True), file=sys.stderr, flush=True)
        return 1
    print(json.dumps(receipt, sort_keys=True), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
