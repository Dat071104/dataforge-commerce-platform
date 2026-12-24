"""Cost-bounded M6.2 BigQuery partition/cluster benchmark runner."""

from __future__ import annotations

import argparse
import json
import re
import statistics
from dataclasses import dataclass
from datetime import UTC, datetime, time
from pathlib import Path
from typing import Any

from .queries import (
    FACT_COLUMNS,
    TABLES,
    QuerySpec,
    build_ctas_sql,
    build_query_specs,
    render_sql_template,
    validate_project_id,
)

ROOT = Path(__file__).resolve().parents[2]
TARGET_PATH = ROOT / "docs" / "cloud" / "target.json"
PRIVATE_RUN_DIR = ROOT / "codex" / "runs" / "M6.2"
PUBLIC_EVIDENCE_DIR = ROOT / "docs" / "evidence" / "m6"
DATASET_ID = "m6_perf"
REGION = "us-central1"
GIB = 1024**3
MAXIMUM_BYTES_BILLED = 20 * GIB
CUMULATIVE_BYTES_CAP = 200 * GIB
SAFETY_RESERVE_BYTES = 2 * GIB
SOAK_WINDOW_START_UTC = time(1, 55)
SOAK_WINDOW_END_UTC = time(3, 15)
DATASET_LABELS = {
    "team": "dataforge",
    "phase": "m6",
    "project": "dataforge",
    "managed_by": "dataforge",
    "purpose": "m6-perf",
    "ttl": "2026-12-23",
}
JOB_LABELS_BASE = {"team": "dataforge", "phase": "m6"}


class BudgetPlanError(RuntimeError):
    """Raised before a query batch if the projected billed bytes exceed the M6 cap."""


def _utc_now() -> str:
    return datetime.now(UTC).isoformat()


def _assert_outside_bigquery_soak_window(now: datetime | None = None) -> None:
    """Refuse M6 query submissions during the daily soak run and SLO window."""
    current = now or datetime.now(UTC)
    if current.tzinfo is None:
        current = current.replace(tzinfo=UTC)
    current_time = current.astimezone(UTC).timetz().replace(tzinfo=None)
    if SOAK_WINDOW_START_UTC <= current_time < SOAK_WINDOW_END_UTC:
        raise RuntimeError(
            "M6 BigQuery submissions are disabled during the soak window "
            "(01:55-03:15 UTC)"
        )


def _load_project_id() -> str:
    target = json.loads(TARGET_PATH.read_text(encoding="utf-8"))
    return validate_project_id(str(target["project_id"]))


def _load_bigquery():
    from google.api_core.exceptions import NotFound
    from google.cloud import bigquery

    return bigquery, NotFound


def _client():
    bigquery, _ = _load_bigquery()
    return bigquery.Client(project=_load_project_id())


def _labels(purpose: str) -> dict[str, str]:
    if not re.fullmatch(r"[a-z0-9_-]{1,63}", purpose):
        raise ValueError(f"invalid M6.2 job purpose label: {purpose!r}")
    return {**JOB_LABELS_BASE, "purpose": purpose}


def _query_config(*, purpose: str, dry_run: bool = False, maximum_bytes: int | None = None, parameters=None):
    bigquery, _ = _load_bigquery()
    return bigquery.QueryJobConfig(
        use_query_cache=False,
        dry_run=dry_run,
        maximum_bytes_billed=maximum_bytes or MAXIMUM_BYTES_BILLED,
        labels=_labels(purpose),
        query_parameters=parameters or [],
    )


def _json_default(value: Any) -> Any:
    if hasattr(value, "isoformat"):
        return value.isoformat()
    if hasattr(value, "to_api_repr"):
        return value.to_api_repr()
    return str(value)


def _write_json(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, indent=2, default=_json_default) + "\n", encoding="utf-8")


@dataclass
class ByteLedger:
    """Persistent private ledger that reserves jobs before submission and records billed bytes."""

    private_dir: Path = PRIVATE_RUN_DIR

    def __post_init__(self) -> None:
        self.private_dir.mkdir(parents=True, exist_ok=True)
        self.json_path = self.private_dir / "bytes_ledger.json"
        self.markdown_path = self.private_dir / "bytes_ledger.md"
        if self.json_path.is_file():
            self.state = json.loads(self.json_path.read_text(encoding="utf-8"))
        else:
            self.state = {
                "phase": "M6.2",
                "cap_bytes": CUMULATIVE_BYTES_CAP,
                "entries": [],
                "updated_at_utc": _utc_now(),
            }
            self._save()
        self._render_markdown()

    @property
    def entries(self) -> list[dict[str, Any]]:
        return self.state.setdefault("entries", [])

    @property
    def cumulative_billed_bytes(self) -> int:
        return sum(
            int(item.get("total_bytes_billed") or 0)
            for item in self.entries
            if item.get("status") in {"COMPLETE", "FAILED"}
        )

    def ensure_capacity(self, maximum_bytes: int) -> None:
        cap = int(self.state.get("cap_bytes", CUMULATIVE_BYTES_CAP))
        if maximum_bytes < 0 or self.cumulative_billed_bytes + maximum_bytes > cap:
            raise BudgetPlanError(
                "M6 cumulative bytes cap would be exceeded: "
                f"current={self.cumulative_billed_bytes}, planned={maximum_bytes}, cap={cap}"
            )

    def reserve(self, entry: dict[str, Any]) -> None:
        job_id = str(entry["job_id"])
        for existing in self.entries:
            if existing.get("job_id") == job_id:
                if existing.get("status") == "COMPLETE":
                    return
                existing.update(entry)
                existing["status"] = "SUBMITTING"
                existing["submitted_at_utc"] = _utc_now()
                self._save()
                return
        self.entries.append({**entry, "status": "SUBMITTING", "submitted_at_utc": _utc_now()})
        self._save()

    def complete(self, job_id: str, stats: dict[str, Any]) -> None:
        row = next((item for item in self.entries if item.get("job_id") == job_id), None)
        if row is None:
            row = {"job_id": job_id}
            self.entries.append(row)
        row.update(stats)
        row["status"] = "COMPLETE"
        row["completed_at_utc"] = _utc_now()
        if self.cumulative_billed_bytes > int(self.state.get("cap_bytes", CUMULATIVE_BYTES_CAP)):
            self._save()
            raise BudgetPlanError("observed M6 billed bytes exceed the 200 GiB cap")
        self._save()

    def fail(self, job_id: str, stats: dict[str, Any]) -> None:
        row = next((item for item in self.entries if item.get("job_id") == job_id), None)
        if row is None:
            row = {"job_id": job_id}
            self.entries.append(row)
        row.update(stats)
        row["status"] = "FAILED"
        row["completed_at_utc"] = _utc_now()
        if self.cumulative_billed_bytes > int(self.state.get("cap_bytes", CUMULATIVE_BYTES_CAP)):
            self._save()
            raise BudgetPlanError("observed M6 billed bytes exceed the 200 GiB cap")
        self._save()

    def _save(self) -> None:
        self.state["updated_at_utc"] = _utc_now()
        _write_json(self.json_path, self.state)
        self._render_markdown()

    def _render_markdown(self) -> None:
        total = self.cumulative_billed_bytes
        rows = [
            "# M6.2 BigQuery bytes ledger",
            "",
            f"Cumulative cap: {CUMULATIVE_BYTES_CAP} bytes (200 GiB). Current confirmed total: {total} bytes ({total / GIB:.6f} GiB).",
            "Every submitted query is limited to at most 20 GiB billed and labeled `phase=m6`.",
            "",
            "| Job ID | Purpose | Status | Dry-run bytes | Billed bytes | Slot-ms | Elapsed ms | Cumulative billed bytes |",
            "|---|---|---|---:|---:|---:|---:|---:|",
        ]
        running = 0
        for item in self.entries:
            billed = int(item.get("total_bytes_billed") or 0) if item.get("status") == "COMPLETE" else 0
            running += billed
            rows.append(
                "| {job_id} | {purpose} | {status} | {dry} | {billed} | {slots} | {elapsed} | {cumulative} |".format(
                    job_id=item.get("job_id", ""),
                    purpose=item.get("purpose", ""),
                    status=item.get("status", ""),
                    dry=item.get("dry_run_bytes", ""),
                    billed=item.get("total_bytes_billed", ""),
                    slots=item.get("total_slot_ms", ""),
                    elapsed=item.get("elapsed_ms", ""),
                    cumulative=running,
                )
            )
        self.markdown_path.write_text("\n".join(rows) + "\n", encoding="utf-8")


def _job_elapsed_ms(job: Any) -> int | None:
    start = getattr(job, "started", None)
    end = getattr(job, "ended", None)
    if start is None or end is None:
        return None
    return max(0, int((end - start).total_seconds() * 1000))


def _job_total_slot_ms(job: Any) -> int:
    """Read the QueryJob client's public slot_millis property."""
    value = getattr(job, "slot_millis", None)
    if value is not None:
        return int(value)
    properties = getattr(job, "_properties", {})
    statistics_block = properties.get("statistics", {}) if isinstance(properties, dict) else {}
    query_block = statistics_block.get("query", {}) if isinstance(statistics_block, dict) else {}
    return int(statistics_block.get("totalSlotMs", query_block.get("totalSlotMs", 0)) or 0)


def _run_job(
    client: Any,
    ledger: ByteLedger,
    *,
    job_id: str,
    purpose: str,
    sql: str,
    dry_run_bytes: int | None = None,
    parameters=None,
    result_timeout_seconds: int = 900,
) -> tuple[Any, list[dict[str, Any]]]:
    _assert_outside_bigquery_soak_window()
    bigquery, NotFound = _load_bigquery()
    remaining = CUMULATIVE_BYTES_CAP - ledger.cumulative_billed_bytes
    if remaining <= 0:
        raise BudgetPlanError("M6 billed-byte cap is exhausted")
    max_billed = min(MAXIMUM_BYTES_BILLED, remaining)
    if dry_run_bytes is not None and dry_run_bytes > max_billed:
        raise BudgetPlanError(
            f"dry-run for {job_id} ({dry_run_bytes}) exceeds remaining job allowance ({max_billed})"
        )
    ledger.ensure_capacity(max_billed)
    config = _query_config(
        purpose=purpose,
        maximum_bytes=max_billed,
        parameters=parameters,
    )
    ledger.reserve(
        {
            "job_id": job_id,
            "purpose": purpose,
            "maximum_bytes_billed": max_billed,
            "dry_run_bytes": dry_run_bytes,
            "labels": _labels(purpose),
        }
    )
    try:
        job = client.get_job(job_id, location=REGION)
    except NotFound:
        job = client.query(
            sql,
            job_config=config,
            job_id=job_id,
            location=REGION,
            job_retry=None,
        )
    try:
        rows = [dict(row.items()) for row in job.result(timeout=result_timeout_seconds)]
    except Exception as exc:
        ledger.fail(
            job_id,
            {
                "total_bytes_billed": int(job.total_bytes_billed or 0),
                "total_slot_ms": _job_total_slot_ms(job),
                "elapsed_ms": _job_elapsed_ms(job),
                "error_reason": getattr(job, "error_result", None),
                "error_message": str(exc)[:500],
            },
        )
        raise
    if job.error_result:
        billed = int(job.total_bytes_billed or 0)
        ledger.complete(
            job_id,
            {
                "total_bytes_billed": billed,
                "total_slot_ms": _job_total_slot_ms(job),
                "elapsed_ms": _job_elapsed_ms(job),
                "error_reason": job.error_result.get("reason"),
            },
        )
        raise RuntimeError(f"BigQuery job {job_id} failed: {job.error_result}")
    billed = int(job.total_bytes_billed or 0)
    ledger.complete(
        job_id,
        {
            "total_bytes_billed": billed,
            "total_slot_ms": _job_total_slot_ms(job),
            "elapsed_ms": _job_elapsed_ms(job),
            "statement_type": getattr(job, "statement_type", None),
        },
    )
    if ledger.cumulative_billed_bytes > CUMULATIVE_BYTES_CAP:
        raise BudgetPlanError("M6 cumulative billed bytes exceeded the 200 GiB cap")
    return job, rows


def _dry_run(client: Any, sql: str, *, purpose: str, parameters=None) -> dict[str, Any]:
    config = _query_config(
        purpose=purpose,
        dry_run=True,
        maximum_bytes=MAXIMUM_BYTES_BILLED,
        parameters=parameters,
    )
    job = client.query(sql, job_config=config, location=REGION)
    processed = int(job.total_bytes_processed or 0)
    if processed > MAXIMUM_BYTES_BILLED:
        raise BudgetPlanError(
            f"dry-run bytes {processed} exceed the 20 GiB per-query cap for {purpose}"
        )
    return {"dry_run_bytes": processed, "maximum_bytes_billed": MAXIMUM_BYTES_BILLED}


def _target_config() -> tuple[str, str]:
    target = json.loads(TARGET_PATH.read_text(encoding="utf-8"))
    project_id = validate_project_id(str(target["project_id"]))
    region = str(target["region"])
    if region != REGION:
        raise ValueError(f"M6.2 must remain in {REGION}; configured region is {region}")
    return project_id, region


def _write_preflight(data: dict[str, Any]) -> None:
    PUBLIC_EVIDENCE_DIR.mkdir(parents=True, exist_ok=True)
    _write_json(PUBLIC_EVIDENCE_DIR / "m6_2_preflight.json", data)
    rows = [
        "# M6.2 BigQuery read-only preflight",
        "",
        f"Captured UTC: {data['captured_at_utc']}",
        f"Target location: `{data['location']}`; target dataset `m6_perf` exists: `{data['target_dataset_exists']}`.",
        f"Source `m3_dev.fct_order_line`: {data['source_tables']['fct_order_line']['row_count']:,} rows, "
        f"{data['source_tables']['fct_order_line']['logical_bytes']:,} logical bytes, "
        f"partitioned by `{data['source_tables']['fct_order_line']['partition_field']}`.",
        "Source `m3_dev` dimensions were read through BigQuery table metadata only; no query jobs ran during this preflight.",
        "The source dataset is read-only for M6.2. All M6.2 output will target `m6_perf`.",
    ]
    (PUBLIC_EVIDENCE_DIR / "m6_2_preflight.md").write_text("\n".join(rows) + "\n", encoding="utf-8")


def _preflight(client: Any) -> dict[str, Any]:
    bigquery, NotFound = _load_bigquery()
    project_id, region = _target_config()
    try:
        client.get_dataset(f"{project_id}.{DATASET_ID}")
        target_exists = True
    except NotFound:
        target_exists = False
    source_tables: dict[str, dict[str, Any]] = {}
    for table_name in ("fct_order_line", "dim_product", "dim_customer"):
        table = client.get_table(f"{project_id}.m3_dev.{table_name}")
        if table.location != region:
            raise RuntimeError(f"source m3_dev.{table_name} is outside {region}")
        source_tables[table_name] = {
            "row_count": int(table.num_rows or 0),
            "logical_bytes": int(table.num_bytes or 0),
            "location": table.location,
            "partition_field": (
                table.time_partitioning.field if table.time_partitioning else None
            ),
            "cluster_fields": list(table.clustering_fields or []),
            "columns": [field.name for field in table.schema],
        }
    fact_columns = set(source_tables["fct_order_line"]["columns"])
    if fact_columns != set(FACT_COLUMNS):
        missing = sorted(set(FACT_COLUMNS) - fact_columns)
        extra = sorted(fact_columns - set(FACT_COLUMNS))
        raise RuntimeError(f"fct_order_line schema changed; missing={missing}, extra={extra}")
    if source_tables["fct_order_line"]["partition_field"] != "order_date":
        raise RuntimeError("source fct_order_line is no longer partitioned by order_date")
    return {
        "phase": "M6.2",
        "captured_at_utc": _utc_now(),
        "location": region,
        "target_dataset_exists": target_exists,
        "source_tables": source_tables,
        "bigquery_jobs_submitted": 0,
        "target_dataset_labels": {
            "team": "dataforge",
            "phase": "m6",
            "project": "dataforge",
            "managed_by": "dataforge",
            "purpose": "m6-perf",
            "ttl": "2026-12-23",
        },
        "default_table_expiration_days": 14,
    }


def _ledger() -> ByteLedger:
    return ByteLedger()


def _create_dataset(client: Any) -> dict[str, Any]:
    bigquery, NotFound = _load_bigquery()
    project_id, region = _target_config()
    try:
        client.get_dataset(f"{project_id}.{DATASET_ID}")
    except NotFound:
        pass
    else:
        raise RuntimeError("m6_perf already exists; refusing to overwrite an unexpected dataset")
    dataset = bigquery.Dataset(f"{project_id}.{DATASET_ID}")
    dataset.location = region
    dataset.default_table_expiration_ms = 14 * 24 * 60 * 60 * 1000
    dataset.labels = dict(DATASET_LABELS)
    created = client.create_dataset(dataset, exists_ok=False)
    verified = client.get_dataset(created.reference)
    if verified.location != region or verified.default_table_expiration_ms != 14 * 24 * 60 * 60 * 1000:
        raise RuntimeError("m6_perf location or default table expiration did not persist")
    if dict(verified.labels or {}) != DATASET_LABELS:
        raise RuntimeError("m6_perf labels did not persist as configured")
    PRIVATE_RUN_DIR.mkdir(parents=True, exist_ok=True)
    state_path = PRIVATE_RUN_DIR / "runner_state.json"
    if not state_path.exists():
        _write_json(
            state_path,
            {
                "phase_started_at_utc": _utc_now(),
                "source_dataset": "m3_dev",
                "target_dataset": DATASET_ID,
                "location": region,
                "maximum_bytes_billed_per_query": MAXIMUM_BYTES_BILLED,
                "cumulative_bytes_billed_cap": CUMULATIVE_BYTES_CAP,
            },
        )
    return {
        "dataset_id": DATASET_ID,
        "location": verified.location,
        "labels": dict(verified.labels or {}),
        "default_table_expiration_ms": verified.default_table_expiration_ms,
        "created_at_utc": _utc_now(),
    }


def _dryrun_ctas(client: Any) -> dict[str, Any]:
    project_id, _ = _target_config()
    plan: dict[str, Any] = {"captured_at_utc": _utc_now(), "variants": {}}
    for variant in TABLES:
        table_name, ctas_sql = build_ctas_sql(project_id, variant)
        marker = "\nAS\n"
        if marker not in ctas_sql:
            raise ValueError(f"CTAS template lacks SELECT body: {variant}")
        select_sql = ctas_sql.split(marker, 1)[1]
        estimate = _dry_run(client, select_sql, purpose="m6-2-ctas-dryrun")
        plan["variants"][variant] = {
            "table": table_name,
            "dry_run_bytes": estimate["dry_run_bytes"],
            "maximum_bytes_billed": estimate["maximum_bytes_billed"],
        }
    plan["total_ctas_dry_run_bytes"] = sum(
        int(value["dry_run_bytes"]) for value in plan["variants"].values()
    )
    return plan


def _materialize_variants(client: Any) -> dict[str, Any]:
    bigquery, NotFound = _load_bigquery()
    project_id, region = _target_config()
    ledger = _ledger()
    preflight_path = PUBLIC_EVIDENCE_DIR / "m6_2_preflight.json"
    if not preflight_path.is_file():
        raise RuntimeError("read-only preflight must be completed before CTAS")
    preflight = json.loads(preflight_path.read_text(encoding="utf-8"))
    if preflight.get("target_dataset_exists") is not False:
        raise RuntimeError("M6.2 preflight did not prove m6_perf was absent")
    state_path = PRIVATE_RUN_DIR / "runner_state.json"
    if state_path.is_file():
        state = json.loads(state_path.read_text(encoding="utf-8"))
    else:
        state = {"phase_started_at_utc": _utc_now(), "ctas": {}, "queries": [], "dbt_runs": []}
    state.setdefault("ctas", {})
    state.setdefault("queries", [])
    state.setdefault("dbt_runs", [])
    source_rows = int(preflight["source_tables"]["fct_order_line"]["row_count"])
    ctas_plan = _dryrun_ctas(client)
    planned_ctas = int(ctas_plan["total_ctas_dry_run_bytes"])
    ledger.ensure_capacity(planned_ctas + SAFETY_RESERVE_BYTES)
    rows: dict[str, Any] = {}
    for variant in TABLES:
        table_name, sql = build_ctas_sql(project_id, variant)
        table_id = f"{project_id}.{DATASET_ID}.{table_name}"
        job_id = f"m6p2_ctas_{variant}_v1"
        ledger_entry = next(
            (entry for entry in ledger.entries if entry.get("job_id") == job_id),
            None,
        )
        try:
            existing_table = client.get_table(table_id)
        except NotFound:
            existing_table = None
        if existing_table is not None and ledger_entry is None:
            raise RuntimeError(
                f"output table {table_name} exists without a recorded M6.2 CTAS job; refusing replace"
            )
        if existing_table is None and ledger_entry is not None and ledger_entry.get("status") == "COMPLETE":
            raise RuntimeError(
                f"recorded CTAS job {job_id} completed but destination table {table_name} is missing"
            )
        _job, _ = _run_job(
            client,
            ledger,
            job_id=job_id,
            purpose="m6-2-ctas",
            sql=sql,
            dry_run_bytes=int(ctas_plan["variants"][variant]["dry_run_bytes"]),
        )
        table = client.get_table(table_id)
        if int(table.num_rows or 0) != source_rows:
            raise RuntimeError(
                f"row-count mismatch for {table_name}: {table.num_rows} != {source_rows}"
            )
        if dict(table.labels or {}) != DATASET_LABELS:
            raise RuntimeError(f"table labels did not persist for {table_name}")
        expected_partition = "order_date" if variant != "unpartitioned" else None
        actual_partition = table.time_partitioning.field if table.time_partitioning else None
        if actual_partition != expected_partition:
            raise RuntimeError(
                f"partition mismatch for {table_name}: {actual_partition} != {expected_partition}"
            )
        expected_clusters = ["product_id", "customer_id"] if variant == "partitioned_clustered" else None
        actual_clusters = list(table.clustering_fields or []) or None
        if actual_clusters != expected_clusters:
            raise RuntimeError(
                f"clustering mismatch for {table_name}: {actual_clusters} != {expected_clusters}"
            )
        rows[variant] = {
            "table": table_name,
            "row_count": int(table.num_rows or 0),
            "logical_bytes": int(table.num_bytes or 0),
            "partition_field": actual_partition,
            "cluster_fields": actual_clusters or [],
            "labels": dict(table.labels or {}),
            "job_id": job_id,
            "dry_run_bytes": int(ctas_plan["variants"][variant]["dry_run_bytes"]),
        }
        state["ctas"][variant] = rows[variant]
        _write_json(state_path, state)
    result = {
        "captured_at_utc": _utc_now(),
        "source_row_count": source_rows,
        "ctas_dry_run_total_bytes": planned_ctas,
        "variants": rows,
    }
    _write_json(PRIVATE_RUN_DIR / "ctas_results.json", result)
    return result


def _scalar_parameters(spec: QuerySpec):
    bigquery, _ = _load_bigquery()
    return [bigquery.ScalarQueryParameter(name, param_type, value) for name, param_type, value in spec.parameters]


def _sample_point_lookup(client: Any) -> dict[str, Any]:
    project_id, _ = _target_config()
    ledger = _ledger()
    sql = render_sql_template("m6_2_sample_point_lookup.sql", project_id=project_id)
    estimate = _dry_run(client, sql, purpose="m6-2-sample-dryrun")
    job_id = "m6p2_sample_point_lookup_v1"
    _job, rows = _run_job(
        client,
        ledger,
        job_id=job_id,
        purpose="m6-2-sample",
        sql=sql,
        dry_run_bytes=estimate["dry_run_bytes"],
    )
    if not rows:
        raise RuntimeError("sample point lookup returned no order line in the configured date window")
    sample = {key: rows[0][key] for key in ("order_item_id", "order_date", "product_id", "customer_id")}
    saved = {
        "job_id": job_id,
        "date_window": ["2025-11-10", "2025-11-16"],
        "dry_run_bytes": estimate["dry_run_bytes"],
        "sample": sample,
        "result_row_count": len(rows),
    }
    _write_json(PRIVATE_RUN_DIR / "point_lookup_sample.json", saved)
    return saved


def _dryrun_query_plan(client: Any) -> dict[str, Any]:
    project_id, _ = _target_config()
    sample_path = PRIVATE_RUN_DIR / "point_lookup_sample.json"
    if not sample_path.is_file():
        raise RuntimeError("run the labeled point-lookup sample before query dry-runs")
    sample = json.loads(sample_path.read_text(encoding="utf-8"))["sample"]
    variants: dict[str, Any] = {}
    total = 0
    for variant, table_name in TABLES.items():
        variant_plan: dict[str, Any] = {}
        for spec in build_query_specs(project_id, table_name, sample):
            sql = render_sql_template(
                spec.sql_file,
                project_id=project_id,
                table_name=table_name,
            )
            estimate = _dry_run(
                client,
                sql,
                purpose="m6-2-query-dryrun",
                parameters=_scalar_parameters(spec),
            )
            variant_plan[spec.name] = {
                "description": spec.description,
                "dry_run_bytes": estimate["dry_run_bytes"],
            }
            total += int(estimate["dry_run_bytes"]) * 3
        variants[variant] = variant_plan
    full_sql = render_sql_template("m6_2_dbt_full_refresh.sql", project_id=project_id)
    incremental_sql = render_sql_template("m6_2_dbt_incremental.sql", project_id=project_id)
    dbt_full = _dry_run(client, full_sql, purpose="m6-2-dbt-dryrun")
    dbt_incremental = _dry_run(client, incremental_sql, purpose="m6-2-dbt-dryrun")
    dbt_planned = (int(dbt_full["dry_run_bytes"]) + int(dbt_incremental["dry_run_bytes"])) * 3
    total += dbt_planned
    ledger = _ledger()
    projected_with_reserve = total + SAFETY_RESERVE_BYTES
    ledger.ensure_capacity(projected_with_reserve)
    result = {
        "captured_at_utc": _utc_now(),
        "query_repetitions": 3,
        "use_query_cache": False,
        "maximum_bytes_billed_per_query": MAXIMUM_BYTES_BILLED,
        "ctas_and_sample_billed_bytes_already_recorded": ledger.cumulative_billed_bytes,
        "query_runs_planned_dry_run_bytes": total - dbt_planned,
        "dbt_full_refresh_dry_run_bytes": dbt_full["dry_run_bytes"],
        "dbt_incremental_dry_run_bytes": dbt_incremental["dry_run_bytes"],
        "dbt_runs_planned_dry_run_bytes": dbt_planned,
        "safety_reserve_bytes": SAFETY_RESERVE_BYTES,
        "projected_total_after_planned_runs": ledger.cumulative_billed_bytes + projected_with_reserve,
        "cumulative_cap_bytes": CUMULATIVE_BYTES_CAP,
        "variants": variants,
    }
    _write_json(PUBLIC_EVIDENCE_DIR / "m6_2_dry_runs.json", result)
    _write_json(PRIVATE_RUN_DIR / "dry_run_plan.json", result)
    return result


def _execute_query_benchmark(client: Any) -> dict[str, Any]:
    project_id, _ = _target_config()
    sample_file = PRIVATE_RUN_DIR / "point_lookup_sample.json"
    plan_file = PRIVATE_RUN_DIR / "dry_run_plan.json"
    if not sample_file.is_file() or not plan_file.is_file():
        raise RuntimeError("query benchmark requires the sample and dry-run plan")
    sample = json.loads(sample_file.read_text(encoding="utf-8"))["sample"]
    plan = json.loads(plan_file.read_text(encoding="utf-8"))
    ledger = _ledger()
    projected = sum(
        int(value["dry_run_bytes"])
        for variant in plan["variants"].values()
        for value in variant.values()
    ) * 3
    projected += int(plan["dbt_runs_planned_dry_run_bytes"])
    ledger.ensure_capacity(projected + SAFETY_RESERVE_BYTES)
    result_path = PRIVATE_RUN_DIR / "query_runs_work.json"
    state = {
        "phase_started_at_utc": plan.get("captured_at_utc"),
        "query_repetitions": 3,
        "use_query_cache": False,
        "maximum_bytes_billed_per_query": MAXIMUM_BYTES_BILLED,
        "runs": [],
    }
    variants = list(TABLES.items())
    specs_by_variant = {
        variant: build_query_specs(project_id, table, sample)
        for variant, table in variants
    }
    for repetition in range(1, 4):
        variant_shift = (repetition - 1) % len(variants)
        rotated_variants = variants[variant_shift:] + variants[:variant_shift]
        for variant, table_name in rotated_variants:
            specs = list(specs_by_variant[variant])
            query_shift = (repetition - 1) % len(specs)
            rotated_specs = specs[query_shift:] + specs[:query_shift]
            for spec in rotated_specs:
                sql = render_sql_template(
                    spec.sql_file,
                    project_id=project_id,
                    table_name=table_name,
                )
                job_id = f"m6p2_{spec.name}_{variant}_r{repetition}"
                dry_bytes = int(plan["variants"][variant][spec.name]["dry_run_bytes"])
                job, rows = _run_job(
                    client,
                    ledger,
                    job_id=job_id,
                    purpose="m6-2-query",
                    sql=sql,
                    dry_run_bytes=dry_bytes,
                    parameters=_scalar_parameters(spec),
                )
                state["runs"].append(
                    {
                        "variant": variant,
                        "table": table_name,
                        "query": spec.name,
                        "description": spec.description,
                        "repetition": repetition,
                        "job_id": job_id,
                        "dry_run_bytes": dry_bytes,
                        "api_total_bytes_billed": int(job.total_bytes_billed or 0),
                        "api_total_slot_ms": _job_total_slot_ms(job),
                        "api_elapsed_ms": _job_elapsed_ms(job),
                        "result_row_count": len(rows),
                    }
                )
                _write_json(result_path, state)
                print(
                    f"completed variant={variant} query={spec.name} repetition={repetition} "
                    f"billed={int(job.total_bytes_billed or 0)}"
                )
    return state


def _collect_information_schema(client: Any) -> dict[str, Any]:
    project_id, _ = _target_config()
    ledger = _ledger()
    work_path = PRIVATE_RUN_DIR / "query_runs_work.json"
    if not work_path.is_file():
        raise RuntimeError("query-run records are missing")
    query_state = json.loads(work_path.read_text(encoding="utf-8"))
    job_ids = [str(run["job_id"]) for run in query_state["runs"]]
    ledger_job_ids = [
        str(entry["job_id"])
        for entry in ledger.entries
        if entry.get("status") == "COMPLETE"
        and str(entry.get("job_id", "")).startswith("m6p2_")
    ]
    all_ids = sorted(set(job_ids + ledger_job_ids))
    if not all_ids:
        raise RuntimeError("no M6.2 job IDs are available for JOBS_BY_PROJECT lookup")
    region_view = f"region-{REGION}.INFORMATION_SCHEMA.JOBS_BY_PROJECT"
    sql = f"""
SELECT
  job_id,
  statement_type,
  creation_time,
  start_time,
  end_time,
  total_bytes_processed,
  total_bytes_billed,
  total_slot_ms,
  labels,
  TIMESTAMP_DIFF(end_time, start_time, MILLISECOND) AS elapsed_ms
FROM `{project_id}.{region_view}`
WHERE creation_time >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 2 DAY)
  AND EXISTS (
    SELECT 1 FROM UNNEST(labels) AS label
    WHERE label.key = 'phase' AND label.value = 'm6'
  )
  AND job_id IN UNNEST(@job_ids)
""".strip()
    bigquery, _ = _load_bigquery()
    params = [bigquery.ArrayQueryParameter("job_ids", "STRING", all_ids)]
    job_id = f"m6p2_jobstats_{datetime.now(UTC).strftime('%Y%m%d_%H%M%S')}"
    stats_job, rows = _run_job(
        client,
        ledger,
        job_id=job_id,
        purpose="m6-2-jobstats",
        sql=sql,
        parameters=params,
        result_timeout_seconds=300,
    )
    stats_by_id = {str(row["job_id"]): row for row in rows}
    missing = sorted(set(all_ids) - set(stats_by_id))
    result = {
        "captured_at_utc": _utc_now(),
        "information_schema_query_job_id": job_id,
        "information_schema_query_bytes_billed": int(stats_job.total_bytes_billed or 0),
        "missing_job_ids": missing,
        "jobs": {
            job_id: {
                "statement_type": row.get("statement_type"),
                "creation_time": row.get("creation_time"),
                "start_time": row.get("start_time"),
                "end_time": row.get("end_time"),
                "total_bytes_processed": int(row.get("total_bytes_processed") or 0),
                "total_bytes_billed": int(row.get("total_bytes_billed") or 0),
                "total_slot_ms": int(row.get("total_slot_ms") or 0),
                "elapsed_ms": int(row.get("elapsed_ms") or 0),
                "labels": [dict(label.items()) for label in (row.get("labels") or [])],
            }
            for job_id, row in stats_by_id.items()
        },
    }
    if missing:
        raise RuntimeError(f"JOBS_BY_PROJECT did not return completed M6.2 job IDs: {missing}")
    _write_json(PRIVATE_RUN_DIR / "information_schema_job_stats.json", result)
    return result


def run_preflight() -> dict[str, Any]:
    """Read only BigQuery metadata; no query job is submitted by this stage."""
    _ledger()
    client = _client()
    result = _preflight(client)
    _write_preflight(result)
    PRIVATE_RUN_DIR.mkdir(parents=True, exist_ok=True)
    _write_json(PRIVATE_RUN_DIR / "preflight.json", result)
    print(json.dumps(result, indent=2, default=_json_default))
    return result


def run_create_dataset() -> dict[str, Any]:
    client = _client()
    preflight_path = PUBLIC_EVIDENCE_DIR / "m6_2_preflight.json"
    if not preflight_path.is_file():
        raise RuntimeError("M6.2 read-only preflight must run before dataset creation")
    preflight_data = json.loads(preflight_path.read_text(encoding="utf-8"))
    if preflight_data.get("target_dataset_exists"):
        raise RuntimeError("m6_perf existed during preflight; refusing to modify it")
    result = _create_dataset(client)
    _write_json(PRIVATE_RUN_DIR / "dataset_creation.json", result)
    print(json.dumps(result, indent=2, default=_json_default))
    return result


def run_dryrun_ctas() -> dict[str, Any]:
    client = _client()
    plan = _dryrun_ctas(client)
    _write_json(PUBLIC_EVIDENCE_DIR / "m6_2_ctas_dry_runs.json", plan)
    print(json.dumps(plan, indent=2, default=_json_default))
    return plan


def run_materialize_variants() -> dict[str, Any]:
    result = _materialize_variants(_client())
    print(json.dumps(result, indent=2, default=_json_default))
    return result


def run_sample_point_lookup() -> dict[str, Any]:
    saved = _sample_point_lookup(_client())
    safe_result = {key: value for key, value in saved.items() if key != "sample"}
    print(json.dumps(safe_result, indent=2))
    return safe_result


def run_dryrun_query_plan() -> dict[str, Any]:
    result = _dryrun_query_plan(_client())
    print(json.dumps(result, indent=2))
    return result


def run_query_benchmark() -> dict[str, Any]:
    result = _execute_query_benchmark(_client())
    print(json.dumps({"run_count": len(result["runs"]), "cumulative_bytes": _ledger().cumulative_billed_bytes}, indent=2))
    return result


def run_guard_dbt(run_type: str, run_index: int) -> dict[str, Any]:
    if run_type not in {"incremental", "full_refresh"}:
        raise ValueError(f"unsupported dbt run type {run_type!r}")
    if run_index not in {1, 2, 3}:
        raise ValueError(f"unsupported dbt run index {run_index!r}")
    plan_path = PRIVATE_RUN_DIR / "dry_run_plan.json"
    if not plan_path.is_file():
        raise RuntimeError("run the M6.2 dry-run plan before dbt")
    plan = json.loads(plan_path.read_text(encoding="utf-8"))
    invocation_path = PRIVATE_RUN_DIR / "dbt_invocations.json"
    invocations = json.loads(invocation_path.read_text(encoding="utf-8")) if invocation_path.exists() else []
    completed_indices = {
        int(item["run_index"])
        for item in invocations
        if item.get("run_type") == run_type and item.get("run_index") is not None
    }
    if run_index in completed_indices:
        raise RuntimeError(f"dbt {run_type} run {run_index} is already captured; refusing a duplicate")
    remaining = max(0, 3 - len(completed_indices))
    remaining_full = max(
        0,
        3
        - len(
            {
                int(item["run_index"])
                for item in invocations
                if item.get("run_type") == "full_refresh" and item.get("run_index") is not None
            }
        ),
    )
    remaining_incremental = max(
        0,
        3
        - len(
            {
                int(item["run_index"])
                for item in invocations
                if item.get("run_type") == "incremental" and item.get("run_index") is not None
            }
        ),
    )
    planned_per_run = int(plan[f"dbt_{run_type}_dry_run_bytes"])
    # Reserve two GiB beyond the dry-run forecast for write/DML work and metering granularity.
    projected = (
        remaining_full * int(plan["dbt_full_refresh_dry_run_bytes"])
        + remaining_incremental * int(plan["dbt_incremental_dry_run_bytes"])
        + SAFETY_RESERVE_BYTES
    )
    ledger = _ledger()
    ledger.ensure_capacity(projected)
    result = {
        "run_type": run_type,
        "completed_runs": 3 - remaining,
        "remaining_runs": remaining,
        "dry_run_bytes_per_run": planned_per_run,
        "projected_bytes_with_reserve": projected,
        "current_billed_bytes": ledger.cumulative_billed_bytes,
        "cumulative_cap_bytes": CUMULATIVE_BYTES_CAP,
    }
    print(json.dumps(result, indent=2))
    return result


def _append_job_stats_to_ledger(ledger: ByteLedger, rows: list[dict[str, Any]]) -> None:
    for row in rows:
        job_id = str(row["job_id"])
        labels = {
            str(label["key"]): str(label["value"])
            for label in (row.get("labels") or [])
        }
        purpose = labels.get("purpose", "m6-2-unknown")
        billed = int(row.get("total_bytes_billed") or 0)
        prior = next((item for item in ledger.entries if item.get("job_id") == job_id), None)
        planned = prior.get("dry_run_bytes") if prior else None
        ledger.complete(
            job_id,
            {
                "purpose": purpose,
                "labels": labels,
                "dry_run_bytes": planned,
                "total_bytes_billed": billed,
                "total_slot_ms": int(row.get("total_slot_ms") or 0),
                "elapsed_ms": int(row.get("elapsed_ms") or 0),
                "statement_type": row.get("statement_type"),
                "source": "region-us-central1.INFORMATION_SCHEMA.JOBS_BY_PROJECT",
            },
        )


def _collect_all_m6_job_stats(client: Any) -> dict[str, Any]:
    project_id, _ = _target_config()
    private_state_path = PRIVATE_RUN_DIR / "runner_state.json"
    if private_state_path.is_file():
        phase_started = json.loads(private_state_path.read_text(encoding="utf-8")).get(
            "phase_started_at_utc"
        )
    else:
        phase_started = None
    if not phase_started:
        raise RuntimeError("M6.2 runner state is missing the phase start timestamp")
    query = f"""
SELECT
  job_id,
  parent_job_id,
  statement_type,
  creation_time,
  start_time,
  end_time,
  total_bytes_processed,
  total_bytes_billed,
  total_slot_ms,
  labels,
  TIMESTAMP_DIFF(end_time, start_time, MILLISECOND) AS elapsed_ms
FROM `{project_id}.region-{REGION}.INFORMATION_SCHEMA.JOBS_BY_PROJECT`
WHERE creation_time >= @phase_started
  AND statement_type != 'SCRIPT'
  AND EXISTS (
    SELECT 1 FROM UNNEST(labels) AS label
    WHERE label.key = 'phase' AND label.value = 'm6'
  )
  AND EXISTS (
    SELECT 1 FROM UNNEST(labels) AS label
    WHERE label.key = 'purpose' AND STARTS_WITH(label.value, 'm6-2-')
  )
ORDER BY creation_time, job_id
""".strip()
    bigquery, _ = _load_bigquery()
    params = [bigquery.ScalarQueryParameter("phase_started", "TIMESTAMP", phase_started)]
    job_id = f"m6p2_jobstats_{datetime.now(UTC).strftime('%Y%m%d_%H%M%S')}"
    job, rows_iter = _run_job(
        client,
        _ledger(),
        job_id=job_id,
        purpose="m6-2-jobstats",
        sql=query,
        parameters=params,
        result_timeout_seconds=300,
    )
    rows = [dict(row.items()) for row in rows_iter]
    # Add the metadata query's own measured usage; it cannot appear in its own result set.
    all_jobs = [*rows]
    all_jobs.append(
        {
            "job_id": job_id,
            "parent_job_id": None,
            "statement_type": getattr(job, "statement_type", None),
            "creation_time": getattr(job, "created", None),
            "start_time": getattr(job, "started", None),
            "end_time": getattr(job, "ended", None),
            "total_bytes_processed": int(getattr(job, "total_bytes_processed", 0) or 0),
            "total_bytes_billed": int(getattr(job, "total_bytes_billed", 0) or 0),
            "total_slot_ms": _job_total_slot_ms(job),
            "elapsed_ms": _job_elapsed_ms(job) or 0,
            "labels": [
                {"key": key, "value": value}
                for key, value in _labels("m6-2-jobstats").items()
            ],
        }
    )
    _append_job_stats_to_ledger(_ledger(), all_jobs)
    return {
        "captured_at_utc": _utc_now(),
        "query_job_id": job_id,
        "phase_started_at_utc": phase_started,
        "jobs": all_jobs,
        "cumulative_bytes_billed": _ledger().cumulative_billed_bytes,
        "cumulative_cap_bytes": CUMULATIVE_BYTES_CAP,
    }


def _collect_dbt_invocation(
    client: Any,
    *,
    run_type: str,
    run_index: int,
    started_at_utc: str,
    ended_at_utc: str,
) -> dict[str, Any]:
    project_id, _ = _target_config()
    bigquery, _ = _load_bigquery()
    query = f"""
SELECT
  job_id,
  statement_type,
  creation_time,
  start_time,
  end_time,
  total_bytes_processed,
  total_bytes_billed,
  total_slot_ms,
  labels,
  TIMESTAMP_DIFF(end_time, start_time, MILLISECOND) AS elapsed_ms
FROM `{project_id}.region-{REGION}.INFORMATION_SCHEMA.JOBS_BY_PROJECT`
WHERE creation_time BETWEEN @started_at AND @ended_at
  AND statement_type != 'SCRIPT'
  AND EXISTS (
    SELECT 1 FROM UNNEST(labels) AS label
    WHERE label.key = 'phase' AND label.value = 'm6'
  )
  AND EXISTS (
    SELECT 1 FROM UNNEST(labels) AS label
    WHERE label.key = 'purpose' AND label.value = 'm6-2-dbt'
  )
ORDER BY creation_time, job_id
""".strip()
    started_at = _parse_cli_timestamp(started_at_utc)
    ended_at = _parse_cli_timestamp(ended_at_utc)
    path = PRIVATE_RUN_DIR / "dbt_invocations.json"
    invocations = json.loads(path.read_text(encoding="utf-8")) if path.exists() else []
    existing = next(
        (
            item
            for item in invocations
            if item.get("run_type") == run_type
            and int(item.get("run_index", 0)) == run_index
            and item.get("started_at_utc") == started_at_utc
            and item.get("ended_at_utc") == ended_at_utc
        ),
        None,
    )
    if existing is not None:
        print(json.dumps({"idempotent_replay": True, "invocation": existing}, indent=2))
        return existing
    if any(
        item.get("run_type") == run_type and int(item.get("run_index", 0)) == run_index
        for item in invocations
    ):
        raise RuntimeError(f"dbt {run_type} run {run_index} already has a captured invocation")
    params = [
        bigquery.ScalarQueryParameter("started_at", "TIMESTAMP", started_at),
        bigquery.ScalarQueryParameter("ended_at", "TIMESTAMP", ended_at),
    ]
    job_id = f"m6p2_dbtstats_{run_type}_{run_index}_{datetime.now(UTC).strftime('%H%M%S%f')}"
    stats_job, rows_iter = _run_job(
        client,
        _ledger(),
        job_id=job_id,
        purpose="m6-2-jobstats",
        sql=query,
        parameters=params,
        result_timeout_seconds=300,
    )
    rows = [dict(row.items()) for row in rows_iter]
    if not rows:
        raise RuntimeError(
            f"no phase=m6, purpose=m6-2-dbt jobs found for {run_type} run {run_index}"
        )
    _append_job_stats_to_ledger(_ledger(), rows)
    billed = sum(int(row.get("total_bytes_billed") or 0) for row in rows)
    slots = sum(int(row.get("total_slot_ms") or 0) for row in rows)
    elapsed = sum(int(row.get("elapsed_ms") or 0) for row in rows)
    invocation = {
        "run_type": run_type,
        "run_index": run_index,
        "started_at_utc": started_at_utc,
        "ended_at_utc": ended_at_utc,
        "job_count": len(rows),
        "total_bytes_billed": billed,
        "total_slot_ms": slots,
        "summed_job_elapsed_ms": elapsed,
        "jobs": rows,
        "metadata_query_job_id": job_id,
        "metadata_query_bytes_billed": int(stats_job.total_bytes_billed or 0),
    }
    invocations.append(invocation)
    _write_json(path, invocations)
    return invocation


def run_collect_stats() -> dict[str, Any]:
    result = _collect_all_m6_job_stats(_client())
    _write_json(PRIVATE_RUN_DIR / "m6_job_stats.json", result)
    final = _build_final_results(result)
    _write_json(PUBLIC_EVIDENCE_DIR / "bigquery_partition_cluster_results.json", final)
    print(json.dumps({
        "job_count": len(result["jobs"]),
        "query_cell_count": len(final["queries"]),
        "dbt_run_count": len(final["dbt"]["runs"]),
        "cumulative_bytes_billed": result["cumulative_bytes_billed"],
        "cumulative_cap_bytes": result["cumulative_cap_bytes"],
    }, indent=2))
    return result


def _reconcile_job(job_id: str) -> dict[str, Any]:
    """Read one previously submitted job and finalize its byte-ledger entry."""
    client = _client()
    _bigquery, NotFound = _load_bigquery()
    try:
        job = client.get_job(job_id, location=REGION)
    except NotFound as exc:
        raise RuntimeError(f"submitted BigQuery job {job_id} is not visible") from exc
    stats = {
        "purpose": (job.labels or {}).get("purpose", "m6-2-unknown"),
        "labels": dict(job.labels or {}),
        "total_bytes_billed": int(job.total_bytes_billed or 0),
        "total_slot_ms": _job_total_slot_ms(job),
        "elapsed_ms": _job_elapsed_ms(job),
        "statement_type": getattr(job, "statement_type", None),
        "error_reason": getattr(job, "error_result", None),
    }
    ledger = _ledger()
    if job.error_result:
        ledger.fail(job_id, stats)
    elif job.done():
        ledger.complete(job_id, stats)
    else:
        raise RuntimeError(f"BigQuery job {job_id} is still running; wait before continuing")
    return {"job_id": job_id, "state": job.state, **stats}


def _as_utc_datetime(value: Any) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.astimezone(UTC) if value.tzinfo else value.replace(tzinfo=UTC)
    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed.astimezone(UTC) if parsed.tzinfo else parsed.replace(tzinfo=UTC)


def _parse_cli_timestamp(value: str) -> datetime:
    """Normalize PowerShell round-trip timestamps to BigQuery-compatible UTC datetimes."""
    text = value.strip().replace("Z", "+00:00")
    text = re.sub(r"(\.\d{6})\d+(?=[+-]\d{2}:\d{2}$)", r"\1", text)
    parsed = datetime.fromisoformat(text)
    return parsed.astimezone(UTC) if parsed.tzinfo else parsed.replace(tzinfo=UTC)


def _median(values: list[float | int]) -> float | int | None:
    return statistics.median(values) if values else None


def _build_final_results(job_stats: dict[str, Any]) -> dict[str, Any]:
    query_state_path = PRIVATE_RUN_DIR / "query_runs_work.json"
    ctas_path = PRIVATE_RUN_DIR / "ctas_results.json"
    sample_path = PRIVATE_RUN_DIR / "point_lookup_sample.json"
    plan_path = PRIVATE_RUN_DIR / "dry_run_plan.json"
    preflight_path = PUBLIC_EVIDENCE_DIR / "m6_2_preflight.json"
    for path in (query_state_path, ctas_path, sample_path, plan_path, preflight_path):
        if not path.is_file():
            raise RuntimeError(f"cannot finalize M6.2 receipt; missing {path.name}")
    query_state = json.loads(query_state_path.read_text(encoding="utf-8"))
    ctas = json.loads(ctas_path.read_text(encoding="utf-8"))
    sample = json.loads(sample_path.read_text(encoding="utf-8"))
    plan = json.loads(plan_path.read_text(encoding="utf-8"))
    preflight = json.loads(preflight_path.read_text(encoding="utf-8"))
    jobs_by_id = {str(job["job_id"]): job for job in job_stats["jobs"]}
    runs_by_key: dict[tuple[str, str], list[dict[str, Any]]] = {}
    query_runs: list[dict[str, Any]] = []
    for run in query_state["runs"]:
        job = jobs_by_id.get(str(run["job_id"]))
        if job is None:
            raise RuntimeError(f"JOBS_BY_PROJECT has no row for query job {run['job_id']}")
        record = {
            **run,
            "total_bytes_processed": int(job.get("total_bytes_processed") or 0),
            "total_bytes_billed": int(job.get("total_bytes_billed") or 0),
            "total_slot_ms": int(job.get("total_slot_ms") or 0),
            "elapsed_ms": int(job.get("elapsed_ms") or 0),
            "labels": job.get("labels", []),
        }
        query_runs.append(record)
        runs_by_key.setdefault((run["variant"], run["query"]), []).append(record)

    query_summaries: list[dict[str, Any]] = []
    for variant in TABLES:
        for query_name, planned in plan["variants"][variant].items():
            cell_runs = sorted(
                runs_by_key.get((variant, query_name), []),
                key=lambda item: int(item["repetition"]),
            )
            if len(cell_runs) != 3:
                raise RuntimeError(
                    f"expected 3 query runs for {variant}/{query_name}; found {len(cell_runs)}"
                )
            billed_values = [int(run["total_bytes_billed"]) for run in cell_runs]
            slot_values = [int(run["total_slot_ms"]) for run in cell_runs]
            elapsed_values = [int(run["elapsed_ms"]) for run in cell_runs]
            query_summaries.append(
                {
                    "variant": variant,
                    "table": TABLES[variant],
                    "query": query_name,
                    "dry_run_bytes": int(planned["dry_run_bytes"]),
                    "n": len(cell_runs),
                    "median_bytes_billed": int(_median(billed_values) or 0),
                    "p95_bytes_billed": max(billed_values),
                    "median_slot_ms": int(_median(slot_values) or 0),
                    "p95_slot_ms": max(slot_values),
                    "median_elapsed_ms": int(_median(elapsed_values) or 0),
                    "p95_elapsed_ms": max(elapsed_values),
                    "runs": cell_runs,
                }
            )

    dbt_invocations_path = PRIVATE_RUN_DIR / "dbt_invocations.json"
    invocations: list[dict[str, Any]] = []
    if dbt_invocations_path.is_file():
        invocations = json.loads(dbt_invocations_path.read_text(encoding="utf-8"))
    dbt_jobs = [
        job
        for job in job_stats["jobs"]
        if any(label.get("key") == "purpose" and label.get("value") == "m6-2-dbt" for label in job.get("labels", []))
    ]
    dbt_runs: list[dict[str, Any]] = []
    for invocation in invocations:
        started = _as_utc_datetime(invocation.get("started_at_utc"))
        ended = _as_utc_datetime(invocation.get("ended_at_utc"))
        scoped = []
        for job in dbt_jobs:
            created = _as_utc_datetime(job.get("creation_time"))
            if created is not None and started is not None and ended is not None and started <= created <= ended:
                scoped.append(job)
        billed = sum(int(job.get("total_bytes_billed") or 0) for job in scoped)
        slots = sum(int(job.get("total_slot_ms") or 0) for job in scoped)
        elapsed = sum(int(job.get("elapsed_ms") or 0) for job in scoped)
        invocation_wall_elapsed = (
            max(0, int((ended - started).total_seconds() * 1000))
            if started is not None and ended is not None
            else None
        )
        dbt_runs.append(
            {
                **invocation,
                "job_count": len(scoped),
                "total_bytes_billed": billed,
                "total_slot_ms": slots,
                "summed_job_elapsed_ms": elapsed,
                "invocation_wall_elapsed_ms": invocation_wall_elapsed,
                "jobs": scoped,
            }
        )
        if not scoped:
            raise RuntimeError(
                f"no labeled BigQuery jobs found for dbt invocation {invocation.get('run_id')}"
            )

    dbt_summary: dict[str, Any] = {}
    for run_type in ("incremental", "full_refresh"):
        selected = [run for run in dbt_runs if run.get("run_type") == run_type]
        if selected:
            billed = [int(run["total_bytes_billed"]) for run in selected]
            slots = [int(run["total_slot_ms"]) for run in selected]
            elapsed = [int(run["summed_job_elapsed_ms"]) for run in selected]
            wall = [int(run["invocation_wall_elapsed_ms"]) for run in selected]
            dbt_summary[run_type] = {
                "n": len(selected),
                "median_bytes_billed": int(_median(billed) or 0),
                "p95_bytes_billed": max(billed),
                "median_slot_ms": int(_median(slots) or 0),
                "p95_slot_ms": max(slots),
                "median_summed_job_elapsed_ms": int(_median(elapsed) or 0),
                "p95_summed_job_elapsed_ms": max(elapsed),
                "median_invocation_wall_elapsed_ms": int(_median(wall) or 0),
                "p95_invocation_wall_elapsed_ms": max(wall),
            }

    ledger_entries = _ledger().entries
    info_schema_job_ids = {str(job["job_id"]) for job in job_stats["jobs"]}
    ledger_only_entries = [
        entry for entry in ledger_entries if str(entry.get("job_id")) not in info_schema_job_ids
    ]
    if any(entry.get("status") == "SUBMITTING" for entry in ledger_entries):
        raise RuntimeError("cannot finalize M6.2 results while ledger jobs remain submitting")

    return {
        "phase": "M6.2",
        "created_at_utc": _utc_now(),
        "dataset": {
            "dataset_id": DATASET_ID,
            "location": preflight["location"],
            "labels": DATASET_LABELS,
            "default_table_expiration_days": 14,
        },
        "source": {
            "dataset_id": "m3_dev",
            "fact_table": "fct_order_line",
            "row_count": preflight["source_tables"]["fct_order_line"]["row_count"],
            "logical_bytes": preflight["source_tables"]["fct_order_line"]["logical_bytes"],
            "manifest_source_schema": preflight["source_tables"]["fct_order_line"]["columns"],
        },
        "protocol": {
            "table_variants": TABLES,
            "query_repetitions": 3,
            "use_query_cache": False,
            "maximum_bytes_billed_per_query": MAXIMUM_BYTES_BILLED,
            "cumulative_bytes_billed_cap": CUMULATIVE_BYTES_CAP,
            "job_labels": JOB_LABELS_BASE,
        },
        "ctas": ctas,
        "sample_point_lookup": {
            "job_id": sample["job_id"],
            "dry_run_bytes": sample["dry_run_bytes"],
            "result_row_count": sample["result_row_count"],
            "sample_parameters_redacted": True,
        },
        "dry_run_plan": plan,
        "queries": query_summaries,
        "dbt": {"runs": dbt_runs, "summary": dbt_summary},
        "job_metrics_source": "region-us-central1.INFORMATION_SCHEMA.JOBS_BY_PROJECT filtered by phase=m6 labels",
        "job_stats": job_stats["jobs"],
        "usage": {
            "total_bytes_billed": int(job_stats["cumulative_bytes_billed"]),
            "cumulative_cap_bytes": CUMULATIVE_BYTES_CAP,
            "total_slot_ms": sum(int(job.get("total_slot_ms") or 0) for job in job_stats["jobs"]),
            "bigquery_job_count": len(job_stats["jobs"]),
            "bytes_ledger_entry_count": len(ledger_entries),
            "bytes_ledger_only_entry_count": len(ledger_only_entries),
            "bytes_ledger_only_billed_bytes": sum(
                int(entry.get("total_bytes_billed") or 0) for entry in ledger_only_entries
            ),
        },
        "estimate_only": True,
    }


def preflight() -> dict[str, Any]:
    client = _client()
    return _preflight(client)


def create_dataset() -> dict[str, Any]:
    return _create_dataset(_client())


def dryrun_ctas() -> dict[str, Any]:
    return _dryrun_ctas(_client())


def materialize_variants() -> dict[str, Any]:
    return _materialize_variants(_client())


def sample_point_lookup() -> dict[str, Any]:
    return _sample_point_lookup(_client())


def dryrun_queries() -> dict[str, Any]:
    return _dryrun_query_plan(_client())


def run_queries() -> dict[str, Any]:
    return _execute_query_benchmark(_client())


def collect_stats() -> dict[str, Any]:
    return _collect_information_schema(_client())


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "stage",
        choices=(
            "preflight",
            "create-dataset",
            "dryrun-ctas",
            "ctas",
            "sample",
            "dryrun-queries",
            "run-queries",
            "guard-dbt",
            "collect-dbt",
            "reconcile-job",
            "collect-stats",
        ),
    )
    parser.add_argument("--run-type", choices=("incremental", "full_refresh"))
    parser.add_argument("--run-index", type=int)
    parser.add_argument("--started-at-utc")
    parser.add_argument("--ended-at-utc")
    parser.add_argument("--job-id")
    args = parser.parse_args(argv)
    actions = {
        "preflight": run_preflight,
        "create-dataset": run_create_dataset,
        "dryrun-ctas": run_dryrun_ctas,
        "ctas": run_materialize_variants,
        "sample": run_sample_point_lookup,
        "dryrun-queries": run_dryrun_query_plan,
        "run-queries": run_query_benchmark,
        "guard-dbt": lambda: run_guard_dbt(args.run_type or "", args.run_index or 0),
        "collect-dbt": lambda: _collect_dbt_invocation(
            _client(),
            run_type=args.run_type or "",
            run_index=args.run_index or 0,
            started_at_utc=args.started_at_utc or "",
            ended_at_utc=args.ended_at_utc or "",
        ),
        "reconcile-job": lambda: _reconcile_job(args.job_id or ""),
        "collect-stats": run_collect_stats,
    }
    if args.stage in {"guard-dbt", "collect-dbt"} and not args.run_type:
        parser.error(f"{args.stage} requires --run-type")
    if args.stage == "guard-dbt" and args.run_index is None:
        parser.error("guard-dbt requires --run-index")
    if args.stage == "collect-dbt" and (
        not args.run_type or not args.run_index or not args.started_at_utc or not args.ended_at_utc
    ):
        parser.error("collect-dbt requires --run-type, --run-index, --started-at-utc, and --ended-at-utc")
    if args.stage == "reconcile-job" and not args.job_id:
        parser.error("reconcile-job requires --job-id")
    result = actions[args.stage]()
    print(json.dumps(result, indent=2, default=_json_default))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
