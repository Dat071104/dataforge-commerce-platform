"""Client-fake integration tests for all nine LiveSoakBoundaries methods and the DAG path."""

from __future__ import annotations

import hashlib
import importlib
import json as json_module
import re
import sys
from copy import deepcopy
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from zoneinfo import ZoneInfo

import pytest
from google.api_core.exceptions import NotFound
from google.cloud import bigquery

from dataforge.incremental.batch import canonical_json
from dataforge.incremental.source import SequenceBatch
from dataforge.soak import dag_runtime
from dataforge.soak import live as live_module
from dataforge.soak.live import LiveSoakBoundaries
from tests.test_m5_soak_live import _FakeStorageClient
from tests.test_m5_soak_skeleton import _install_airflow_sdk_stub


class _Table:
    def __init__(
        self,
        table_id: str,
        schema: list[Any],
        *,
        expires: Any = None,
        labels: dict[str, str] | None = None,
    ) -> None:
        self.project, self.dataset_id, self.table_id = table_id.split(".")
        self.schema = list(schema)
        self.expires = expires
        self.labels = dict(labels or {})
        self.time_partitioning: Any = None
        self.clustering_fields: list[str] | None = None
        self.num_rows = 0


class _Job:
    def __init__(self, rows: list[dict[str, Any]] | None = None, *, job_id: str) -> None:
        self.rows = rows or []
        self.job_id = job_id
        self.errors = None
        self.total_bytes_billed = 64
        self.slot_millis = 12

    def result(self, *, timeout: int) -> list[dict[str, Any]]:
        assert timeout == 900
        return self.rows


class _BigQueryFake:
    def __init__(self, project_id: str) -> None:
        self.project_id = project_id
        self.tables: dict[str, _Table] = {}
        self.rows: dict[str, list[dict[str, Any]]] = {}
        self.checkpoint = 0
        self.pointer: dict[str, Any] | None = None
        self.metadata_rows: dict[tuple[str, int], dict[str, Any]] = {}
        self.query_count = 0
        self.write_log: list[tuple[str, str]] = []

    @staticmethod
    def _qualified(table: Any) -> str:
        return f"{table.project}.{table.dataset_id}.{table.table_id}"

    @staticmethod
    def _table_refs(sql: str) -> list[str]:
        return re.findall(r"`([^`]+)`", sql)

    def add_table(self, table_id: str, schema: list[Any], rows: list[dict[str, Any]] | None = None) -> _Table:
        table = _Table(table_id, schema)
        self.tables[table_id] = table
        self.rows[table_id] = deepcopy(rows or [])
        table.num_rows = len(self.rows[table_id])
        return table

    def get_table(self, table_id: str) -> _Table:
        table = self.tables.get(table_id)
        if table is None:
            raise NotFound("fake table does not exist")
        table.num_rows = len(self.rows.get(table_id, []))
        return table

    def create_table(self, table: Any, *, exists_ok: bool = False) -> _Table:
        table_id = self._qualified(table)
        if table_id in self.tables:
            if exists_ok:
                return self.tables[table_id]
            raise RuntimeError("fake table already exists")
        created = _Table(
            table_id,
            list(table.schema),
            expires=getattr(table, "expires", None),
            labels=dict(getattr(table, "labels", None) or {}),
        )
        created.time_partitioning = getattr(table, "time_partitioning", None)
        created.clustering_fields = getattr(table, "clustering_fields", None)
        self.tables[table_id] = created
        self.rows[table_id] = []
        return created

    def update_table(self, table: _Table, _fields: list[str]) -> _Table:
        self.tables[self._qualified(table)] = table
        return table

    def delete_table(self, table_id: str, *, not_found_ok: bool = False) -> None:
        if table_id not in self.tables and not not_found_ok:
            raise NotFound("fake table does not exist")
        self.tables.pop(table_id, None)
        self.rows.pop(table_id, None)

    def load_table_from_json(
        self,
        rows: list[dict[str, Any]],
        table_id: str,
        *,
        job_config: Any,
        location: str = "us-central1",
    ) -> _Job:
        assert location == "us-central1"
        self.write_log.append((f"load:{job_config.write_disposition}", table_id))
        incoming = list(rows)
        if job_config.write_disposition == bigquery.WriteDisposition.WRITE_TRUNCATE:
            self.rows[table_id] = incoming
        else:
            self.rows.setdefault(table_id, []).extend(incoming)
        self.get_table(table_id).num_rows = len(self.rows[table_id])
        return self._job([])

    def copy_table(
        self,
        source_id: str,
        target_id: str,
        *,
        job_config: Any,
        location: str = "us-central1",
    ) -> _Job:
        assert location == "us-central1"
        assert job_config.write_disposition in {
            bigquery.WriteDisposition.WRITE_EMPTY,
            bigquery.WriteDisposition.WRITE_TRUNCATE,
        }
        self.write_log.append((f"copy:{job_config.write_disposition}", target_id))
        source_table = self.get_table(source_id)
        if target_id not in self.tables:
            self.tables[target_id] = _Table(target_id, list(source_table.schema))
        self.rows[target_id] = deepcopy(self.rows[source_id])
        self.get_table(target_id).num_rows = len(self.rows[target_id])
        return self._job([])

    def _job(self, rows: list[dict[str, Any]] | None = None) -> _Job:
        self.query_count += 1
        return _Job(rows, job_id=f"fake-bq-{self.query_count}")

    def query(self, sql: str, *, job_config: Any, location: str) -> _Job:
        assert job_config.maximum_bytes_billed == 50 * 1024 * 1024 * 1024
        assert location == "us-central1"
        refs = self._table_refs(sql)
        if "STRING_AGG(row_json" in sql:
            payload = "\n".join(
                sorted(json_module.dumps(row, sort_keys=True, separators=(",", ":"), default=str) for row in self.rows.get(refs[0], []))
            )
            return self._job([{"content_hash": hashlib.sha256(payload.encode()).hexdigest().upper()}])
        if "SELECT committed_seq FROM" in sql:
            return self._job([{"committed_seq": self.checkpoint}] if self.checkpoint else [])
        if "raw_max_seq" in sql:
            orders = self.rows.get(f"{self.project_id}.m_soak_raw.commerce_orders", [])
            payments = self.rows.get(f"{self.project_id}.m_soak_raw.commerce_payment_events", [])
            high = max([0, *(int(row.get("change_seq", 0)) for row in orders + payments)])
            return self._job([{"raw_max_seq": high, "committed_seq": self.checkpoint}])
        if "source_rows AS" in sql:
            source_id, mart_id = refs[:2]
            business_date = re.search(r"DATE\('([^']+)'\)", sql).group(1)
            source_rows = [row for row in self.rows.get(source_id, []) if row["order_date"] == business_date and not row["is_deleted"]]
            mart_rows = [row for row in self.rows.get(mart_id, []) if row["order_date"] == business_date]
            return self._job([{
                "source_order_count": len(source_rows),
                "mart_order_count": sum(int(row["order_count"]) for row in mart_rows),
                "source_net_sales_vnd": sum((Decimal(str(row["order_net_amount"])) for row in source_rows), Decimal(0)),
                "mart_net_sales_vnd": sum((Decimal(str(row["net_sales_vnd"])) for row in mart_rows), Decimal(0)),
            }])
        if "dup_cnt" in sql:
            rows = self.rows.get(refs[0], [])
            keys = (
                [row["order_id"] for row in rows]
                if "GROUP BY order_id" in sql
                else [(row["order_date"], row["province_id"]) for row in rows]
            )
            return self._job([{"dup_cnt": len(keys) - len(set(keys))}])
        if "COUNT(*) AS cnt" in sql:
            table_id = refs[0]
            rows = self.rows.get(table_id, [])
            if table_id.endswith("weather_landing"):
                obs = re.search(r"observation_date = DATE\('([^']+)'\)", sql).group(1)
                biz = re.search(r"business_date = DATE\('([^']+)'\)", sql).group(1)
                count = sum(row["observation_date"] == obs and row["business_date"] == biz for row in rows)
            else:
                day = re.search(r"order_date = DATE\('([^']+)'\)", sql).group(1)
                count = sum(row["order_date"] == day and not row["is_deleted"] for row in rows)
            return self._job([{"cnt": count}])
        if "SELECT run_id" in sql and "wap_publication_pointer" in sql:
            return self._job([dict(self.pointer)] if self.pointer else [])
        if "BEGIN TRANSACTION" in sql and "wap_publication_pointer" in sql:
            self.write_log.append(("tx_merge:pointer", f"{self.project_id}.m_soak_marts.wap_publication_pointer"))
            self.pointer = dict(self.rows[refs[-1]][0])
            return self._job([])
        if "MERGE" in sql:
            target_id, stage_id = refs[:2]
            staged = self.rows.get(stage_id, [])
            if target_id.endswith("commerce_checkpoints") and staged:
                self.checkpoint = int(staged[0]["committed_seq"])
            elif target_id.endswith("commerce_orders"):
                self._merge(target_id, staged, "order_id")
            elif target_id.endswith("commerce_payment_events"):
                self._merge(target_id, staged, "payment_id")
            elif target_id.endswith("run_metadata") and staged:
                row = dict(staged[0])
                self.metadata_rows[(str(row["run_id"]), int(row["attempt"]))] = row
            return self._job([])
        raise AssertionError(f"unhandled fake BigQuery SQL: {sql[:140]}")

    def _merge(self, table_id: str, incoming: list[dict[str, Any]], key: str) -> None:
        current = {str(row[key]): row for row in self.rows.get(table_id, [])}
        for row in incoming:
            current[str(row[key])] = dict(row)
        self.rows[table_id] = list(current.values())
        self.get_table(table_id).num_rows = len(self.rows[table_id])


class _FakePgJournal:
    def __init__(self) -> None:
        self.operations: list[dict[str, Any]] = []
        self.connection_count = 0

    def append_changes(self, operations: list[dict[str, Any]], *, dsn: str) -> list[dict[str, Any]]:
        assert dsn == "postgresql://fake"
        self.connection_count += 1
        self.operations.extend(deepcopy(operations))
        return list(operations)

    def read_normal_batch(
        self,
        committed: int,
        *,
        max_events: int,
        upper_bound: int | None,
        dsn: str,
    ) -> SequenceBatch:
        assert dsn == "postgresql://fake"
        high = len(self.operations) if upper_bound is None else upper_bound
        page = self.operations[committed:high][:max_events]
        events = []
        for sequence, operation in enumerate(page, start=committed + 1):
            payload_sha = hashlib.sha256(canonical_json(operation["payload"]).encode()).hexdigest()
            events.append(SimpleNamespace(
                change_seq=sequence,
                change_id=operation["change_id"],
                source_table=operation["source_table"],
                business_key=operation["business_key"],
                operation=operation["operation"],
                source_updated_at=operation["source_updated_at"],
                business_event_at=operation["business_event_at"],
                schema_version=1,
                payload=operation["payload"],
                payload_sha256=payload_sha,
            ))
        return SequenceBatch(tuple(events), len(self.operations) if upper_bound is None else upper_bound)


class _FakeWeatherHttp:
    def __init__(self, bq: _BigQueryFake, storage: _FakeStorageClient, project_id: str, bucket: str) -> None:
        self.bq = bq
        self.storage = storage
        self.project_id = project_id
        self.bucket = bucket
        self.posts: list[dict[str, Any]] = []
        self.lists = 0
        self.gets: list[str] = []

    def post(self, url: str, *, headers: dict[str, str], json: dict[str, Any], timeout: int) -> _FakeResponse:
        assert headers["Authorization"] == "Bearer fake-token"
        assert timeout == 30 and url.endswith(":run") and json == {}
        self.posts.append({"url": url, "json": json})
        dispatch_objects = [
            payload["payload"]
            for name, payload in self.storage.bucket(self.bucket).objects.items()
            if name.startswith("manifests/weather/dispatch/") and name.endswith("/manifest.json")
        ]
        dispatch = json_module.loads(dispatch_objects[-1])
        table_id = f"{self.project_id}.m_soak_raw.weather_landing"
        schema = [
            bigquery.SchemaField("province_id", "STRING"),
            bigquery.SchemaField("observation_date", "DATE"),
            bigquery.SchemaField("business_date", "DATE"),
            bigquery.SchemaField("precipitation_mm", "FLOAT64"),
            bigquery.SchemaField("temp_max_c", "FLOAT64"),
            bigquery.SchemaField("source", "STRING"),
            bigquery.SchemaField("model", "STRING"),
            bigquery.SchemaField("request_id", "STRING"),
            bigquery.SchemaField("source_sha256", "STRING"),
            bigquery.SchemaField("manifest_uri", "STRING"),
            bigquery.SchemaField("manifest_generation", "INT64"),
            bigquery.SchemaField("landed_at", "TIMESTAMP"),
        ]
        weather_table = self.bq.add_table(table_id, schema, [
            {
                "province_id": province,
                "observation_date": dispatch["observation_date"],
                "business_date": dispatch["business_date"],
                "precipitation_mm": 1.0,
                "temp_max_c": 25.0,
                "source": "open_meteo_era5",
                "model": "era5",
                "request_id": f"request-{province}",
                "source_sha256": "a" * 64,
                "manifest_uri": "gs://fake/bronze/weather/fake.parquet",
                "manifest_generation": 1,
                "landed_at": "2026-12-05T02:00:00Z",
            }
            for province in dispatch["provinces"]
        ])
        weather_table.expires = datetime.fromisoformat(dispatch["r_timestamp"].replace("Z", "+00:00"))
        return _FakeResponse({"metadata": {"name": f"projects/{self.project_id}/locations/us-central1/jobs/m5-weather-m5token1/executions/run-a"}})

    def get(self, url: str, *, headers: dict[str, str], timeout: int) -> _FakeResponse:
        assert headers["Authorization"] == "Bearer fake-token" and timeout == 20
        if "/executions?" in url:
            self.lists += 1
            return _FakeResponse({"executions": []})
        self.gets.append(url)
        return _FakeResponse({"conditions": [{"type": "Completed", "state": "CONDITION_SUCCEEDED"}], "succeededCount": 1, "failedCount": 0})


class _FakeResponse:
    status_code = 200

    def __init__(self, body: dict[str, Any]) -> None:
        self.body = body

    def json(self) -> dict[str, Any]:
        return self.body


class _FakeLogSink:
    def __init__(self) -> None:
        self.entries: list[tuple[dict[str, Any], str, str]] = []

    def write_payload_batch(self, entries: list[tuple[dict[str, Any], str, str]]) -> None:
        self.entries.extend(entries)


class _FakeDbtRunner:
    def __init__(self, bq: _BigQueryFake, project_id: str) -> None:
        self.bq = bq
        self.project_id = project_id
        self.commands: list[list[str]] = []
        self.build_vars: list[dict[str, Any]] = []

    def __call__(self, cmd: list[str], env: dict[str, str], _target_path: Path) -> tuple[int, str, str, dict[str, Any]]:
        self.commands.append(cmd)
        assert "--profiles-dir" in cmd
        assert env["DBT_PROFILES_DIR"] == cmd[cmd.index("--profiles-dir") + 1]
        if cmd[1] == "build":
            build_vars = json_module.loads(cmd[cmd.index("--vars") + 1])
            assert build_vars.get("ds")
            assert build_vars.get("soak_t0_date")
            self.build_vars.append(build_vars)
            orders_table = f"{self.project_id}.m_soak_raw.commerce_orders"
            weather_table = f"{self.project_id}.m_soak_raw.weather_landing"
            grouped: dict[tuple[str, str], dict[str, Any]] = {}
            for row in self.bq.rows.get(orders_table, []):
                if row["is_deleted"]:
                    continue
                key = (str(row["order_date"]), str(row["province_id"]))
                result = grouped.setdefault(key, {"order_date": key[0], "province_id": key[1], "order_count": 0, "net_sales_vnd": Decimal(0), "observation_date": None, "precipitation_mm": None, "temp_max_c": None})
                result["order_count"] += 1
                result["net_sales_vnd"] += Decimal(str(row["order_net_amount"]))
            weather = {(str(row["business_date"]), str(row["province_id"])): row for row in self.bq.rows.get(weather_table, [])}
            for key, row in grouped.items():
                found = weather.get(key)
                if found:
                    row["observation_date"] = str(found["observation_date"])
                    row["precipitation_mm"] = found["precipitation_mm"]
                    row["temp_max_c"] = found["temp_max_c"]
            relation = f"{self.project_id}.m_soak_marts.cand_mart_soak_commerce_weather_daily"
            schema = [
                bigquery.SchemaField("order_date", "DATE"),
                bigquery.SchemaField("province_id", "STRING"),
                bigquery.SchemaField("order_count", "INT64"),
                bigquery.SchemaField("net_sales_vnd", "NUMERIC"),
                bigquery.SchemaField("observation_date", "DATE"),
                bigquery.SchemaField("precipitation_mm", "FLOAT64"),
                bigquery.SchemaField("temp_max_c", "FLOAT64"),
            ]
            self.bq.add_table(relation, schema, list(grouped.values()))
            self.bq.write_log.append(("dbt_build", relation))
            slo_relation = f"{self.project_id}.m_soak_marts.mart_ops_slo_daily"
            slo_rows = [
                {
                    "soak_date": str(row.get("logical_date")),
                    "scheduled_run_status": str(row.get("status")),
                }
                for row in self.bq.metadata_rows.values()
            ] or [{"soak_date": "2026-12-05", "scheduled_run_status": "MISSING"}]
            self.bq.add_table(
                slo_relation,
                [bigquery.SchemaField("soak_date", "DATE"), bigquery.SchemaField("scheduled_run_status", "STRING")],
                slo_rows,
            )
            self.bq.write_log.append(("dbt_build", slo_relation))
            run_results = {
                "results": [
                    {"relation_name": f"`{self.project_id}`.`m_soak_marts`.`cand_mart_soak_commerce_weather_daily`", "adapter_response": {"job_id": "fake-dbt-build-job", "bytes_billed": 64, "slot_ms": 4}},
                    {"relation_name": f"`{self.project_id}`.`m_soak_marts`.`mart_ops_slo_daily`", "adapter_response": {"job_id": "fake-dbt-build-slo-job", "bytes_billed": 8, "slot_ms": 1}},
                ]
            }
        else:
            assert "--select" in cmd and cmd[cmd.index("--select") + 1] == "mart_ops_slo_daily"
            relation = f"{self.project_id}.m_soak_marts.mart_ops_slo_daily"
            slo_rows = [
                {
                    "soak_date": str(row.get("logical_date")),
                    "scheduled_run_status": str(row.get("status")),
                }
                for row in self.bq.metadata_rows.values()
            ] or [{"soak_date": "2026-12-05", "scheduled_run_status": "MISSING"}]
            self.bq.add_table(
                relation,
                [bigquery.SchemaField("soak_date", "DATE"), bigquery.SchemaField("scheduled_run_status", "STRING")],
                slo_rows,
            )
            self.bq.write_log.append(("dbt_run", relation))
            run_results = {"results": [{"relation_name": relation, "adapter_response": {"job_id": "fake-dbt-slo-job", "bytes_billed": 8, "slot_ms": 1}}]}
        return 0, "fake dbt success", "", run_results


def test_all_live_methods_and_dag_path_use_in_memory_boundary_clients(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    captured = _install_airflow_sdk_stub(monkeypatch)
    sys.modules.pop("dags.dataforge_daily_platform", None)
    importlib.import_module("dags.dataforge_daily_platform")

    project = "demo-project"
    token = "m5token1"
    bucket_name = f"{project}-dataforge-m5-{token}"
    retention = "2027-01-01T00:00:00Z"
    storage = _FakeStorageClient()
    bq = _BigQueryFake(project)
    pg = _FakePgJournal()
    http = _FakeWeatherHttp(bq, storage, project, bucket_name)
    sink = _FakeLogSink()
    dbt_runner = _FakeDbtRunner(bq, project)

    operations = [
        {
            "source_table": "orders",
            "business_key": "OD20261204-0000001",
            "operation": "I",
            "payload": {
                "order_id": "OD20261204-0000001",
                "customer_id": "CD00000042-0000001",
                "order_date": "2026-12-04",
                "province_id": "HCM",
                "status": "processing",
                "order_net_amount": "125.25",
            },
            "source_updated_at": "2026-12-04T09:00:00Z",
            "business_event_at": "2026-12-04T09:00:00Z",
            "change_id": "fake-daily-order-insert",
        },
        {
            "source_table": "orders",
            "business_key": "OD20261204-0000001",
            "operation": "U",
            "payload": {
                "order_id": "OD20261204-0000001",
                "customer_id": "CD00000042-0000001",
                "order_date": "2026-12-04",
                "province_id": "HCM",
                "status": "delivered",
                "order_net_amount": "125.25",
            },
            "source_updated_at": "2026-12-04T10:00:00Z",
            "business_event_at": "2026-12-04T10:00:00Z",
            "change_id": "fake-daily-order-update",
        },
        {
            "source_table": "payment_events",
            "business_key": "PD20261204-0000001",
            "operation": "I",
            "payload": {
                "payment_id": "PD20261204-0000001",
                "order_id": "OD20261204-0000001",
                "payment_date": "2026-12-04",
                "amount": "125.25",
                "status": "success",
                "method": "card",
            },
            "source_updated_at": "2026-12-04T11:00:00Z",
            "business_event_at": "2026-12-04T11:00:00Z",
            "change_id": "fake-daily-payment-insert",
        },
    ]

    def fake_generator(_seed: int, business_date: date, _profile: Any) -> tuple[list[dict[str, Any]], int, dict[str, int]]:
        assert business_date == date(2026, 12, 4)
        return deepcopy(operations), 0, {"orders": 1}

    def fake_append_changes(rows: list[dict[str, Any]], *, dsn: str) -> list[dict[str, Any]]:
        return pg.append_changes(rows, dsn=dsn)

    monkeypatch.setattr(live_module, "build_daily_operations", fake_generator)
    monkeypatch.setattr(live_module, "seed_pg16_commerce_baseline", lambda *_args, **_kwargs: {"seeded_orders": 5, "seeded_payments": 5, "already_seeded": 1})
    monkeypatch.setattr(live_module.op_source, "append_changes", fake_append_changes)
    monkeypatch.setattr(live_module.op_source, "read_normal_batch", pg.read_normal_batch)

    boundaries = LiveSoakBoundaries(
        project_id=project,
        run_token=token,
        bucket_name=bucket_name,
        source_dsn="postgresql://fake",
        r_timestamp=retention,
        soak_start_date="2026-12-05",
        dbt_project_dir=str(tmp_path / "dbt"),
        dbt_profiles_dir=str(tmp_path / "profiles"),
        dbt_bin="dbt-fake",
        storage_client=storage,
        bigquery_client=bq,
        cloud_run_http=http,
        cloud_logging_sink=sink,  # type: ignore[arg-type]
        dbt_runner=dbt_runner,
        access_token_fn=lambda: "fake-token",
    )
    monkeypatch.setenv("DATAFORGE_SOAK_EXECUTION_MODE", "authorized_vm")
    monkeypatch.setenv("DATAFORGE_WEATHER_CLOUD_ENABLED", "false")
    monkeypatch.setenv("DATAFORGE_SOAK_LIVE_SCHEDULE", "disabled")
    monkeypatch.setenv("DATAFORGE_GCP_PROJECT_ID", project)
    monkeypatch.setenv("DATAFORGE_SOAK_TOKEN", token)
    monkeypatch.setenv("DATAFORGE_SOAK_R_TIMESTAMP", retention)
    monkeypatch.setenv("DATAFORGE_HEAD_SHA", "a" * 40)
    monkeypatch.setenv("DATAFORGE_IMAGE_DIGEST", "sha256:" + "b" * 64)
    monkeypatch.setattr(dag_runtime, "require_authorized_live_boundaries", lambda: boundaries)
    monkeypatch.setattr(dag_runtime, "emit_soak_structured_log", lambda payload, **_kwargs: payload)

    ict = __import__("zoneinfo").ZoneInfo("Asia/Ho_Chi_Minh")
    context = {
        "dag_run": SimpleNamespace(
            run_id="manual__live_fake",
            run_type="manual",
            conf={"dry_run": False, "allow_weather_cloud_smoke": True},
            state="success",
        ),
        "logical_date": datetime(2026, 12, 5, 9, 0, tzinfo=ict),
        "params": {"dry_run": False, "dq_mode": "warn", "allow_off_slo_diagnostic": True},
        "task_instance": SimpleNamespace(try_number=1),
    }
    monkeypatch.setattr(dag_runtime, "get_current_context", lambda: context)
    tasks = captured["tasks"]

    spec = tasks["resolve_soak_run"].fn()
    generated = tasks["commerce_generator_daily"].fn(spec)
    assert "operations" not in generated  # only manifest references cross XCom
    loaded = tasks["commerce_pg16_load"].fn(generated)
    extracted = tasks["commerce_incremental_extract_bronze"].fn(loaded)
    weather = tasks["weather_cloud_run"].fn(spec)
    built = tasks["dbt_candidate_build"].fn(spec, [extracted, weather])
    consumer_cw = f"{project}.m_soak_marts.mart_soak_commerce_weather_daily"
    assert consumer_cw not in bq.tables
    gated = tasks["dq_gates_enforce"].fn(built)
    assert consumer_cw not in bq.tables
    published = tasks["wap_publish"].fn(gated)
    assert consumer_cw in bq.tables
    metadata = tasks["write_run_metadata"].fn(spec, published)
    notified = tasks["notify_soak_status"].fn(metadata)

    assert extracted["events_extracted"] == 3
    assert extracted["expected_controls"] == {"commerce_orders": 1, "weather_rows": 3}
    assert weather["execution_name"].endswith("/executions/run-a")
    assert len(http.posts) == 1
    assert http.lists == 0
    assert built["candidate_table"].startswith(f"{project}.m_soak_marts.candidate_")
    assert dbt_runner.build_vars == [{"ds": "2026-12-05", "soak_t0_date": "2026-12-05"}]
    assert json_module.loads(
        dbt_runner.commands[0][dbt_runner.commands[0].index("--vars") + 1]
    ) == {"ds": "2026-12-05", "soak_t0_date": "2026-12-05"}
    assert gated["enforced_safety_verdict"] == "PASS"
    assert gated["shadow_dq_verdict"] == "PASS"
    assert published["wap_action"] == "PUBLISHED"
    assert bq.pointer and bq.pointer["candidate_table"] == built["candidate_table"]
    assert metadata["status"] == "SUCCESS"
    assert metadata["head_sha"] == "a" * 40
    assert metadata["image_digest"] == "sha256:" + "b" * 64
    assert notified["event_type"] == "SOAK_HEARTBEAT"
    assert any(name.startswith("bronze/commerce/") for name in storage.bucket(bucket_name).objects)
    assert any("/run_id=" + spec["run_id"] + "/manifest.json" in name for name in storage.bucket(bucket_name).objects)
    assert all(table.expires.isoformat() == "2027-01-01T00:00:00+00:00" for table in bq.tables.values())
    assert all("--profiles-dir" in command for command in dbt_runner.commands)
    failed_record = boundaries.persist_run_metadata(
        {
            **spec,
            "attempt": 2,
            "upstream_status": "FAILED",
            "upstream_error": "fake upstream failure",
        },
        None,
    )
    assert failed_record["status"] == "FAILED"
    assert bq.metadata_rows[(spec["run_id"], 2)]["error"] == "fake upstream failure"
    assert any(entry[0]["event_type"] == "SOAK_HEARTBEAT" for entry in sink.entries)


@pytest.mark.parametrize("event_count", (17_000, 43_000))
def test_commerce_extraction_pages_through_measured_daily_event_counts(
    monkeypatch: pytest.MonkeyPatch,
    event_count: int,
) -> None:
    project = "demo-project"
    business_date = date(2026, 12, 4)
    storage = _FakeStorageClient()
    bq = _BigQueryFake(project)
    pg = _FakePgJournal()
    timestamp = f"{business_date.isoformat()}T09:00:00Z"
    pg.operations = [
        {
            "source_table": "orders",
            "business_key": f"OD{business_date:%Y%m%d}-{index:07d}",
            "operation": "I",
            "payload": {
                "order_id": f"OD{business_date:%Y%m%d}-{index:07d}",
                "customer_id": "CD00000042-0000001",
                "order_date": business_date.isoformat(),
                "province_id": "HCM",
                "status": "processing",
                "order_net_amount": "125.25",
            },
            "source_updated_at": timestamp,
            "business_event_at": timestamp,
            "change_id": f"measured-{index:07d}-I",
        }
        for index in range(1, event_count + 1)
    ]
    monkeypatch.setattr(live_module.op_source, "read_normal_batch", pg.read_normal_batch)
    boundaries = LiveSoakBoundaries(
        project_id=project,
        run_token="m5token1",
        bucket_name=f"{project}-dataforge-m5-m5token1",
        source_dsn="postgresql://fake",
        r_timestamp="2027-01-01T00:00:00Z",
        soak_start_date="2026-12-05",
        storage_client=storage,
        bigquery_client=bq,
    )

    result = boundaries.extract_bronze_commerce(
        {
            "run_id": f"measured-{event_count}",
            "business_date": business_date.isoformat(),
        },
        {"expected_controls": {"commerce_orders": event_count, "weather_rows": 3}},
    )

    assert result["events_extracted"] == event_count
    assert result["rows_extracted"] == event_count
    assert len(result["batch_ids"]) == (event_count + 9_999) // 10_000
    assert bq.checkpoint == event_count


def test_live_run_metadata_fails_closed_without_vm_provenance(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("DATAFORGE_HEAD_SHA", raising=False)
    monkeypatch.delenv("DATAFORGE_IMAGE_DIGEST", raising=False)
    boundaries = LiveSoakBoundaries(
        project_id="demo-project",
        run_token="m5token1",
        bucket_name="demo-project-dataforge-m5-m5token1",
        r_timestamp="2027-01-01T00:00:00Z",
        storage_client=_FakeStorageClient(),
        bigquery_client=_BigQueryFake("demo-project"),
    )

    with pytest.raises(live_module.SoakBoundaryError, match="VM-provided head SHA and image digest"):
        boundaries.persist_run_metadata(
            {
                "run_id": "a" * 24,
                "dag_run_id": "manual__no_provenance",
                "logical_date": "2026-12-05",
                "business_date": "2026-12-04",
                "dry_run": False,
                "run_envelope": {"dry_run": False},
            },
            None,
        )


def test_recovery_business_date_dispatches_weather_and_preserves_original_scheduled_row(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    captured = _install_airflow_sdk_stub(monkeypatch)
    sys.modules.pop("dags.dataforge_daily_platform", None)
    importlib.import_module("dags.dataforge_daily_platform")

    project = "demo-project"
    token = "m5token1"
    bucket_name = f"{project}-dataforge-m5-{token}"
    storage = _FakeStorageClient()
    bq = _BigQueryFake(project)
    http = _FakeWeatherHttp(bq, storage, project, bucket_name)
    dbt_runner = _FakeDbtRunner(bq, project)

    # Pre-seed the failed original scheduled row so recovery can be verified not to overwrite it.
    failed_scheduled_key = ("f" * 24, 1)
    bq.metadata_rows[failed_scheduled_key] = {
        "run_id": "f" * 24,
        "attempt": 1,
        "dag_run_id": "scheduled__2026-12-09T02:00:00",
        "logical_date": "2026-12-09",
        "business_date": "2026-12-08",
        "run_classification": "SCHEDULED",
        "slo_qualifying": True,
        "is_late_recovery": False,
        "status": "FAILED",
    }

    boundaries = LiveSoakBoundaries(
        project_id=project,
        run_token=token,
        bucket_name=bucket_name,
        r_timestamp="2027-01-01T00:00:00Z",
        soak_start_date="2026-12-05",
        dbt_project_dir=tmp_path,
        dbt_profiles_dir=tmp_path,
        storage_client=storage,
        bigquery_client=bq,
        cloud_run_http=http,
        dbt_runner=dbt_runner,
        access_token_fn=lambda: "fake-token",
    )

    monkeypatch.setenv("DATAFORGE_SOAK_EXECUTION_MODE", "authorized_vm")
    monkeypatch.setenv("DATAFORGE_SOAK_LIVE_SCHEDULE", "disabled")
    monkeypatch.setenv("DATAFORGE_SOAK_START_DATE", "2026-12-05")
    monkeypatch.setenv("DATAFORGE_WEATHER_CLOUD_ENABLED", "true")
    monkeypatch.setenv("DATAFORGE_GCP_PROJECT_ID", project)
    monkeypatch.setenv("DATAFORGE_SOAK_TOKEN", token)
    monkeypatch.setenv("DATAFORGE_SOAK_R_TIMESTAMP", "2027-01-01T00:00:00Z")
    monkeypatch.setenv("DATAFORGE_HEAD_SHA", "c" * 40)
    monkeypatch.setenv("DATAFORGE_IMAGE_DIGEST", "sha256:" + "d" * 64)
    monkeypatch.setattr(dag_runtime, "require_authorized_live_boundaries", lambda: boundaries)

    class _FixedDatetime(datetime):
        @classmethod
        def now(cls, tz: Any = None) -> "_FixedDatetime":
            base = cls(2026, 12, 12, 10, 30, tzinfo=ZoneInfo("Asia/Ho_Chi_Minh"))
            return base.astimezone(tz) if tz is not None else base.replace(tzinfo=None)

    monkeypatch.setattr(dag_runtime, "datetime", _FixedDatetime)
    monkeypatch.setattr("dataforge.soak.platform.datetime", _FixedDatetime)

    monkeypatch.setattr(
        dag_runtime,
        "get_current_context",
        lambda: {
            "dag_run": SimpleNamespace(
                run_id="manual_recovery_2026-12-08_20261212T033000Z",
                run_type="manual",
                conf={
                    "dry_run": False,
                    "is_recovery": True,
                    "recovery_business_date": "2026-12-08",
                    "allow_weather_cloud_smoke": True,
                },
            ),
            "logical_date": None,
            "params": {"dry_run": True, "is_recovery": False, "dq_mode": "warn"},
            "task_instance": SimpleNamespace(try_number=1),
        },
    )

    spec = captured["tasks"]["resolve_soak_run"].fn()
    weather = boundaries.invoke_weather_cloud_run({**spec, "try_number": 1})
    metadata = boundaries.persist_run_metadata(
        spec,
        {
            "published": True,
            "published_at": "2026-12-12T03:35:00Z",
            "publication_version": f"v-{spec['run_id'][:8]}",
            "status": "SUCCESS",
            "expected_controls": {"commerce_orders": 1, "weather_rows": 3},
            "actual_controls": {"commerce_orders": 1, "weather_rows": 3},
            "job_ids": weather["job_ids"],
        },
    )

    assert f"business_date=2026-12-08/run_id={spec['run_id']}/manifest.json" in weather["dispatch_manifest_uri"]
    assert metadata["business_date"] == "2026-12-08"
    assert metadata["logical_date"] == "2026-12-12"
    assert metadata["run_classification"] == "RECOVERY"
    assert metadata["slo_qualifying"] is False
    assert metadata["is_late_recovery"] is True
    assert bq.metadata_rows[failed_scheduled_key]["status"] == "FAILED"
    assert bq.metadata_rows[failed_scheduled_key]["run_classification"] == "SCHEDULED"
    assert bq.metadata_rows[(spec["run_id"], 1)]["run_classification"] == "RECOVERY"


def _seed_p2_22_existing_published_state(bq: _BigQueryFake, project: str, retention: str) -> tuple[str, str, list[dict[str, Any]], list[dict[str, Any]]]:
    consumer_cw = f"{project}.m_soak_marts.mart_soak_commerce_weather_daily"
    consumer_slo = f"{project}.m_soak_marts.mart_ops_slo_daily"
    v1_cw_rows = [
        {
            "order_date": "2026-12-04",
            "province_id": "HCM",
            "order_count": 10,
            "net_sales_vnd": Decimal("1000.00"),
            "observation_date": "2026-12-04",
            "precipitation_mm": 0.5,
            "temp_max_c": 31.0,
        }
    ]
    v1_slo_rows = [{"soak_date": "2026-12-05", "scheduled_day_status": "GOOD"}]
    cw_schema = [bigquery.SchemaField("order_date", "DATE"), bigquery.SchemaField("province_id", "STRING")]
    slo_schema = [bigquery.SchemaField("soak_date", "DATE"), bigquery.SchemaField("scheduled_day_status", "STRING")]
    for tbl_id, schema, rows in ((consumer_cw, cw_schema, v1_cw_rows), (consumer_slo, slo_schema, v1_slo_rows)):
        t = bq.add_table(tbl_id, schema, rows)
        t.expires = datetime.fromisoformat(retention.replace("Z", "+00:00"))
    ptr_id = f"{project}.m_soak_marts.wap_publication_pointer"
    ptr_schema = [
        bigquery.SchemaField("pointer_key", "STRING", mode="REQUIRED"),
        bigquery.SchemaField("run_id", "STRING", mode="REQUIRED"),
        bigquery.SchemaField("business_date", "DATE", mode="REQUIRED"),
        bigquery.SchemaField("content_hash", "STRING", mode="REQUIRED"),
        bigquery.SchemaField("publication_version", "STRING", mode="REQUIRED"),
        bigquery.SchemaField("candidate_table", "STRING", mode="NULLABLE"),
        bigquery.SchemaField("published_at", "TIMESTAMP", mode="REQUIRED"),
    ]
    bq.add_table(ptr_id, ptr_schema, [])
    bq.pointer = {
        "pointer_key": "m_soak_marts",
        "run_id": "prior-good-run",
        "business_date": "2026-12-04",
        "content_hash": "1" * 64,
        "publication_version": "v" + ("1" * 24),
        "candidate_table": f"{project}.m_soak_marts.candidate_{'1' * 24}",
        "published_at": "2026-12-05T02:30:00Z",
    }
    return consumer_cw, consumer_slo, deepcopy(v1_cw_rows), deepcopy(v1_slo_rows)


def test_p2_22_blocked_gates_preserve_consumer_marts_byte_identically(tmp_path: Path) -> None:
    """When DQ gates block, consumer mart_* tables receive 0 writes across candidate build, gate eval, wap_publish, and metadata."""
    project = "demo-project"
    token = "m5token1"
    retention = "2027-01-01T00:00:00Z"
    storage = _FakeStorageClient()
    bq = _BigQueryFake(project)
    dbt_runner = _FakeDbtRunner(bq, project)
    consumer_cw, consumer_slo, v1_cw_rows, v1_slo_rows = _seed_p2_22_existing_published_state(
        bq, project, retention
    )
    prior_pointer = deepcopy(bq.pointer)

    # Seed new day's raw tables WITH a duplicate order_id so SAFETY_DUPLICATE_PK blocks publication.
    bq.add_table(
        f"{project}.m_soak_raw.commerce_orders",
        [
            bigquery.SchemaField("order_id", "STRING"),
            bigquery.SchemaField("customer_id", "STRING"),
            bigquery.SchemaField("order_date", "DATE"),
            bigquery.SchemaField("province_id", "STRING"),
            bigquery.SchemaField("status", "STRING"),
            bigquery.SchemaField("order_net_amount", "NUMERIC"),
            bigquery.SchemaField("is_deleted", "BOOL"),
            bigquery.SchemaField("change_seq", "INT64"),
            bigquery.SchemaField("source_updated_at", "TIMESTAMP"),
        ],
        [
            {"order_id": "DUP-1", "customer_id": "C1", "order_date": "2026-12-05", "province_id": "HCM", "status": "delivered", "order_net_amount": Decimal("500.00"), "is_deleted": False, "change_seq": 1, "source_updated_at": "2026-12-05T01:00:00Z"},
            {"order_id": "DUP-1", "customer_id": "C1", "order_date": "2026-12-05", "province_id": "HCM", "status": "delivered", "order_net_amount": Decimal("500.00"), "is_deleted": False, "change_seq": 2, "source_updated_at": "2026-12-05T01:05:00Z"},
        ],
    )
    bq.add_table(
        f"{project}.m_soak_raw.commerce_payment_events",
        [
            bigquery.SchemaField("payment_id", "STRING"),
            bigquery.SchemaField("order_id", "STRING"),
            bigquery.SchemaField("payment_date", "DATE"),
            bigquery.SchemaField("amount", "NUMERIC"),
            bigquery.SchemaField("status", "STRING"),
            bigquery.SchemaField("method", "STRING"),
            bigquery.SchemaField("is_deleted", "BOOL"),
            bigquery.SchemaField("change_seq", "INT64"),
        ],
        [{"payment_id": "P-1", "order_id": "DUP-1", "payment_date": "2026-12-05", "amount": Decimal("500.00"), "status": "success", "method": "card", "is_deleted": False, "change_seq": 3}],
    )
    bq.add_table(
        f"{project}.m_soak_raw.weather_landing",
        [
            bigquery.SchemaField("province_id", "STRING"),
            bigquery.SchemaField("observation_date", "DATE"),
            bigquery.SchemaField("business_date", "DATE"),
            bigquery.SchemaField("precipitation_mm", "FLOAT64"),
            bigquery.SchemaField("temp_max_c", "FLOAT64"),
            bigquery.SchemaField("source", "STRING"),
            bigquery.SchemaField("model", "STRING"),
            bigquery.SchemaField("request_id", "STRING"),
            bigquery.SchemaField("source_sha256", "STRING"),
            bigquery.SchemaField("manifest_uri", "STRING"),
            bigquery.SchemaField("manifest_generation", "INT64"),
            bigquery.SchemaField("landed_at", "TIMESTAMP"),
        ],
        [{"province_id": "HCM", "observation_date": "2026-12-05", "business_date": "2026-12-05", "precipitation_mm": 2.0, "temp_max_c": 30.0, "source": "open_meteo_era5", "model": "era5", "request_id": "req-1", "source_sha256": "a" * 64, "manifest_uri": "gs://demo-project-dataforge-m5-m5token1/bronze/weather/x.parquet", "manifest_generation": 1, "landed_at": "2026-12-05T02:00:00Z"}],
    )
    bq.add_table(f"{project}.m_soak_dq.commerce_checkpoints", [bigquery.SchemaField("committed_seq", "INT64")], [{"committed_seq": 3}])
    bq.checkpoint = 3

    boundaries = LiveSoakBoundaries(
        project_id=project,
        run_token=token,
        bucket_name=f"{project}-dataforge-m5-{token}",
        r_timestamp=retention,
        soak_start_date="2026-12-05",
        dbt_project_dir=tmp_path / "dbt",
        dbt_profiles_dir=tmp_path / "profiles",
        storage_client=storage,
        bigquery_client=bq,
        dbt_runner=dbt_runner,
    )
    spec = {
        "run_id": "blocked-run-001",
        "dag_run_id": "scheduled__2026-12-06T02:00:00",
        "logical_date": "2026-12-06",
        "business_date": "2026-12-05",
        "dq_mode": "warn",
        "dry_run": False,
        "head_sha": "a" * 40,
        "image_digest": "sha256:" + "b" * 64,
        "run_envelope": {
            "dry_run": False,
            "dq_mode": "warn",
            "head_sha": "a" * 40,
            "image_digest": "sha256:" + "b" * 64,
        },
    }
    upstreams = [
        {"stage": "commerce_incremental_extract_bronze", "rows_extracted": 2, "expected_controls": {"commerce_orders": 2, "weather_rows": 1}},
        {"stage": "weather_cloud_run", "weather_rows": 1, "expected_controls": {"weather_rows": 1}},
    ]

    built = boundaries.run_dbt_soak_candidate(spec, upstreams)
    assert built["cand_mart_table"].endswith(".cand_mart_soak_commerce_weather_daily")
    assert "cand_slo_table" not in built
    gated = boundaries.evaluate_dq_gates(spec, built)
    assert gated["publication_blocked"] is True

    with pytest.raises(live_module.SoakBoundaryError, match="WAP publication aborted"):
        boundaries.publish_wap(spec, gated)

    assert not any(tbl == consumer_cw for _, tbl in bq.write_log), bq.write_log
    assert bq.rows[consumer_cw] == v1_cw_rows
    assert bq.pointer == prior_pointer

    # Post-metadata updates official mart_ops_slo_daily with the FAILED day while consumer_cw stays untouched.
    boundaries.persist_run_metadata({**spec, "upstream_status": "FAILED", "upstream_error": "blocked by SAFETY_DUPLICATE_PK"}, None)
    assert not any(tbl == consumer_cw for _, tbl in bq.write_log), bq.write_log
    assert bq.rows[consumer_cw] == v1_cw_rows
    assert {"soak_date": "2026-12-06", "scheduled_run_status": "FAILED"} in bq.rows[consumer_slo]
    assert dbt_runner.build_vars == [{"ds": "2026-12-06", "soak_t0_date": "2026-12-05"}]

    commands_before_missing = len(dbt_runner.commands)
    with pytest.raises(ValueError, match="requires ds or logical_date"):
        boundaries.run_dbt_soak_candidate(
            {
                "run_id": "missing-ds-run",
                "business_date": "2026-12-05",
                "dry_run": False,
                "run_envelope": {"dry_run": False},
            },
            upstreams,
        )
    assert len(dbt_runner.commands) == commands_before_missing


def test_p2_22_passing_gates_publish_consumer_mart_convergently(tmp_path: Path) -> None:
    """When gates pass, publish_wap loads _ptr_stage before WRITE_TRUNCATE copy then MERGE pointer, converging on retry."""
    project = "demo-project"
    token = "m5token1"
    retention = "2027-01-01T00:00:00Z"
    storage = _FakeStorageClient()
    bq = _BigQueryFake(project)
    dbt_runner = _FakeDbtRunner(bq, project)

    bq.add_table(
        f"{project}.m_soak_raw.commerce_orders",
        [
            bigquery.SchemaField("order_id", "STRING"),
            bigquery.SchemaField("customer_id", "STRING"),
            bigquery.SchemaField("order_date", "DATE"),
            bigquery.SchemaField("province_id", "STRING"),
            bigquery.SchemaField("status", "STRING"),
            bigquery.SchemaField("order_net_amount", "NUMERIC"),
            bigquery.SchemaField("is_deleted", "BOOL"),
            bigquery.SchemaField("change_seq", "INT64"),
            bigquery.SchemaField("source_updated_at", "TIMESTAMP"),
        ],
        [{"order_id": "OK-1", "customer_id": "C1", "order_date": "2026-12-05", "province_id": "HCM", "status": "delivered", "order_net_amount": Decimal("250.00"), "is_deleted": False, "change_seq": 1, "source_updated_at": "2026-12-05T01:00:00Z"}],
    )
    bq.add_table(
        f"{project}.m_soak_raw.commerce_payment_events",
        [
            bigquery.SchemaField("payment_id", "STRING"),
            bigquery.SchemaField("order_id", "STRING"),
            bigquery.SchemaField("payment_date", "DATE"),
            bigquery.SchemaField("amount", "NUMERIC"),
            bigquery.SchemaField("status", "STRING"),
            bigquery.SchemaField("method", "STRING"),
            bigquery.SchemaField("is_deleted", "BOOL"),
            bigquery.SchemaField("change_seq", "INT64"),
        ],
        [{"payment_id": "P-1", "order_id": "OK-1", "payment_date": "2026-12-05", "amount": Decimal("250.00"), "status": "success", "method": "card", "is_deleted": False, "change_seq": 2}],
    )
    bq.add_table(
        f"{project}.m_soak_raw.weather_landing",
        [
            bigquery.SchemaField("province_id", "STRING"),
            bigquery.SchemaField("observation_date", "DATE"),
            bigquery.SchemaField("business_date", "DATE"),
            bigquery.SchemaField("precipitation_mm", "FLOAT64"),
            bigquery.SchemaField("temp_max_c", "FLOAT64"),
            bigquery.SchemaField("source", "STRING"),
            bigquery.SchemaField("model", "STRING"),
            bigquery.SchemaField("request_id", "STRING"),
            bigquery.SchemaField("source_sha256", "STRING"),
            bigquery.SchemaField("manifest_uri", "STRING"),
            bigquery.SchemaField("manifest_generation", "INT64"),
            bigquery.SchemaField("landed_at", "TIMESTAMP"),
        ],
        [{"province_id": "HCM", "observation_date": "2026-12-05", "business_date": "2026-12-05", "precipitation_mm": 1.5, "temp_max_c": 29.0, "source": "open_meteo_era5", "model": "era5", "request_id": "req-1", "source_sha256": "a" * 64, "manifest_uri": "gs://demo-project-dataforge-m5-m5token1/bronze/weather/x.parquet", "manifest_generation": 1, "landed_at": "2026-12-05T02:00:00Z"}],
    )
    bq.add_table(f"{project}.m_soak_dq.commerce_checkpoints", [bigquery.SchemaField("committed_seq", "INT64")], [{"committed_seq": 2}])
    bq.checkpoint = 2

    boundaries = LiveSoakBoundaries(
        project_id=project,
        run_token=token,
        bucket_name=f"{project}-dataforge-m5-{token}",
        r_timestamp=retention,
        soak_start_date="2026-12-05",
        dbt_project_dir=tmp_path / "dbt",
        dbt_profiles_dir=tmp_path / "profiles",
        storage_client=storage,
        bigquery_client=bq,
        dbt_runner=dbt_runner,
    )
    spec = {
        "run_id": "passing-run-001",
        "dag_run_id": "scheduled__2026-12-06T02:00:00",
        "logical_date": "2026-12-06",
        "business_date": "2026-12-05",
        "dq_mode": "warn",
        "dry_run": False,
        "head_sha": "a" * 40,
        "image_digest": "sha256:" + "b" * 64,
        "run_envelope": {
            "dry_run": False,
            "dq_mode": "warn",
            "head_sha": "a" * 40,
            "image_digest": "sha256:" + "b" * 64,
        },
    }
    upstreams = [
        {"stage": "commerce_incremental_extract_bronze", "rows_extracted": 1, "expected_controls": {"commerce_orders": 1, "weather_rows": 1}},
        {"stage": "weather_cloud_run", "weather_rows": 1, "expected_controls": {"weather_rows": 1}},
    ]
    consumer_cw = f"{project}.m_soak_marts.mart_soak_commerce_weather_daily"
    consumer_slo = f"{project}.m_soak_marts.mart_ops_slo_daily"

    built = boundaries.run_dbt_soak_candidate(spec, upstreams)
    assert dbt_runner.build_vars == [{"ds": "2026-12-06", "soak_t0_date": "2026-12-05"}]
    gated = boundaries.evaluate_dq_gates(spec, built)
    assert gated["publication_blocked"] is False
    assert not any(tbl == consumer_cw for _, tbl in bq.write_log)

    pre_pub_len = len(bq.write_log)
    published = boundaries.publish_wap(spec, gated)
    pub_writes = bq.write_log[pre_pub_len:]
    stage_idx = next(idx for idx, (op, tbl) in enumerate(pub_writes) if "._ptr_stage_" in tbl and op.startswith("load:"))
    copy_idx = pub_writes.index((f"copy:{bigquery.WriteDisposition.WRITE_TRUNCATE}", consumer_cw))
    merge_idx = pub_writes.index(("tx_merge:pointer", f"{project}.m_soak_marts.wap_publication_pointer"))
    assert stage_idx < copy_idx < merge_idx, pub_writes
    assert pub_writes.count((f"copy:{bigquery.WriteDisposition.WRITE_TRUNCATE}", consumer_cw)) == 1
    assert not any(tbl == consumer_slo for _, tbl in pub_writes)
    assert published["wap_action"] == "PUBLISHED"
    assert bq.rows[consumer_cw] == bq.rows[built["candidate_table"]]
    assert bq.pointer and bq.pointer["candidate_table"] == built["candidate_table"]

    # Stale pointer hash after copy converges on retry (WRITE_TRUNCATE re-copy + pointer MERGE);
    # repeating with matching hash is an idempotent NO_OP with zero copies.
    bq.pointer["content_hash"] = "0" * 64
    retry_pub = boundaries.publish_wap(spec, gated)
    assert retry_pub["wap_action"] == "PUBLISHED"
    assert bq.pointer["content_hash"] == built["content_hash"]
    noop_start = len(bq.write_log)
    noop_pub = boundaries.publish_wap(spec, gated)
    assert noop_pub["wap_action"] == "NO_OP"
    assert bq.write_log[noop_start:] == []

    post_pub_len = len(bq.write_log)
    boundaries.persist_run_metadata(spec, published)
    assert not any(tbl == consumer_cw for _, tbl in bq.write_log[post_pub_len:])
    assert any(tbl == consumer_slo for _, tbl in bq.write_log[post_pub_len:])


def test_p1_r_failed_or_blocked_run_updates_slo_mart_and_publish_wap_never_writes_it(
    tmp_path: Path,
) -> None:
    """publish_wap never writes mart_ops_slo_daily; post-metadata dbt run updates mart_ops_slo_daily for FAILED/blocked runs."""
    project = "demo-project"
    bq = _BigQueryFake(project)
    dbt_runner = _FakeDbtRunner(bq, project)
    boundaries = LiveSoakBoundaries(
        project_id=project,
        run_token="m5token1",
        bucket_name=f"{project}-dataforge-m5-m5token1",
        r_timestamp="2027-01-01T00:00:00Z",
        soak_start_date="2026-12-05",
        dbt_project_dir=tmp_path / "dbt",
        dbt_profiles_dir=tmp_path / "profiles",
        storage_client=_FakeStorageClient(),
        bigquery_client=bq,
        dbt_runner=dbt_runner,
    )
    cand_id = f"{project}.m_soak_marts.candidate_{'b' * 24}"
    bq.add_table(cand_id, [bigquery.SchemaField("order_date", "DATE")], [{"order_date": "2026-12-05"}])
    consumer_slo = f"{project}.m_soak_marts.mart_ops_slo_daily"

    pre_pub = len(bq.write_log)
    boundaries.publish_wap(
        {"run_id": "r-pass", "business_date": "2026-12-05"},
        {
            "content_hash": "b" * 64,
            "candidate_table": cand_id,
            "publication_blocked": False,
        },
    )
    assert not any(tbl == consumer_slo for _, tbl in bq.write_log[pre_pub:])

    # Blocked/failed run calls persist_run_metadata -> merges FAILED row -> invokes dbt run --select mart_ops_slo_daily.
    boundaries.persist_run_metadata(
        {
            "run_id": "r-fail-d1",
            "dag_run_id": "scheduled__2026-12-06T02:00:00",
            "logical_date": "2026-12-06",
            "business_date": "2026-12-05",
            "dry_run": False,
            "upstream_status": "FAILED",
            "upstream_error": "DQ gate blocked",
            "run_envelope": {
                "dry_run": False,
                "head_sha": "a" * 40,
                "image_digest": "sha256:" + "b" * 64,
            },
        },
        None,
    )
    assert len(dbt_runner.commands) == 1
    cmd = dbt_runner.commands[0]
    assert cmd[1] == "run" and cmd[cmd.index("--select") + 1] == "mart_ops_slo_daily"
    assert bq.metadata_rows[("r-fail-d1", 1)]["status"] == "FAILED"
    assert {"soak_date": "2026-12-06", "scheduled_run_status": "FAILED"} in bq.rows[consumer_slo]


def test_copy_table_safe_preserves_existing_ttl_label() -> None:
    """_copy_table_safe merges M5 labels instead of dropping an existing ttl label."""
    project = "demo-project"
    retention = "2027-01-01T00:00:00Z"
    bq = _BigQueryFake(project)
    source_id = f"{project}.m_soak_marts.candidate_{'a' * 24}"
    target_id = f"{project}.m_soak_marts.mart_soak_commerce_weather_daily"
    schema = [bigquery.SchemaField("order_date", "DATE")]
    bq.add_table(source_id, schema, [{"order_date": "2026-12-05"}])
    target_tbl = bq.add_table(target_id, schema, [{"order_date": "2026-12-04"}])
    target_tbl.labels = {"ttl": "2027-01-01", "managed_by": "terraform"}

    boundaries = LiveSoakBoundaries(
        project_id=project,
        run_token="m5token1",
        bucket_name=f"{project}-dataforge-m5-m5token1",
        r_timestamp=retention,
        storage_client=_FakeStorageClient(),
        bigquery_client=bq,
    )
    boundaries._copy_table_safe(
        source_id,
        target_id,
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
    )
    assert bq.tables[target_id].labels == {
        "ttl": "2027-01-01",
        "managed_by": "terraform",
        "team": "dataforge",
        "project": "dataforge",
        "phase": "m5",
        "purpose": "soak",
    }
