"""Cloud-free, PostgreSQL-backed CI boundaries for M8 lineage evidence."""

from __future__ import annotations

import hashlib
import os
from collections.abc import Mapping
from datetime import date, datetime, timezone
from decimal import Decimal
from typing import Any

from dataforge.soak.adapters import SoakBoundaryError

_FIXTURE_SCHEMA = "m8_fixture"
_ORDER_ROWS = ((101, Decimal("12.50")), (102, Decimal("19.25")), (103, Decimal("7.75")))
_WEATHER_ROWS = (("city_a", 27.5), ("city_b", 28.0), ("city_c", 26.5))


def ci_fixture_mode_enabled(env: Mapping[str, str]) -> bool:
    """Resolve the explicit CI-only fixture switch and fail closed around live soak mode."""
    raw_flag = env.get("DATAFORGE_M8_CI_FIXTURE", "").strip()
    if raw_flag not in {"", "0", "1"}:
        raise SoakBoundaryError("DATAFORGE_M8_CI_FIXTURE must be unset, '0', or '1'")
    if raw_flag != "1":
        return False
    if env.get("DATAFORGE_SOAK_EXECUTION_MODE", "").strip() == "authorized_vm":
        raise SoakBoundaryError("M8 CI fixture mode is forbidden in authorized VM execution mode")
    if env.get("DATAFORGE_SOAK_LIVE_SCHEDULE", "").strip() == "enabled":
        raise SoakBoundaryError("M8 CI fixture mode is forbidden while the live schedule is enabled")
    if not env.get("DATAFORGE_M8_FIXTURE_PG_DSN", "").strip():
        raise SoakBoundaryError("M8 CI fixture mode requires a local PostgreSQL DSN")
    return True


class CIFixtureSoakBoundaries:
    """Seed and transform synthetic rows in the local M8 fixture schema only."""

    def __init__(self) -> None:
        if not ci_fixture_mode_enabled(os.environ):
            raise SoakBoundaryError("M8 CI fixture boundaries require explicit fixture mode")
        self._dsn = os.environ["DATAFORGE_M8_FIXTURE_PG_DSN"].strip()

    def _connect(self) -> Any:
        try:
            import psycopg
        except ImportError as exc:  # pragma: no cover - exercised in the pinned CI image
            raise SoakBoundaryError("M8 fixture image is missing its pinned psycopg dependency") from exc
        return psycopg.connect(self._dsn, connect_timeout=10)

    @staticmethod
    def _run_id(spec: Mapping[str, Any]) -> str:
        run_id = str(spec.get("run_id", "")).strip()
        if not run_id or len(run_id) > 128:
            raise SoakBoundaryError("M8 fixture requires a bounded non-empty run_id")
        return run_id

    @staticmethod
    def _business_date(spec: Mapping[str, Any]) -> date:
        try:
            return date.fromisoformat(str(spec["business_date"]))
        except (KeyError, TypeError, ValueError) as exc:
            raise SoakBoundaryError("M8 fixture requires an ISO business_date") from exc

    @staticmethod
    def _ensure_schema(cursor: Any) -> None:
        cursor.execute(f"CREATE SCHEMA IF NOT EXISTS {_FIXTURE_SCHEMA}")
        cursor.execute(
            f"""
            CREATE TABLE IF NOT EXISTS {_FIXTURE_SCHEMA}.generated_orders (
                run_id text NOT NULL,
                order_id integer NOT NULL,
                business_date date NOT NULL,
                amount numeric(12, 2) NOT NULL,
                PRIMARY KEY (run_id, order_id)
            )
            """
        )
        cursor.execute(
            f"""
            CREATE TABLE IF NOT EXISTS {_FIXTURE_SCHEMA}.commerce_orders (
                run_id text NOT NULL,
                order_id integer NOT NULL,
                business_date date NOT NULL,
                amount numeric(12, 2) NOT NULL,
                PRIMARY KEY (run_id, order_id)
            )
            """
        )
        cursor.execute(
            f"""
            CREATE TABLE IF NOT EXISTS {_FIXTURE_SCHEMA}.bronze_orders (
                run_id text NOT NULL,
                order_id integer NOT NULL,
                business_date date NOT NULL,
                amount numeric(12, 2) NOT NULL,
                PRIMARY KEY (run_id, order_id)
            )
            """
        )
        cursor.execute(
            f"""
            CREATE TABLE IF NOT EXISTS {_FIXTURE_SCHEMA}.weather_daily (
                run_id text NOT NULL,
                business_date date NOT NULL,
                city_key text NOT NULL,
                temperature_c numeric(5, 2) NOT NULL,
                PRIMARY KEY (run_id, city_key)
            )
            """
        )
        cursor.execute(
            f"""
            CREATE TABLE IF NOT EXISTS {_FIXTURE_SCHEMA}.candidate_daily (
                run_id text PRIMARY KEY,
                business_date date NOT NULL,
                commerce_orders integer NOT NULL,
                weather_rows integer NOT NULL,
                amount_total numeric(14, 2) NOT NULL
            )
            """
        )
        cursor.execute(
            f"""
            CREATE TABLE IF NOT EXISTS {_FIXTURE_SCHEMA}.dq_results (
                run_id text PRIMARY KEY,
                verdict text NOT NULL,
                commerce_orders integer NOT NULL,
                weather_rows integer NOT NULL
            )
            """
        )
        cursor.execute(
            f"""
            CREATE TABLE IF NOT EXISTS {_FIXTURE_SCHEMA}.mart_daily (
                run_id text PRIMARY KEY,
                business_date date NOT NULL,
                commerce_orders integer NOT NULL,
                weather_rows integer NOT NULL,
                amount_total numeric(14, 2) NOT NULL,
                published_at timestamptz NOT NULL
            )
            """
        )
        cursor.execute(
            f"""
            CREATE TABLE IF NOT EXISTS {_FIXTURE_SCHEMA}.run_metadata (
                run_id text PRIMARY KEY,
                dag_run_id text NOT NULL,
                logical_date date NOT NULL,
                status text NOT NULL,
                commerce_orders integer NOT NULL,
                weather_rows integer NOT NULL,
                published_at timestamptz
            )
            """
        )

    def generate_daily_commerce(self, spec: dict[str, Any]) -> dict[str, Any]:
        run_id = self._run_id(spec)
        business_date = self._business_date(spec)
        rows = [(run_id, order_id, business_date, amount) for order_id, amount in _ORDER_ROWS]
        with self._connect() as conn, conn.cursor() as cur:
            self._ensure_schema(cur)
            cur.execute(f"DELETE FROM {_FIXTURE_SCHEMA}.generated_orders WHERE run_id = %s", (run_id,))
            cur.executemany(
                f"INSERT INTO {_FIXTURE_SCHEMA}.generated_orders VALUES (%s, %s, %s, %s)",
                rows,
            )
        digest = hashlib.sha256(f"m8-fixture:{run_id}".encode("utf-8")).hexdigest()[:16]
        return {
            **spec,
            "stage": "commerce_generator_daily",
            "rows_generated": len(rows),
            "fixture_digest": digest,
            "status": "CI_FIXTURE",
        }

    def load_pg16_commerce(self, spec: dict[str, Any], generated: dict[str, Any]) -> dict[str, Any]:
        run_id = self._run_id(spec)
        with self._connect() as conn, conn.cursor() as cur:
            self._ensure_schema(cur)
            cur.execute(f"DELETE FROM {_FIXTURE_SCHEMA}.commerce_orders WHERE run_id = %s", (run_id,))
            cur.execute(
                f"""
                INSERT INTO {_FIXTURE_SCHEMA}.commerce_orders
                SELECT run_id, order_id, business_date, amount
                FROM {_FIXTURE_SCHEMA}.generated_orders WHERE run_id = %s
                """,
                (run_id,),
            )
            loaded = int(cur.rowcount)
        if loaded != int(generated.get("rows_generated", -1)):
            raise SoakBoundaryError("M8 fixture Postgres load count did not match generated rows")
        return {**spec, "stage": "commerce_pg16_load", "rows_loaded": loaded, "status": "CI_FIXTURE"}

    def extract_bronze_commerce(self, spec: dict[str, Any], pg_loaded: dict[str, Any]) -> dict[str, Any]:
        run_id = self._run_id(spec)
        with self._connect() as conn, conn.cursor() as cur:
            self._ensure_schema(cur)
            cur.execute(f"DELETE FROM {_FIXTURE_SCHEMA}.bronze_orders WHERE run_id = %s", (run_id,))
            cur.execute(
                f"""
                INSERT INTO {_FIXTURE_SCHEMA}.bronze_orders
                SELECT run_id, order_id, business_date, amount
                FROM {_FIXTURE_SCHEMA}.commerce_orders WHERE run_id = %s
                """,
                (run_id,),
            )
            extracted = int(cur.rowcount)
        if extracted != int(pg_loaded.get("rows_loaded", -1)):
            raise SoakBoundaryError("M8 fixture bronze extraction count did not match Postgres load")
        return {
            **spec,
            "stage": "commerce_incremental_extract_bronze",
            "rows_extracted": extracted,
            "status": "CI_FIXTURE",
        }

    def invoke_weather_cloud_run(self, spec: dict[str, Any]) -> dict[str, Any]:
        run_id = self._run_id(spec)
        business_date = self._business_date(spec)
        rows = [(run_id, business_date, city, temperature) for city, temperature in _WEATHER_ROWS]
        with self._connect() as conn, conn.cursor() as cur:
            self._ensure_schema(cur)
            cur.execute(f"DELETE FROM {_FIXTURE_SCHEMA}.weather_daily WHERE run_id = %s", (run_id,))
            cur.executemany(
                f"INSERT INTO {_FIXTURE_SCHEMA}.weather_daily VALUES (%s, %s, %s, %s)",
                rows,
            )
        return {
            **spec,
            "stage": "weather_cloud_run",
            "weather_rows": len(rows),
            "expected_controls": {"weather_rows": len(rows)},
            "status": "CI_FIXTURE",
        }

    def run_dbt_soak_candidate(
        self, spec: dict[str, Any], upstreams: list[dict[str, Any]]
    ) -> dict[str, Any]:
        run_id = self._run_id(spec)
        business_date = self._business_date(spec)
        with self._connect() as conn, conn.cursor() as cur:
            self._ensure_schema(cur)
            cur.execute(
                f"""
                SELECT count(*), coalesce(sum(amount), 0)
                FROM {_FIXTURE_SCHEMA}.bronze_orders WHERE run_id = %s
                """,
                (run_id,),
            )
            commerce_orders, amount_total = cur.fetchone()
            cur.execute(f"SELECT count(*) FROM {_FIXTURE_SCHEMA}.weather_daily WHERE run_id = %s", (run_id,))
            weather_rows = int(cur.fetchone()[0])
            cur.execute(f"DELETE FROM {_FIXTURE_SCHEMA}.candidate_daily WHERE run_id = %s", (run_id,))
            cur.execute(
                f"INSERT INTO {_FIXTURE_SCHEMA}.candidate_daily VALUES (%s, %s, %s, %s, %s)",
                (run_id, business_date, int(commerce_orders), weather_rows, amount_total),
            )
        expected = {"commerce_orders": len(_ORDER_ROWS), "weather_rows": len(_WEATHER_ROWS)}
        actual = {"commerce_orders": int(commerce_orders), "weather_rows": weather_rows}
        return {
            **spec,
            "stage": "dbt_candidate_build",
            "upstream_count": len(upstreams),
            "expected_controls": expected,
            "actual_controls": actual,
            "layer_counts": {"raw": sum(actual.values()), "core": sum(actual.values()), "marts": 1, "dq": 1},
            "status": "CI_FIXTURE",
        }

    def evaluate_dq_gates(self, spec: dict[str, Any], dbt_build: dict[str, Any]) -> dict[str, Any]:
        run_id = self._run_id(spec)
        expected = dict(dbt_build.get("expected_controls") or {})
        actual = dict(dbt_build.get("actual_controls") or {})
        passed = expected == actual and all(int(value) > 0 for value in actual.values())
        verdict = "PASS" if passed else "FAIL"
        with self._connect() as conn, conn.cursor() as cur:
            self._ensure_schema(cur)
            cur.execute(f"DELETE FROM {_FIXTURE_SCHEMA}.dq_results WHERE run_id = %s", (run_id,))
            cur.execute(
                f"INSERT INTO {_FIXTURE_SCHEMA}.dq_results VALUES (%s, %s, %s, %s)",
                (run_id, verdict, int(actual.get("commerce_orders", 0)), int(actual.get("weather_rows", 0))),
            )
        return {
            **dbt_build,
            "stage": "dq_gates_enforce",
            "passed": passed,
            "status": verdict,
            "shadow_dq_verdict": verdict,
            "enforced_safety_verdict": "PASS" if actual else "FAIL",
        }

    def publish_wap(self, spec: dict[str, Any], gate_result: dict[str, Any]) -> dict[str, Any]:
        run_id = self._run_id(spec)
        published_at = datetime.now(timezone.utc)
        published = bool(gate_result.get("passed"))
        if published:
            with self._connect() as conn, conn.cursor() as cur:
                self._ensure_schema(cur)
                cur.execute(
                    f"""
                    INSERT INTO {_FIXTURE_SCHEMA}.mart_daily
                    SELECT run_id, business_date, commerce_orders, weather_rows, amount_total, %s
                    FROM {_FIXTURE_SCHEMA}.candidate_daily WHERE run_id = %s
                    ON CONFLICT (run_id) DO UPDATE SET
                        business_date = excluded.business_date,
                        commerce_orders = excluded.commerce_orders,
                        weather_rows = excluded.weather_rows,
                        amount_total = excluded.amount_total,
                        published_at = excluded.published_at
                    """,
                    (published_at, run_id),
                )
        return {
            **gate_result,
            "stage": "wap_publish",
            "published": published,
            "published_at": published_at.isoformat().replace("+00:00", "Z") if published else None,
            "publication_version": f"ci-fixture-{run_id[:8]}",
        }

    def persist_run_metadata(
        self, spec: dict[str, Any], publish_result: dict[str, Any] | None
    ) -> dict[str, Any]:
        run_id = self._run_id(spec)
        envelope = dict(spec.get("run_envelope") or spec)
        published = bool((publish_result or {}).get("published"))
        expected = dict((publish_result or {}).get("expected_controls") or {})
        actual = dict((publish_result or {}).get("actual_controls") or {})
        status = "SUCCESS" if published else "FAILED"
        with self._connect() as conn, conn.cursor() as cur:
            self._ensure_schema(cur)
            cur.execute(
                f"""
                INSERT INTO {_FIXTURE_SCHEMA}.run_metadata
                VALUES (%s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (run_id) DO UPDATE SET
                    dag_run_id = excluded.dag_run_id,
                    logical_date = excluded.logical_date,
                    status = excluded.status,
                    commerce_orders = excluded.commerce_orders,
                    weather_rows = excluded.weather_rows,
                    published_at = excluded.published_at
                """,
                (
                    run_id,
                    str(envelope.get("dag_run_id", "ci_fixture")),
                    date.fromisoformat(str(envelope.get("logical_date"))),
                    status,
                    int(actual.get("commerce_orders", 0)),
                    int(actual.get("weather_rows", 0)),
                    (publish_result or {}).get("published_at"),
                ),
            )
        return {
            **envelope,
            "stage": "write_run_metadata",
            "status": status,
            "run_classification": "CI_FIXTURE",
            "dry_run": True,
            "expected_controls": expected,
            "actual_controls": actual,
            "layer_counts": dict((publish_result or {}).get("layer_counts") or {}),
            "job_ids": [],
            "billed_bytes": 0,
            "estimated_cost_usd": 0.0,
            "published_at": (publish_result or {}).get("published_at"),
            "published": published,
            "fixture_only": True,
        }

    def notify_status(self, metadata: dict[str, Any] | None) -> dict[str, Any]:
        if not isinstance(metadata, dict):
            raise SoakBoundaryError("M8 fixture notifier requires run metadata")
        return {
            "event_type": "CI_FIXTURE_HEARTBEAT",
            "severity": "INFO",
            "run_id": metadata.get("run_id"),
            "status": metadata.get("status"),
            "notified": False,
            "cloud_writes": 0,
            "fixture_only": True,
        }
