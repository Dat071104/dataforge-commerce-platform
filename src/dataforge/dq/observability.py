"""Read-only Week 9 monitors over DQ results, INFORMATION_SCHEMA, and weather."""
from __future__ import annotations

import argparse
import hashlib
import json
import re
import sys
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Protocol, cast
from uuid import uuid4
from zoneinfo import ZoneInfo

import requests

from .results import DQResult, require_isolated_dataset

_M5_PROJECT_RE = re.compile(r"^[a-z][a-z0-9-]{4,28}[a-z0-9]$")
_LOG_NAME_RE = re.compile(r"^[A-Za-z0-9_.-]{1,128}$")

PROJECT_ID = "dataforge-p7-lab-d0f725"
REPO_ROOT = Path(__file__).resolve().parents[3]
CONTRACT_PATH = REPO_ROOT / "contracts" / "weather_landing.v1.yaml"
RUNBOOK_BASE_URL = (
    "https://github.com/Dat071104/dataforge-commerce-platform/blob/main/docs/week9/runbooks"
)
_RUNBOOKS = {
    "DQ_GATE_FAILED": "DQ_GATE_FAILED.md",
    "SCHEMA_DRIFT": "SCHEMA_DRIFT.md",
    "FRESHNESS_BREACH": "FRESHNESS_BREACH.md",
    "VOLUME_ANOMALY": "VOLUME_ANOMALY.md",
    "DQ_HEARTBEAT": "DQ_HEARTBEAT.md",
}
_EVENT_TYPE_BY_CHECK = {
    "G1.LANDING.SCHEMA": "SCHEMA_DRIFT",
    "G1.LANDING.SCHEMA_ADDITIVE": "SCHEMA_DRIFT",
    "G1.LANDING.ROWS_PER_DATE": "VOLUME_ANOMALY",
    "G2.SOURCE.FRESHNESS": "FRESHNESS_BREACH",
    "MONITOR.WEATHER.TEMP_DISTRIBUTION": "VOLUME_ANOMALY",
}


@dataclass(frozen=True)
class DQEvent:
    event_type: str
    run_id: str
    check_id: str
    severity: str
    status: str
    dataset: str
    event_date: str
    runbook_url: str
    failing_rows: int
    observed: dict[str, Any]
    threshold: Any
    published: bool | None
    failing_rows_query: str

    def as_log_payload(self) -> dict[str, Any]:
        return {
            "event_type": self.event_type,
            "run_id": self.run_id,
            "check_id": self.check_id,
            "severity": self.severity,
            "status": self.status,
            "dataset": self.dataset,
            "date": self.event_date,
            "runbook_url": self.runbook_url,
            "failing_rows": self.failing_rows,
            "observed": self.observed,
            "threshold": self.threshold,
            "published": self.published,
            "failing_rows_query": self.failing_rows_query,
        }


class MonitorSource(Protocol):
    def read_dq_results(self, run_date: date) -> list[dict[str, Any]]: ...

    def read_columns(self, dataset: str) -> list[dict[str, Any]]: ...

    def read_latest_landed_at(self, dataset: str) -> datetime | None: ...

    def read_temperature_distribution(
        self, dataset: str, as_of_date: date
    ) -> list[dict[str, Any]]: ...


class EventSink(Protocol):
    def write(self, event: DQEvent) -> None: ...


class JsonlEventSink:
    """Local structured-event sink for tests and offline evidence."""

    def __init__(self, path: str | Path) -> None:
        self.path = Path(path)

    def write(self, event: DQEvent) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self.path.open("a", encoding="utf-8", newline="\n") as stream:
            stream.write(json.dumps(event.as_log_payload(), sort_keys=True) + "\n")


class CloudLoggingEventSink:
    """Write structured events with reused credentials and batched entries:write (PM1-A1)."""

    MAX_ENTRIES_PER_BATCH = 500
    DEFAULT_MAX_ATTEMPTS = 3

    def __init__(
        self,
        project: str = PROJECT_ID,
        http: Any | None = None,
        *,
        log_name: str = "dataforge-week9-dq",
        credentials_factory: Callable[[], Any] | None = None,
        sleep_fn: Callable[[float], None] | None = None,
        max_attempts: int = DEFAULT_MAX_ATTEMPTS,
    ) -> None:
        if not _LOG_NAME_RE.fullmatch(log_name):
            raise ValueError(f"invalid Cloud Logging log_name: {log_name!r}")
        if log_name.startswith("dataforge-m5-"):
            if not _M5_PROJECT_RE.fullmatch(project):
                raise ValueError("M5 soak log writes require a valid GCP project ID")
        elif project != PROJECT_ID:
            raise ValueError("DQ event logs are restricted to the approved DataForge project")
        if max_attempts < 1:
            raise ValueError("max_attempts must be at least 1")
        self.project = project
        self.log_name = log_name
        self.http = http or requests
        self._credentials_factory = credentials_factory
        self._sleep = sleep_fn or time.sleep
        self.max_attempts = max_attempts
        self._credentials: Any | None = None
        self.batches_written = 0
        self.retry_count = 0

    def _bearer_token(self, *, force_refresh: bool = False) -> str:
        from google.auth import default
        from google.auth.transport.requests import Request

        try:
            if self._credentials is None:
                if self._credentials_factory is not None:
                    self._credentials = self._credentials_factory()
                else:
                    self._credentials, _ = default(
                        scopes=["https://www.googleapis.com/auth/cloud-platform"]
                    )
            creds = cast(Any, self._credentials)
            if force_refresh or not getattr(creds, "valid", False) or not getattr(creds, "token", None):
                creds.refresh(Request())
            token = getattr(creds, "token", None)
            if not isinstance(token, str) or not token:
                raise RuntimeError("missing token")
            return token
        except Exception:
            raise RuntimeError("Cloud Logging credentials could not be refreshed") from None

    def _build_entry(
        self,
        json_payload: Mapping[str, Any],
        *,
        severity: str,
        insert_id: str,
    ) -> dict[str, Any]:
        return {
            "logName": f"projects/{self.project}/logs/{self.log_name}",
            "insertId": insert_id,
            "resource": {
                "type": "global",
                "labels": {"project_id": self.project},
            },
            "severity": severity,
            "jsonPayload": dict(json_payload),
        }

    def _entry_for(self, event: DQEvent) -> dict[str, Any]:
        insert_id = hashlib.sha256(
            f"{event.run_id}:{event.check_id}:{event.event_type}:{event.status}:{event.event_date}".encode(
                "utf-8"
            )
        ).hexdigest()[:32]
        return self._build_entry(
            event.as_log_payload(),
            severity=_logging_severity(event),
            insert_id=insert_id,
        )

    def _post_batch(self, batch_entries: list[dict[str, Any]]) -> None:
        token = self._bearer_token()
        payload = {"entries": batch_entries, "partialSuccess": True}
        refreshed_on_401 = False
        for attempt in range(1, self.max_attempts + 1):
            try:
                response = self.http.post(
                    "https://logging.googleapis.com/v2/entries:write",
                    headers={"Authorization": f"Bearer {token}"},
                    json=payload,
                    timeout=(5, 20),
                )
            except requests.RequestException:
                if attempt < self.max_attempts:
                    self.retry_count += 1
                    self._sleep(min(2.0 ** (attempt - 1), 4.0))
                    continue
                raise RuntimeError("structured DQ log write failed") from None
            if 200 <= response.status_code < 300:
                self.batches_written += 1
                return
            if response.status_code == 401 and not refreshed_on_401 and attempt < self.max_attempts:
                refreshed_on_401 = True
                self.retry_count += 1
                token = self._bearer_token(force_refresh=True)
                continue
            if response.status_code in {429, 500, 502, 503, 504} and attempt < self.max_attempts:
                self.retry_count += 1
                self._sleep(min(2.0 ** (attempt - 1), 4.0))
                continue
            raise RuntimeError("structured DQ log write was rejected")

    def write_payload_batch(
        self,
        items: Sequence[tuple[Mapping[str, Any], str, str]],
    ) -> None:
        """Persist pre-validated ``(json_payload, severity, insert_id)`` structured entries."""
        entries = [
            self._build_entry(payload, severity=severity, insert_id=insert_id)
            for payload, severity, insert_id in items
        ]
        for index in range(0, len(entries), self.MAX_ENTRIES_PER_BATCH):
            self._post_batch(entries[index : index + self.MAX_ENTRIES_PER_BATCH])

    def write_batch(self, events: Sequence[DQEvent]) -> None:
        """Persist all structured events using one reused credential and batched requests."""
        entries = [self._entry_for(event) for event in events]
        for index in range(0, len(entries), self.MAX_ENTRIES_PER_BATCH):
            self._post_batch(entries[index : index + self.MAX_ENTRIES_PER_BATCH])

    def write(self, event: DQEvent) -> None:
        self.write_batch([event])


class BigQueryMonitorSource:
    """Read monitor inputs only from the W9 DQ table and isolated weather datasets."""

    def __init__(self, project: str = PROJECT_ID, client: Any | None = None) -> None:
        if project != PROJECT_ID:
            raise ValueError("DQ monitors are restricted to the approved DataForge project")
        self.project = project
        if client is None:
            from google.cloud import bigquery

            client = bigquery.Client(project=project)
        self.client = client

    def _query(self, sql: str, parameters: list[Any]) -> list[dict[str, Any]]:
        from google.cloud import bigquery

        config = bigquery.QueryJobConfig(
            query_parameters=parameters,
            maximum_bytes_billed=1024**3,
            labels={"application": "dataforge", "phase": "week9", "action": "monitor"},
        )
        job = self.client.query(sql, job_config=config, location="us-central1")
        return [dict(row.items()) for row in job.result()]

    def read_dq_results(self, run_date: date) -> list[dict[str, Any]]:
        from google.cloud import bigquery

        return self._query(
            f"""
            SELECT run_id, check_id, layer, severity, status, observed, threshold,
                   failing_rows, contract_version, ts
            FROM `{self.project}.dataforge_dq.dq_results`
            WHERE DATE(ts) = @run_date
            ORDER BY ts, check_id
            """,
            [bigquery.ScalarQueryParameter("run_date", "DATE", run_date)],
        )

    def read_columns(self, dataset: str) -> list[dict[str, Any]]:
        from google.cloud import bigquery

        require_isolated_dataset(dataset)
        return self._query(
            f"""
            SELECT column_name, data_type, is_nullable
            FROM `{self.project}.{dataset}.INFORMATION_SCHEMA.COLUMNS`
            WHERE table_name = @table_name
            ORDER BY ordinal_position
            """,
            [bigquery.ScalarQueryParameter("table_name", "STRING", "weather_landing")],
        )

    def read_latest_landed_at(self, dataset: str) -> datetime | None:
        require_isolated_dataset(dataset)
        rows = self._query(
            f"""
            SELECT MAX(landed_at) AS latest_landed_at
            FROM `{self.project}.{dataset}.weather_landing`
            WHERE observation_date >= DATE_SUB(
              CURRENT_DATE('Asia/Ho_Chi_Minh'), INTERVAL 60 DAY
            )
            """,
            [],
        )
        if not rows:
            return None
        return rows[0].get("latest_landed_at")

    def read_temperature_distribution(
        self, dataset: str, as_of_date: date
    ) -> list[dict[str, Any]]:
        from google.cloud import bigquery

        require_isolated_dataset(dataset)
        query = f"""
            WITH period_stats AS (
              SELECT
                province_id,
                AVG(IF(
                  observation_date BETWEEN DATE_SUB(@as_of_date, INTERVAL 60 DAY)
                    AND DATE_SUB(@as_of_date, INTERVAL 31 DAY),
                  temp_max_c, NULL
                )) AS baseline_mean_c,
                STDDEV_POP(IF(
                  observation_date BETWEEN DATE_SUB(@as_of_date, INTERVAL 60 DAY)
                    AND DATE_SUB(@as_of_date, INTERVAL 31 DAY),
                  temp_max_c, NULL
                )) AS baseline_stddev_c,
                COUNTIF(
                  observation_date BETWEEN DATE_SUB(@as_of_date, INTERVAL 60 DAY)
                    AND DATE_SUB(@as_of_date, INTERVAL 31 DAY)
                  AND temp_max_c IS NOT NULL
                ) AS baseline_days,
                AVG(IF(
                  observation_date BETWEEN DATE_SUB(@as_of_date, INTERVAL 30 DAY)
                    AND @as_of_date,
                  temp_max_c, NULL
                )) AS recent_mean_c,
                STDDEV_POP(IF(
                  observation_date BETWEEN DATE_SUB(@as_of_date, INTERVAL 30 DAY)
                    AND @as_of_date,
                  temp_max_c, NULL
                )) AS recent_stddev_c,
                COUNTIF(
                  observation_date BETWEEN DATE_SUB(@as_of_date, INTERVAL 30 DAY)
                    AND @as_of_date
                  AND temp_max_c IS NOT NULL
                ) AS recent_days
              FROM `{self.project}.{dataset}.weather_landing`
              WHERE observation_date BETWEEN DATE_SUB(@as_of_date, INTERVAL 60 DAY)
                AND @as_of_date
              GROUP BY province_id
            )
            SELECT
              province_id,
              baseline_mean_c,
              baseline_stddev_c,
              baseline_days,
              recent_mean_c,
              recent_stddev_c,
              recent_days,
              SAFE_DIVIDE(
                ABS(recent_mean_c - baseline_mean_c),
                GREATEST(baseline_stddev_c, 0.5)
              ) AS mean_z_score,
              SAFE_DIVIDE(
                ABS(recent_stddev_c - baseline_stddev_c),
                GREATEST(baseline_stddev_c, 0.5)
              ) AS stddev_z_score
            FROM period_stats
            WHERE baseline_days >= 20 AND recent_days >= 20
            """
        return self._query(
            query,
            [bigquery.ScalarQueryParameter("as_of_date", "DATE", as_of_date)],
        )


def _as_object(value: Any) -> dict[str, Any]:
    if isinstance(value, dict):
        return value
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
        except json.JSONDecodeError:
            return {"summary": value}
        return parsed if isinstance(parsed, dict) else {"summary": parsed}
    return {"summary": value}


def _row_ts(row: dict[str, Any]) -> datetime | None:
    value = row.get("ts")
    if isinstance(value, str):
        value = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if isinstance(value, datetime) and value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value if isinstance(value, datetime) else None


def _event_type(check_id: str) -> str:
    return _EVENT_TYPE_BY_CHECK.get(check_id, "DQ_GATE_FAILED")


def _event_date(row: dict[str, Any], observed: dict[str, Any], fallback: date) -> str:
    value = observed.get("date")
    if isinstance(value, str):
        try:
            parsed = date.fromisoformat(value)
            if parsed.isoformat() == value:
                return value
        except ValueError:
            pass
    ts = row.get("ts")
    if isinstance(ts, datetime):
        return ts.date().isoformat()
    if isinstance(ts, str) and len(ts) >= 10:
        return ts[:10]
    return fallback.isoformat()


def _failing_rows_query(project: str, run_id: str, check_id: str) -> str:
    safe_run = run_id.replace("'", "''")
    safe_check = check_id.replace("'", "''")
    return (
        f"SELECT run_id, check_id, failing_rows, observed, threshold "
        f"FROM `{project}.dataforge_dq.dq_results` "
        f"WHERE run_id = '{safe_run}' AND check_id = '{safe_check}' LIMIT 5"
    )


def event_from_result(
    row: dict[str, Any], *, dataset: str, fallback_date: date, project: str = PROJECT_ID
) -> DQEvent | None:
    """Map recorded DQ results to an event; do not re-evaluate the gate."""
    check_id = str(row.get("check_id") or "")
    severity = str(row.get("severity") or "None")
    status = str(row.get("status") or "").upper()
    if not check_id or severity == "None" or status not in {"PASS", "FAIL", "WARN"}:
        return None
    observed = _as_object(row.get("observed"))
    row_dataset = observed.get("dataset")
    if row_dataset != dataset:
        return None
    run_id = str(row.get("run_id") or "unknown-run")
    event_type = _event_type(check_id)
    event_date = _event_date(row, observed, fallback_date)
    publish_action = observed.get("publish_action")
    published_value = observed.get("published")
    if isinstance(published_value, bool):
        published = published_value
    elif publish_action == "BLOCK":
        published = False
    elif status == "WARN":
        published = True
    else:
        published = not (severity == "P1" and status == "FAIL")
    return DQEvent(
        event_type=event_type,
        run_id=run_id,
        check_id=check_id,
        severity=severity,
        status=status,
        dataset=dataset,
        event_date=event_date,
        runbook_url=f"{RUNBOOK_BASE_URL}/{_RUNBOOKS[event_type]}",
        failing_rows=int(row.get("failing_rows") or 0),
        observed=observed,
        threshold=_as_object(row.get("threshold")),
        published=published,
        failing_rows_query=_failing_rows_query(project, run_id, check_id),
    )


def dq_events_from_results(
    results: Sequence[DQResult],
    *,
    dataset: str,
    fallback_date: date,
    project: str = PROJECT_ID,
) -> list[DQEvent]:
    """Convert recorded DQResult rows into DQEvent payloads for routing verification."""
    events: list[DQEvent] = []
    for row in results:
        event = event_from_result(
            row.as_row(),
            dataset=dataset,
            fallback_date=fallback_date,
            project=project,
        )
        if event is not None:
            events.append(event)
    return events


def load_weather_contract(path: Path = CONTRACT_PATH) -> dict[str, str]:
    import yaml

    document = yaml.safe_load(path.read_text(encoding="utf-8"))
    tables = document.get("schema", [])
    if not tables or not isinstance(tables[0].get("properties"), list):
        raise ValueError("weather landing contract does not contain property definitions")
    return {
        str(prop["name"]): str(prop["physicalType"]).upper()
        for prop in tables[0]["properties"]
    }


def _schema_event(
    *,
    check_id: str,
    severity: str,
    status: str,
    run_id: str,
    dataset: str,
    event_date: date,
    observed: dict[str, Any],
    threshold: Any,
    failing_rows: int,
    project: str,
) -> DQEvent:
    return DQEvent(
        event_type="SCHEMA_DRIFT",
        run_id=run_id,
        check_id=check_id,
        severity=severity,
        status=status,
        dataset=dataset,
        event_date=event_date.isoformat(),
        runbook_url=f"{RUNBOOK_BASE_URL}/SCHEMA_DRIFT.md",
        failing_rows=failing_rows,
        observed={**observed, "date": event_date.isoformat(), "dataset": dataset},
        threshold=threshold,
        published=(status != "FAIL" or severity != "P1"),
        failing_rows_query=(
            f"SELECT column_name, data_type, is_nullable FROM `{project}.{dataset}.INFORMATION_SCHEMA.COLUMNS` "
            "WHERE table_name = 'weather_landing'"
        ),
    )


def schema_drift_events(
    expected: dict[str, str],
    actual_rows: list[dict[str, Any]],
    *,
    run_id: str,
    dataset: str,
    event_date: date,
    project: str = PROJECT_ID,
) -> list[DQEvent]:
    """Compare INFORMATION_SCHEMA metadata with the ODCS physical schema."""
    if not actual_rows:
        # An absent isolated table is setup-incomplete, not evidence of schema drift.
        return []
    actual = {
        str(row["column_name"]): {
            "data_type": str(row["data_type"]).upper(),
            "nullable": str(row["is_nullable"]).upper() == "YES",
        }
        for row in actual_rows
    }
    missing = sorted(set(expected) - set(actual))
    type_changes = sorted(
        name
        for name in set(expected) & set(actual)
        if actual[name]["data_type"] != expected[name]
    )
    additions = sorted(set(actual) - set(expected))
    required_additions = [name for name in additions if not actual[name]["nullable"]]
    nullable_additions = [name for name in additions if actual[name]["nullable"]]
    events: list[DQEvent] = []
    if missing or type_changes or required_additions:
        events.append(
            _schema_event(
                check_id="G1.LANDING.SCHEMA",
                severity="P1",
                status="FAIL",
                run_id=run_id,
                dataset=dataset,
                event_date=event_date,
                observed={
                    "missing_columns": missing,
                    "type_changes": {
                        name: {"expected": expected[name], "actual": actual[name]["data_type"]}
                        for name in type_changes
                    },
                    "unexpected_required_columns": required_additions,
                },
                threshold={"required_columns": expected},
                failing_rows=len(missing) + len(type_changes) + len(required_additions),
                project=project,
            )
        )
    if nullable_additions:
        events.append(
            _schema_event(
                check_id="G1.LANDING.SCHEMA_ADDITIVE",
                severity="P2",
                status="WARN",
                run_id=run_id,
                dataset=dataset,
                event_date=event_date,
                observed={"nullable_additions": nullable_additions},
                threshold={"unknown_nullable_columns": "warn and publish"},
                failing_rows=0,
                project=project,
            )
        )
    if not events:
        for check_id, severity in (
            ("G1.LANDING.SCHEMA", "P1"),
            ("G1.LANDING.SCHEMA_ADDITIVE", "P2"),
        ):
            events.append(
                _schema_event(
                    check_id=check_id,
                    severity=severity,
                    status="PASS",
                    run_id=run_id,
                    dataset=dataset,
                    event_date=event_date,
                    observed={},
                    threshold={"required_columns": expected},
                    failing_rows=0,
                    project=project,
                )
            )
    return events


def temperature_distribution_event(
    rows: list[dict[str, Any]], *, dataset: str, event_date: date, run_id: str
) -> DQEvent:
    """Create a P2 finding from the monitor's 30-day baseline query output."""
    anomalies = []
    for row in rows:
        mean_z = float(row.get("mean_z_score") or 0)
        stddev_z = float(row.get("stddev_z_score") or 0)
        if mean_z > 3 or stddev_z > 3:
            anomalies.append(
                {
                    "province_id": row.get("province_id"),
                    "mean_z_score": round(mean_z, 3),
                    "stddev_z_score": round(stddev_z, 3),
                    "baseline_days": int(row.get("baseline_days") or 0),
                    "recent_days": int(row.get("recent_days") or 0),
                }
            )
    return DQEvent(
        event_type="VOLUME_ANOMALY",
        run_id=run_id,
        check_id="MONITOR.WEATHER.TEMP_DISTRIBUTION",
        severity="P2",
        status="WARN" if anomalies else "PASS",
        dataset=dataset,
        event_date=event_date.isoformat(),
        runbook_url=f"{RUNBOOK_BASE_URL}/VOLUME_ANOMALY.md",
        failing_rows=len(anomalies),
        observed={
            "monitor_type": "temperature_distribution",
            "anomalies": anomalies,
            "date": event_date.isoformat(),
            "dataset": dataset,
        },
        threshold={"minimum_days_per_window": 20, "max_z_score": 3},
        published=True,
        failing_rows_query=(
            f"SELECT province_id, observation_date, temp_max_c FROM `{PROJECT_ID}.{dataset}.weather_landing` "
            f"WHERE observation_date BETWEEN DATE_SUB(DATE '{event_date.isoformat()}', INTERVAL 30 DAY) "
            f"AND DATE '{event_date.isoformat()}' ORDER BY province_id, observation_date LIMIT 5"
        ),
    )


SLO_TIMEZONE = ZoneInfo("Asia/Ho_Chi_Minh")
SLO_DEADLINE_HOUR_ICT = 10
SLO_DEADLINE_MINUTE_ICT = 0
WINDOW_START_HOUR_ICT = 8
WINDOW_START_MINUTE_ICT = 15


def evaluate_slo_freshness_event(
    latest_published_at: datetime | str | None = None,
    *,
    latest_landed_at: datetime | str | None = None,
    dataset: str,
    run_date: date,
    run_id: str,
    now_utc: datetime | None = None,
    project: str = PROJECT_ID,
) -> DQEvent:
    """Evaluate freshness against the declared 10:00 ICT publication SLO using Gold published_at."""
    require_isolated_dataset(dataset)
    current_utc = (now_utc or datetime.now(timezone.utc)).astimezone(timezone.utc)
    if current_utc.tzinfo is None:
        raise ValueError("now_utc must be timezone-aware")
    current_ict = current_utc.astimezone(SLO_TIMEZONE)
    deadline_ict = datetime(
        run_date.year,
        run_date.month,
        run_date.day,
        SLO_DEADLINE_HOUR_ICT,
        SLO_DEADLINE_MINUTE_ICT,
        tzinfo=SLO_TIMEZONE,
    )
    window_start_ict = deadline_ict - timedelta(hours=1, minutes=45)  # 08:15 ICT

    raw_ts = latest_published_at if latest_published_at is not None else latest_landed_at
    published_dt: datetime | None
    if isinstance(raw_ts, str):
        published_dt = datetime.fromisoformat(raw_ts.replace("Z", "+00:00"))
    else:
        published_dt = raw_ts
    if published_dt is not None and published_dt.tzinfo is None:
        published_dt = published_dt.replace(tzinfo=timezone.utc)

    age_hours = (
        round((current_utc - published_dt.astimezone(timezone.utc)).total_seconds() / 3600, 3)
        if published_dt is not None
        else None
    )
    published_ict = published_dt.astimezone(SLO_TIMEZONE) if published_dt is not None else None
    past_deadline = current_ict >= deadline_ict

    if not past_deadline:
        # Before today's 10:00 ICT SLO deadline, only fail if yesterday's publish also missed the 26h bound.
        passed = True if age_hours is None else age_hours <= 26.0
    elif published_dt is None or published_ict is None:
        passed = False
    else:
        passed = window_start_ict <= published_ict <= deadline_ict

    severity = "P2" if passed else "P1"
    status = "PASS" if passed else "FAIL"
    return DQEvent(
        event_type="FRESHNESS_BREACH",
        run_id=run_id,
        check_id="G2.SOURCE.FRESHNESS",
        severity=severity,
        status=status,
        dataset=dataset,
        event_date=run_date.isoformat(),
        runbook_url=f"{RUNBOOK_BASE_URL}/{_RUNBOOKS['FRESHNESS_BREACH']}",
        failing_rows=0 if passed else 1,
        observed={
            "dataset": dataset,
            "date": run_date.isoformat(),
            "slo_deadline_ict": deadline_ict.isoformat(),
            "window_start_ict": window_start_ict.isoformat(),
            "evaluated_at_ict": current_ict.isoformat(),
            "published_at": published_dt.astimezone(timezone.utc).isoformat()
            if published_dt is not None
            else None,
            "age_hours": age_hours,
        },
        threshold={
            "slo_deadline_ict": "10:00 Asia/Ho_Chi_Minh",
            "warn_after_hours": 24,
            "error_after_hours": 26,
        },
        published=True if passed else False,
        failing_rows_query=(
            f"SELECT MAX(observation_date) AS latest_observation_date "
            f"FROM `{project}.{dataset}.mart_weather_province_daily` "
            "WHERE observation_date >= DATE_SUB(CURRENT_DATE('Asia/Ho_Chi_Minh'), INTERVAL 60 DAY)"
        ),
    )


def heartbeat_event(*, dataset: str, event_date: date, run_id: str) -> DQEvent:
    return DQEvent(
        event_type="DQ_HEARTBEAT",
        run_id=run_id,
        check_id="ALERTING.DQ_HEARTBEAT",
        severity="P3",
        status="PASS",
        dataset=dataset,
        event_date=event_date.isoformat(),
        runbook_url=f"{RUNBOOK_BASE_URL}/DQ_HEARTBEAT.md",
        failing_rows=0,
        observed={"date": event_date.isoformat(), "dataset": dataset},
        threshold={"successful_g2_result": "present"},
        published=True,
        failing_rows_query=(
            f"SELECT run_id, check_id, status, ts FROM `{PROJECT_ID}.dataforge_dq.dq_results` "
            "WHERE status = 'PASS' AND layer = 'G2' ORDER BY ts DESC LIMIT 5"
        ),
    )


def run_monitors(
    source: MonitorSource,
    *,
    dataset: str,
    run_date: date,
    contract_columns: dict[str, str] | None = None,
    since: datetime | None = None,
) -> list[DQEvent]:
    """Build monitor events from persisted gate results and metadata.

    ``since`` is an incremental watermark: only results written at or after it are routed,
    so gate-test rows or incidents already handled earlier in the day are not re-alerted.
    """
    require_isolated_dataset(dataset)
    expected = contract_columns or load_weather_contract()
    rows = source.read_dq_results(run_date)
    if since is not None:
        filtered_rows: list[dict[str, Any]] = []
        for row in rows:
            row_timestamp = _row_ts(row)
            if row_timestamp is None or row_timestamp >= since:
                filtered_rows.append(row)
        rows = filtered_rows
    # Rows arrive ordered by ts. Keep only the newest result per (check_id, event date):
    # a FAIL that a later run already fixed must not be re-sent as a new alert after
    # the incident was resolved (R-16).
    latest: dict[tuple[str, str], DQEvent] = {}
    for row in rows:
        event = event_from_result(row, dataset=dataset, fallback_date=run_date)
        if event is not None:
            latest.pop((event.check_id, event.event_date), None)
            latest[(event.check_id, event.event_date)] = event
    events = list(latest.values())
    monitor_run_id = f"monitor-{uuid4().hex}"
    actual_columns = source.read_columns(dataset)
    if actual_columns:
        events.extend(
            schema_drift_events(
                expected,
                actual_columns,
                run_id=monitor_run_id,
                dataset=dataset,
                event_date=run_date,
            )
        )
    latest_landed_at = source.read_latest_landed_at(dataset)
    if latest_landed_at is not None:
        if isinstance(latest_landed_at, str):
            latest_landed_at = datetime.fromisoformat(latest_landed_at.replace("Z", "+00:00"))
        if latest_landed_at.tzinfo is None:
            latest_landed_at = latest_landed_at.replace(tzinfo=timezone.utc)
        age_hours = (
            datetime.now(timezone.utc) - latest_landed_at.astimezone(timezone.utc)
        ).total_seconds() / 3600
        events = [
            replace(
                event,
                observed={
                    **event.observed,
                    "latest_landed_at": latest_landed_at.isoformat(),
                    "age_hours": round(age_hours, 3),
                },
            )
            if event.event_type == "FRESHNESS_BREACH"
            else event
            for event in events
        ]
    events.append(
        temperature_distribution_event(
            source.read_temperature_distribution(dataset, run_date),
            dataset=dataset,
            event_date=run_date,
            run_id=monitor_run_id,
        )
    )
    has_gold_success = any(
        row.get("layer") == "G2"
        and row.get("status") == "PASS"
        and row.get("severity") not in {"None", None}
        and str(row.get("check_id", "")).startswith("G2.WEATHER.")
        and _as_object(row.get("observed")).get("dataset") == dataset
        for row in rows
    )
    if has_gold_success:
        events.append(heartbeat_event(dataset=dataset, event_date=run_date, run_id=monitor_run_id))
    return events


def delivery_failure_event(event: DQEvent, error: Exception) -> DQEvent:
    """A P1 event that reaches email through the DQ gate policy when Slack delivery fails."""
    return replace(
        event,
        event_type="DQ_GATE_FAILED",
        check_id="ALERTING.DELIVERY_FAILED",
        severity="P1",
        status="FAIL",
        runbook_url=f"{RUNBOOK_BASE_URL}/{_RUNBOOKS['DQ_GATE_FAILED']}",
        observed={
            **event.observed,
            "failed_check_id": event.check_id,
            "error_class": type(error).__name__,
        },
    )


def deliver_alerts(events: list[DQEvent], sink: Any, router: Any) -> tuple[dict[str, int], int]:
    """Log every event first, then route each one independently.

    Monitoring email depends only on the structured log, so a Slack or Secret Manager
    failure must neither stop later events from being logged nor be silent.
    """
    if hasattr(sink, "write_batch"):
        sink.write_batch(events)
    else:
        for event in events:
            sink.write(event)
    routes: dict[str, int] = {}
    failures = 0
    for event in events:
        try:
            route = router.route(event)
        except Exception as error:  # noqa: BLE001 - delivery errors are reported as events
            failures += 1
            sink.write(delivery_failure_event(event, error))
            route = "DELIVERY_FAILED"
        routes[route] = routes.get(route, 0) + 1
    return routes, failures


def _logging_severity(event: DQEvent) -> str:
    if event.status == "PASS" or event.severity == "P3":
        return "INFO"
    return "ERROR" if event.severity == "P1" else "WARNING"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dataset", required=True)
    parser.add_argument("--date", required=True, dest="run_date")
    parser.add_argument("--emit-logs", action="store_true")
    parser.add_argument("--send-alerts", action="store_true")
    parser.add_argument(
        "--since",
        help="ISO-8601 timestamp with offset; route only results written at or after it",
    )
    args = parser.parse_args(argv)
    try:
        run_date = date.fromisoformat(args.run_date)
        if run_date.isoformat() != args.run_date:
            raise ValueError("date must use canonical YYYY-MM-DD")
        require_isolated_dataset(args.dataset)
        source = BigQueryMonitorSource()
        since = None
        if args.since:
            since = datetime.fromisoformat(args.since)
            if since.tzinfo is None:
                raise ValueError("--since must include a UTC offset")
        events = run_monitors(source, dataset=args.dataset, run_date=run_date, since=since)
        digest_events: list[DQEvent] = []
        routes: dict[str, int] = {}
        delivery_failures = 0
        if args.send_alerts:
            from .notifications import (
                BigQueryAlertStateStore,
                MemoryDigestSink,
                NotificationRouter,
                SecretManagerWebhookProvider,
                SlackWebhookNotifier,
            )

            digest_sink = MemoryDigestSink()
            router = NotificationRouter(
                state_store=BigQueryAlertStateStore(),
                slack=SlackWebhookNotifier(SecretManagerWebhookProvider()),
                digest=digest_sink,
            )
            sink: EventSink = CloudLoggingEventSink()
            routes, delivery_failures = deliver_alerts(events, sink, router)
            digest_events = digest_sink.events
        elif args.emit_logs:
            cloud_sink = CloudLoggingEventSink()
            cloud_sink.write_batch(events)
        else:
            for event in events:
                print(json.dumps(event.as_log_payload(), sort_keys=True))
    except Exception as exc:
        print(json.dumps({"status": "ERROR", "error": str(exc)}, sort_keys=True), file=sys.stderr)
        return 2
    print(
        json.dumps(
            {
                "events": len(events),
                "logged_to_cloud": args.emit_logs or args.send_alerts,
                "daily_digest_events": len(digest_events),
                "routes": routes,
                "delivery_failures": delivery_failures,
                "daily_digest": [event.as_log_payload() for event in digest_events],
            },
            sort_keys=True,
        )
    )
    return 0
