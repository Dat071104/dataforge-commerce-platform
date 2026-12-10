"""Read-only M8 adaptive volume check; the first live run is gated at D7."""

from __future__ import annotations

import json
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

from dataforge.soak.adaptive_volume import evaluate_adaptive_volume, select_daily_observations
from scripts.m8_restore_drill import (
    LOCATION,
    M8_FREEZE_PATH,
    RestoreDrillError,
    _assert_outside_p3,
    _read_json,
    _run_read_query,
)

D7_DATE = date(2026, 12, 17)
ICT = ZoneInfo("Asia/Ho_Chi_Minh")
M8_ADAPTIVE_RECEIPT = Path("codex/runs/M8.2/adaptive_volume_receipt.json")


def require_live_adaptive_window(now: datetime) -> date:
    """Refuse live reads before D7 or during the M5 soak blackout."""
    local_now = now.astimezone(ICT)
    if local_now.date() < D7_DATE:
        raise RestoreDrillError("B-R3 live check waits until D7 (2026-12-17)")
    _assert_outside_p3(now)
    return local_now.date()


def _rows_to_mappings(rows: list[object]) -> list[dict[str, object]]:
    names = (
        "run_id",
        "attempt",
        "logical_date",
        "run_classification",
        "slo_qualifying",
        "is_late_recovery",
        "status",
        "ended_at",
        "actual_controls_json",
    )
    mappings = []
    for row in rows:
        mappings.append({name: row[name] for name in names})  # type: ignore[index]
    return mappings


def run_live_check() -> dict[str, object]:
    now = datetime.now(timezone.utc)
    tested_date = require_live_adaptive_window(now)
    freeze = _read_json(M8_FREEZE_PATH)
    project = str(freeze.get("project_id", ""))
    location = str(freeze.get("location", ""))
    if not project or location != LOCATION:
        raise RestoreDrillError("M8 private freeze project/location is unavailable")

    from google.cloud import bigquery

    client = bigquery.Client(project=project, location=location)
    window_days = 28
    first_date = tested_date - timedelta(days=window_days)
    query = f"""
    SELECT run_id, attempt, logical_date, run_classification, slo_qualifying,
           is_late_recovery, status, ended_at, actual_controls_json
    FROM `{project}.m_soak_dq.run_metadata`
    WHERE logical_date BETWEEN @first_date AND @tested_date
    """
    rows, job = _run_read_query(
        client,
        bigquery,
        sql=query,
        purpose="m8-adaptive-volume-check",
        location=location,
        parameters=[
            bigquery.ScalarQueryParameter("first_date", "DATE", first_date),
            bigquery.ScalarQueryParameter("tested_date", "DATE", tested_date),
        ],
    )
    mappings = _rows_to_mappings(rows)
    results: dict[str, object] = {}
    for domain in ("commerce", "weather"):
        tested_observation = select_daily_observations(
            mappings,
            domain=domain,
            tested_date=tested_date + timedelta(days=1),
            as_of_utc=now,
            window_days=1,
        ).get(tested_date)
        if tested_observation is None:
            result: dict[str, object] = {
                "label": "ADVISORY",
                "status": "MISSING_TESTED_OBSERVATION",
                "domain": domain,
                "tested_date": tested_date.isoformat(),
            }
        else:
            result = evaluate_adaptive_volume(
                mappings,
                domain=domain,
                tested_date=tested_date,
                observed_value=tested_observation,
                as_of_utc=now,
                window_days=window_days,
                min_observations=7,
                k=3.5,
                scale_floor=1.0,
            )
        results[domain] = result

    receipt: dict[str, object] = {
        "status": "ADVISORY_ONLY",
        "tested_date": tested_date.isoformat(),
        "window_days": window_days,
        "minimum_observations": 7,
        "tested_day_excluded_from_baseline": True,
        "k": 3.5,
        "scale_floor": 1.0,
        "missing_day_behavior": "do not impute; report missing dates; require seven valid distinct prior days",
        "job_id": job.job_id,
        "job_submitted_at_utc": job.created.astimezone(timezone.utc).isoformat().replace("+00:00", "Z"),
        "job_started_at_utc": job.started.astimezone(timezone.utc).isoformat().replace("+00:00", "Z"),
        "job_ended_at_utc": job.ended.astimezone(timezone.utc).isoformat().replace("+00:00", "Z"),
        "estimated_bytes": int(job.total_bytes_processed or 0),
        "billed_bytes": int(job.total_bytes_billed or 0),
        "on_demand_cost_estimate_usd": round((int(job.total_bytes_billed or 0) / (1024**4)) * 6.25, 8),
        "domains": results,
        "deployment_or_gate_change": "none",
    }
    M8_ADAPTIVE_RECEIPT.parent.mkdir(parents=True, exist_ok=True)
    M8_ADAPTIVE_RECEIPT.write_text(json.dumps(receipt, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return receipt


def main() -> int:
    try:
        print(json.dumps(run_live_check(), indent=2, sort_keys=True))
        return 0
    except Exception as exc:
        print(f"M8 adaptive check stopped: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
