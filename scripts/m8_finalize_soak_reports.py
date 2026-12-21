#!/usr/bin/env python3
"""Finalize M5 soak SLO report and daily log from verified D0-D11 plus D12-D13 JSON.

Offline-only helper: it never calls GCP. The embedded D0-D11 rows are the verified
read-only evidence captured on 2026-12-21. D12-D13 must be supplied from separate
read-only checks after 10:15 ICT on 2026-12-22 and 2026-12-23; any PENDING marker or
incomplete input fails closed so tracked docs can never carry fabricated claims.
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

PENDING_MARKER = "PENDING_D12_D13"
T0_DATE = date(2026, 12, 10)
FINAL_DATES = (date(2026, 12, 22), date(2026, 12, 23))
DEADLINE_UTC = timezone.utc
# The gate catalog is fixed: 5 P1 enforced-safety checks and 4 P2 shadow-advisory checks.
P1_CHECK_TOTAL = 5
P2_CHECK_TOTAL = 4
EXPECTED_SCHEDULE_DATES: tuple[date, ...] = tuple(
    T0_DATE + timedelta(days=offset) for offset in range(14)
)

VERIFIED_D0_D11: tuple[dict[str, Any], ...] = (
    {
        "day": "D0",
        "scheduled_date": "2026-12-10",
        "business_date": "2026-12-09",
        "commerce": 5472,
        "weather": 3,
        "published_at_utc": "2026-12-10T02:03:36.906Z",
        "margin_min": 56.38,
        "observation": "Same-day check 2026-12-10 ~10:40 ICT; metadata re-read 2026-12-21",
    },
    {
        "day": "D1",
        "scheduled_date": "2026-12-11",
        "business_date": "2026-12-10",
        "commerce": 5472,
        "weather": 3,
        "published_at_utc": "2026-12-11T02:03:07.081Z",
        "margin_min": 56.88,
        "observation": "Late check 2026-12-11 ~23:40 ICT; metadata re-read 2026-12-21",
    },
    {
        "day": "D2",
        "scheduled_date": "2026-12-12",
        "business_date": "2026-12-11",
        "commerce": 5472,
        "weather": 3,
        "published_at_utc": "2026-12-12T02:02:57.605Z",
        "margin_min": 57.04,
        "observation": "Late check 2026-12-14; metadata re-read 2026-12-21",
    },
    {
        "day": "D3",
        "scheduled_date": "2026-12-13",
        "business_date": "2026-12-12",
        "commerce": 15048,
        "weather": 3,
        "published_at_utc": "2026-12-13T02:03:22.934Z",
        "margin_min": 56.62,
        "observation": "Late check 2026-12-14; metadata re-read 2026-12-21",
    },
    {
        "day": "D4",
        "scheduled_date": "2026-12-14",
        "business_date": "2026-12-13",
        "commerce": 6019,
        "weather": 3,
        "published_at_utc": "2026-12-14T02:02:29.577Z",
        "margin_min": 57.51,
        "observation": "Late check 2026-12-14; metadata re-read 2026-12-21",
    },
    {
        "day": "D5",
        "scheduled_date": "2026-12-15",
        "business_date": "2026-12-14",
        "commerce": 5472,
        "weather": 3,
        "published_at_utc": "2026-12-15T02:02:36.375Z",
        "margin_min": 57.39,
        "observation": "After-the-fact check 2026-12-21 10:18-10:22 ICT",
    },
    {
        "day": "D6",
        "scheduled_date": "2026-12-16",
        "business_date": "2026-12-15",
        "commerce": 5472,
        "weather": 3,
        "published_at_utc": "2026-12-16T02:02:41.176Z",
        "margin_min": 57.31,
        "observation": "After-the-fact check 2026-12-21 10:18-10:22 ICT",
    },
    {
        "day": "D7",
        "scheduled_date": "2026-12-17",
        "business_date": "2026-12-16",
        "commerce": 5472,
        "weather": 3,
        "published_at_utc": "2026-12-17T02:02:55.431Z",
        "margin_min": 57.08,
        "observation": "After-the-fact check 2026-12-21 10:18-10:22 ICT",
    },
    {
        "day": "D8",
        "scheduled_date": "2026-12-18",
        "business_date": "2026-12-17",
        "commerce": 5472,
        "weather": 3,
        "published_at_utc": "2026-12-18T02:02:39.879Z",
        "margin_min": 57.34,
        "observation": "After-the-fact check 2026-12-21 10:18-10:22 ICT",
    },
    {
        "day": "D9",
        "scheduled_date": "2026-12-19",
        "business_date": "2026-12-18",
        "commerce": 5472,
        "weather": 3,
        "published_at_utc": "2026-12-19T02:02:31.955Z",
        "margin_min": 57.47,
        "observation": "After-the-fact check 2026-12-21 10:18-10:22 ICT",
    },
    {
        "day": "D10",
        "scheduled_date": "2026-12-20",
        "business_date": "2026-12-19",
        "commerce": 6019,
        "weather": 3,
        "published_at_utc": "2026-12-20T02:02:57.141Z",
        "margin_min": 57.05,
        "observation": "After-the-fact check 2026-12-21 10:18-10:22 ICT",
    },
    {
        "day": "D11",
        "scheduled_date": "2026-12-21",
        "business_date": "2026-12-20",
        "commerce": 6019,
        "weather": 3,
        "published_at_utc": "2026-12-21T02:02:13.394Z",
        "margin_min": 57.78,
        "observation": "After-the-fact check 2026-12-21 10:18-10:22 ICT",
    },
)


class FinalizeError(ValueError):
    """Raised when final D12-D13 evidence is missing, malformed, or inconsistent."""


def _parse_utc(raw: Any) -> datetime:
    if not isinstance(raw, str) or not raw.strip():
        raise FinalizeError("published_at_utc must be a non-empty UTC timestamp string")
    try:
        parsed = datetime.fromisoformat(raw.strip().replace("Z", "+00:00"))
    except ValueError as exc:
        raise FinalizeError(
            f"published_at_utc must be an ISO-8601 timestamp with a valid UTC offset, got {raw!r}"
        ) from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise FinalizeError("published_at_utc must include timezone UTC")
    return parsed.astimezone(DEADLINE_UTC)


def _reject_pending(value: Any, path: str = "input") -> None:
    if isinstance(value, str) and PENDING_MARKER.lower() in value.lower():
        raise FinalizeError(f"{path} contains unfinished placeholder {PENDING_MARKER}")
    if isinstance(value, dict):
        for key, nested in value.items():
            _reject_pending(nested, f"{path}.{key}")
    elif isinstance(value, list):
        for idx, nested in enumerate(value):
            _reject_pending(nested, f"{path}[{idx}]")


def _require_int_positive(record: dict[str, Any], key: str, day: str) -> int:
    value = record.get(key)
    if type(value) is not int or value <= 0:
        raise FinalizeError(f"{day}.{key} must be a positive integer")
    return value


def _normalize_final_day(record: dict[str, Any]) -> dict[str, Any]:
    if not isinstance(record, dict):
        raise FinalizeError("each D12/D13 entry must be a mapping")
    day = str(record.get("day") or "")
    raw_date = str(record.get("scheduled_date") or record.get("logical_date") or "")
    try:
        scheduled = date.fromisoformat(raw_date)
    except ValueError as exc:
        raise FinalizeError(f"{day or 'entry'}.scheduled_date must be YYYY-MM-DD") from exc
    if scheduled not in FINAL_DATES:
        raise FinalizeError(f"scheduled_date {scheduled} is not D12/D13 (2026-12-22/23)")
    expected_day = f"D{12 + FINAL_DATES.index(scheduled)}"
    if day and day != expected_day:
        raise FinalizeError(f"day {day} does not match scheduled_date {scheduled} (expected {expected_day})")
    day = expected_day
    business_raw = record.get("business_date")
    if business_raw:
        try:
            business_date = date.fromisoformat(str(business_raw))
        except ValueError as exc:
            raise FinalizeError(f"{day}.business_date must be YYYY-MM-DD") from exc
    else:
        business_date = scheduled - timedelta(days=1)
    if business_date != scheduled - timedelta(days=1):
        raise FinalizeError(f"{day}.business_date must equal {scheduled - timedelta(days=1)}")

    run_status = str(record.get("run_status") or "").upper()
    if not run_status:
        raise FinalizeError(f"{day}.run_status is required")
    if "classification" not in record or not str(record.get("classification") or "").strip():
        raise FinalizeError(
            f"{day}.classification is required (SCHEDULED|RECOVERY|DRILL|OFF_SLO_DIAGNOSTIC)"
        )
    classification = str(record.get("classification")).upper()
    if classification not in {"SCHEDULED", "RECOVERY", "DRILL", "OFF_SLO_DIAGNOSTIC"}:
        raise FinalizeError(f"{day}.classification is not recognized")
    for required_key in ("slo_qualifying", "is_late_recovery"):
        if required_key not in record:
            raise FinalizeError(
                f"{day}.{required_key} is required (explicit boolean; no GOOD-side default)"
            )
    slo_qualifying = record.get("slo_qualifying")
    is_late_recovery = record.get("is_late_recovery")
    completeness_ok = record.get("completeness_ok", False)
    enforced = str(record.get("enforced_safety_verdict") or "MISSING").upper()
    shadow = str(record.get("shadow_dq_verdict") or "MISSING").upper()
    if not all(isinstance(val, bool) for val in (slo_qualifying, is_late_recovery, completeness_ok)):
        raise FinalizeError(f"{day} slo_qualifying/is_late_recovery/completeness_ok must be booleans")

    commerce_expected = _require_int_positive(record, "commerce_expected", day)
    commerce_actual = _require_int_positive(record, "commerce_actual", day)
    weather_expected = _require_int_positive(record, "weather_expected", day)
    weather_actual = _require_int_positive(record, "weather_actual", day)
    p1_passed = record.get("p1_passed")
    p2_passed = record.get("p2_passed")
    for total_key in ("p1_total", "p2_total"):
        if total_key not in record:
            raise FinalizeError(f"{day}.{total_key} is required (fixed gate catalog size)")
    p1_total = record.get("p1_total")
    p2_total = record.get("p2_total")
    for key, value in (
        ("p1_passed", p1_passed),
        ("p1_total", p1_total),
        ("p2_passed", p2_passed),
        ("p2_total", p2_total),
    ):
        if type(value) is not int or value < 0:
            raise FinalizeError(f"{day}.{key} must be a non-negative integer")
    if p1_total != P1_CHECK_TOTAL:
        raise FinalizeError(f"{day}.p1_total must equal {P1_CHECK_TOTAL} (fixed P1 check catalog)")
    if p2_total != P2_CHECK_TOTAL:
        raise FinalizeError(f"{day}.p2_total must equal {P2_CHECK_TOTAL} (fixed P2 check catalog)")
    if p1_passed > p1_total or p2_passed > p2_total:
        raise FinalizeError(f"{day} passed checks cannot exceed total checks")

    published_raw = record.get("published_at_utc")
    published_at = _parse_utc(published_raw) if published_raw else None
    deadline = datetime(scheduled.year, scheduled.month, scheduled.day, 3, 0, tzinfo=timezone.utc)
    window_start = deadline - timedelta(hours=1)
    is_good = (
        run_status == "SUCCESS"
        and classification == "SCHEDULED"
        and slo_qualifying is True
        and is_late_recovery is False
        and completeness_ok is True
        and enforced == "PASS"
        and shadow == "PASS"
        and p1_passed == p1_total
        and p2_passed == p2_total
        and commerce_actual >= commerce_expected
        and weather_actual >= weather_expected
        and published_at is not None
        and window_start <= published_at <= deadline
    )
    if is_good:
        verdict = "GOOD"
    elif is_late_recovery or (published_at is not None and published_at > deadline):
        verdict = "BAD_LATE_RECOVERY"
    else:
        verdict = "BAD_GATE_OR_TIMEOUT"
    claimed_verdict = record.get("slo_verdict")
    if claimed_verdict is not None and str(claimed_verdict).upper() != verdict:
        raise FinalizeError(f"{day} claimed SLO verdict {claimed_verdict!r} disagrees with derived {verdict}")

    observation = str(record.get("observation") or "").strip()
    if not observation:
        raise FinalizeError(f"{day}.observation (check time/mode, e.g. same-day or after-the-fact) is required")
    notes = str(record.get("notes") or "").strip()
    late_count = record.get("late_recovery_count", 0)
    drill_count = record.get("drill_runs_count", 0)
    diag_count = record.get("diagnostic_runs_count", 0)
    for key, value in (
        ("late_recovery_count", late_count),
        ("drill_runs_count", drill_count),
        ("diagnostic_runs_count", diag_count),
    ):
        if type(value) is not int or value < 0:
            raise FinalizeError(f"{day}.{key} must be a non-negative integer")

    published_margin = (
        round((deadline - published_at).total_seconds() / 60, 2) if published_at is not None else None
    )
    return {
        "day": day,
        "scheduled_date": scheduled.isoformat(),
        "business_date": business_date.isoformat(),
        "run_status": run_status,
        "classification": classification,
        "slo_qualifying": slo_qualifying,
        "is_late_recovery": is_late_recovery,
        "completeness_ok": completeness_ok,
        "enforced_safety_verdict": enforced,
        "shadow_dq_verdict": shadow,
        "commerce_expected": commerce_expected,
        "commerce_actual": commerce_actual,
        "weather_expected": weather_expected,
        "weather_actual": weather_actual,
        "p1_passed": p1_passed,
        "p1_total": p1_total,
        "p2_passed": p2_passed,
        "p2_total": p2_total,
        "published_at_utc": published_raw if published_at is not None else None,
        "margin_min": published_margin,
        "observation": observation,
        "notes": notes,
        "slo_verdict": verdict,
        "late_recovery_count": late_count,
        "drill_runs_count": drill_count,
        "diagnostic_runs_count": diag_count,
    }


def _extract_final_records(payload: dict[str, Any]) -> list[dict[str, Any]]:
    if not isinstance(payload, dict):
        raise FinalizeError("days JSON must be an object")
    _reject_pending(payload)
    raw_days = payload.get("days")
    if isinstance(raw_days, dict):
        records = list(raw_days.values())
    elif isinstance(raw_days, list):
        records = raw_days
    else:
        raise FinalizeError("days JSON requires a 'days' list or mapping with D12 and D13")
    normalized = [_normalize_final_day(item) for item in records]
    by_date = {item["scheduled_date"]: item for item in normalized}
    if len(normalized) != 2 or set(by_date) != {d.isoformat() for d in FINAL_DATES}:
        raise FinalizeError("days JSON must contain exactly D12 (2026-12-22) and D13 (2026-12-23)")
    if len(normalized) != len(by_date):
        raise FinalizeError("duplicate D12/D13 dates in days JSON")
    return [by_date[d.isoformat()] for d in FINAL_DATES]


def _require_text(payload: dict[str, Any], key: str) -> str:
    value = payload.get(key)
    if not isinstance(value, str) or not value.strip():
        raise FinalizeError(f"days JSON requires non-empty top-level {key!r}")
    return value.strip()


def _final_days_table_rows(final_days: list[dict[str, Any]]) -> list[dict[str, Any]]:
    base_rows = [
        {
            **row,
            "commerce_expected": row["commerce"],
            "commerce_actual": row["commerce"],
            "weather_expected": row["weather"],
            "weather_actual": row["weather"],
            "run_status": "SUCCESS",
            "classification": "SCHEDULED",
            "slo_qualifying": True,
            "is_late_recovery": False,
            "completeness_ok": True,
            "enforced_safety_verdict": "PASS",
            "shadow_dq_verdict": "PASS",
            "p1_passed": 5,
            "p1_total": 5,
            "p2_passed": 4,
            "p2_total": 4,
            "slo_verdict": "GOOD",
            "late_recovery_count": 0,
            "drill_runs_count": 0,
            "diagnostic_runs_count": 0,
            "notes": "",
        }
        for row in VERIFIED_D0_D11
    ]
    return [*base_rows, *final_days]


def _summary(rows: list[dict[str, Any]]) -> dict[str, Any]:
    good_days = sum(1 for row in rows if row["slo_verdict"] == "GOOD")
    bad_days = len(rows) - good_days
    late_recovery_days = sum(1 for row in rows if row["slo_verdict"] == "BAD_LATE_RECOVERY")
    gate_timeout_days = sum(1 for row in rows if row["slo_verdict"] == "BAD_GATE_OR_TIMEOUT")
    present_dates = {row["scheduled_date"] for row in rows}
    missing_days = sum(1 for day in EXPECTED_SCHEDULE_DATES if day.isoformat() not in present_dates)
    return {
        "good_days": good_days,
        "bad_days": bad_days,
        "budget_consumed": bad_days,
        "budget_remaining": max(0, 1 - bad_days),
        "target_met": good_days >= 13,
        "late_recovery_days": late_recovery_days,
        "gate_timeout_days": gate_timeout_days,
        "missing_days": missing_days,
        "late_recoveries": sum(int(row["late_recovery_count"]) for row in rows),
        "drill_rows": sum(int(row["drill_runs_count"]) for row in rows),
        "diagnostic_rows": sum(int(row["diagnostic_runs_count"]) for row in rows),
    }


def _fmt_published(row: dict[str, Any]) -> str:
    if not row["published_at_utc"]:
        return "MISSING"
    margin = row.get("margin_min")
    if margin is None:
        return str(row["published_at_utc"])
    return f"{row['published_at_utc']} ({margin:.2f} min)"


def _fmt_counts(row: dict[str, Any]) -> str:
    commerce = f"{row['commerce_actual']}/{row['commerce_expected']}"
    weather = f"{row['weather_actual']}/{row['weather_expected']}"
    return f"{commerce} / {weather}"


def _render_slo_report(
    rows: list[dict[str, Any]], summary: dict[str, Any], payload: dict[str, Any], finalized_at: str
) -> str:
    b4 = _require_text(payload, "b4_outcome")
    b3 = _require_text(payload, "b3_outcome")
    h9 = _require_text(payload, "h9_status")
    cost = _require_text(payload, "cost_summary")
    incidents = _require_text(payload, "incident_summary")
    lessons = _require_text(payload, "lessons")
    w7_06 = "MET" if summary["target_met"] else "PARTIAL"
    table_rows = [
        "| Day | Scheduled date | Business date | Run status (attempt/class/qualifying) | "
        "Commerce / Weather actual=expected | P1 | P2 | published_at_utc (margin to 03:00Z) | "
        "SLO verdict | Observation mode |",
        "|---|---|---|---|---|---|---|---|---|---|",
    ]
    for row in rows:
        qualification = "qualifying" if row["slo_qualifying"] else "non-qualifying; excluded from numerator"
        table_rows.append(
            f"| {row['day']} | {row['scheduled_date']} | {row['business_date']} | "
            f"attempt 1 / {row['classification']} / {qualification}, {row['run_status']} | "
            f"{_fmt_counts(row)} | {row['p1_passed']}/{row['p1_total']} "
            f"{'PASS' if row['p1_passed'] == row['p1_total'] else 'FAIL'} | "
            f"{row['p2_passed']}/{row['p2_total']} "
            f"{'PASS' if row['p2_passed'] == row['p2_total'] else 'FAIL'} | "
            f"{_fmt_published(row)} | **{row['slo_verdict']}** | {row['observation']} |"
        )
    lines = [
        "# DataForge M5 14-day soak SLO report",
        "",
        f"**Status:** Finalized from verified read-only evidence on {finalized_at}. "
        "No infrastructure or data was modified by this report.",
        "",
        "**Scope:** Synthetic M5 finite soak on isolated `m_soak_raw`, `m_soak_core`, "
        "`m_soak_marts` and `m_soak_dq` datasets; domains `commerce` and `weather`. "
        "Historical M2-M4, Week 7-9 and EXTERNAL resources are out of scope and untouched.",
        "",
        "**Clock:** T0 = `2026-12-10T00:00:00Z`, D0..D13 = 2026-12-10..2026-12-23 "
        "(Asia/Ho_Chi_Minh), E = `2026-12-24T00:00:00Z`, R = `2026-12-31T00:00:00Z`. "
        "Canonical window: VM start 08:15 ICT, DAG 09:00 ICT, consumer publication deadline "
        "10:00 ICT (`03:00:00Z`), stop 11:15 ICT. Target: **>= 13/14 good scheduled days**; "
        "total error budget **1 bad day**.",
        "",
        "## 1. Evidence and verification state",
        "",
        "- **D0-D11 verified:** `m_soak_dq.run_metadata` has 12 rows (one per logical date "
        "2026-12-10..2026-12-21, attempt 1, SCHEDULED, qualifying, not late recovery, SUCCESS, "
        "error null) and `dq_results` has 108 rows (12 runs x 9 checks, every check PASS, "
        "failing_rows 0). Checked read-only on 2026-12-21 10:18-10:22 ICT with labels "
        "`team=dataforge,phase=m5,purpose=soak-daily-check`, 1 GiB cap per query, after 10:15 ICT.",
        "- **Observation honesty:** D0 was same-day; D1-D4 were late checks; D5-D11 were "
        "reconstructed after the fact on 2026-12-21, not contemporaneous checks.",
        "- **D12-D13 finalized:** verified from the separate read-only checks supplied for "
        "2026-12-22 and 2026-12-23; observation mode is recorded per row below.",
        "- **All 12 verified D0-D11 rows share** `head_sha=4d737a171b01714ce78fa5b1a18729d3bc08c24c`, "
        "`image_digest=sha256:5492e551139d955c0a80729f7ed68570bd6996f5d440157785ed55c6b670caff`, "
        "`contract_version=1.0.0`; each has attempt 1, SCHEDULED, qualifying, not late recovery, "
        "SUCCESS, error null, completeness true, enforced safety PASS, shadow DQ PASS.",
        "",
        "## 2. Per-day schedule and SLO table (fixed 14-day denominator)",
        "",
        "Counts are actual/expected (`commerce_orders` / `weather_rows`). Deadline each day is "
        "`03:00:00Z` (10:00 ICT); canonical publication window opens at `02:00:00Z` (09:00 ICT).",
        "",
        *table_rows,
        "",
        "### Attainment, error budget and classifications",
        "",
        f"- **Final fixed-denominator result:** **{summary['good_days']}/14 GOOD; "
        f"{summary['bad_days']} BAD**; target >= 13/14 -> **{'MET' if summary['target_met'] else 'NOT MET'}**; "
        f"W7-06 status: **{w7_06}**.",
        f"- **Error budget:** 1 bad day allowed; **{summary['budget_consumed']} consumed, "
        f"{summary['budget_remaining']} remaining**.",
        f"- **Classifications:** missing schedule dates {summary['missing_days']}; "
        f"`BAD_LATE_RECOVERY` days {summary['late_recovery_days']}; "
        f"`BAD_GATE_OR_TIMEOUT` days {summary['gate_timeout_days']}; late recoveries "
        f"{summary['late_recoveries']}; drill rows {summary['drill_rows']}; diagnostic rows "
        f"{summary['diagnostic_rows']}. Diagnostic and drill runs are never counted as good days.",
        "- **SLO rules source:** [docs/ops/slo.md](../slo.md) and "
        "[docs/ops/soak/runbook.md](runbook.md).",
        "",
        "## 3. Controls, publication evidence and SLO predicates",
        "",
        "- **Completeness:** persisted expected/actual controls contain exactly `commerce_orders` "
        "and `weather_rows`; completeness is true only when actual >= expected for both domains. "
        "Per-day counts are shown above.",
        "- **Freshness:** publication timestamps and margins are shown per day; any late recovery "
        "or missed deadline is classified as bad and never rewritten as on-time.",
        "- **Correctness gates:** P1 (5): `SAFETY_CURSOR_CONFLICT`, `SAFETY_DUPLICATE_PK`, "
        "`SAFETY_EMPTY_SOURCE`, `SAFETY_PROTECTED_DATASET`, `SAFETY_TYPE_DRIFT`; P2 (4): "
        "`G0_RAW_SCHEMA_CONTRACT`, `G1_COMMERCE_CONTROLS`, `G1_WEATHER_COMPLETENESS`, "
        "`G2_MART_RECONCILIATION`.",
        "- **Publication/WAP evidence:** per-run `run_metadata` retains `published_at`, "
        "`publication_version`, `gate_verdicts_json`, `job_ids_json`, `head_sha` and "
        "`image_digest`; final 14-day pointer/version reconciliation is recorded in the M8.3 PR.",
        "",
        "## 4. Gate switch, adaptive-volume advisory and drills",
        "",
        f"- **Shadow -> block gate switch outcome (C-R2):** {b4}",
        "- **Adaptive-volume check (B-R3) advisory replay (0 extra BigQuery jobs/bytes; not "
        "deployed to live gate):** D7-D9 commerce WITHIN_RANGE (5472 in [5468.5, 5475.5]); "
        "D10-D11 commerce OUTSIDE_RANGE (6019 > 5475.5; advisory only, caused by MAD=0 floor 1.0 "
        "and matching persisted expected controls); weather WITHIN_RANGE all tested days "
        "(3 in [0, 6.5]); pre-T0 missing dates reported, not imputed. No deployment or gate change.",
        f"- **Planned drills (B3 / D-R4):** {b3}",
        f"- **H-9 owner receipt evidence and historical alert search:** {h9}",
        "",
        "## 5. Incidents, lessons and postmortems",
        "",
        f"- **Incidents:** {incidents}",
        f"- **Lessons/postmortems:** {lessons}",
        "",
        "## 6. Cost (estimates unless reconciled)",
        "",
        f"{cost}",
        "",
        "## 7. Retained data and closeout status",
        "",
        "- Accepted soak data is retained only to R = `2026-12-31T00:00:00Z`; D14 closeout and "
        "the dated R cleanup are executed only under the reviewed closeout plan, owner `GO M8.3` "
        "and ADR-0040, never via blanket destroy or state removal.",
    ]
    return "\n".join(lines) + "\n"


def _render_daily_log(
    rows: list[dict[str, Any]], summary: dict[str, Any], payload: dict[str, Any], finalized_at: str
) -> str:
    b4 = _require_text(payload, "b4_outcome")
    b3 = _require_text(payload, "b3_outcome")
    h9 = _require_text(payload, "h9_status")
    cost = _require_text(payload, "cost_summary")
    incidents = _require_text(payload, "incident_summary")
    w7_06 = "MET" if summary["target_met"] else "PARTIAL"
    table = [
        "| Day | Scheduled date | Status and SLIs | Budget | Alerts | Cost / action |",
        "|---|---|---|---|---|---|",
    ]
    for row in rows:
        status = (
            f"**{row['slo_verdict']}** — {row['observation']}: {row['run_status']} / "
            f"{row['classification']} / {'qualifying' if row['slo_qualifying'] else 'non-qualifying'}; "
            f"completeness {row['completeness_ok']} (commerce {row['commerce_actual']}/"
            f"{row['commerce_expected']}, weather {row['weather_actual']}/{row['weather_expected']}); "
            f"enforced safety {row['enforced_safety_verdict']}; shadow DQ {row['shadow_dq_verdict']}; "
            f"P1 {row['p1_passed']}/{row['p1_total']}; P2 {row['p2_passed']}/{row['p2_total']}; "
            f"published {_fmt_published(row)}."
        )
        if row.get("notes"):
            status += f" {row['notes']}"
        budget = f"{summary['budget_consumed']} bad elapsed of 1 allowed ({summary['budget_remaining']} remaining); final 14-day bad={summary['bad_days']}"
        alerts = "0 M5 incidents through D11 check; 17 historical alerts all closed pre-T0; delivery receipts pending H-9." if row["day"] in {f"D{i}" for i in range(12)} else "See finalized incident summary below."
        cost_cell = "Estimate only; metadata snapshot not a ledger/invoice." if row["day"] in {"D0", "D1"} else "Metadata snapshot 262,144,000 B / USD 0.00149 est.; not reconciled, invoice unverified." if row["day"] in {f"D{i}" for i in range(2, 12)} else "Final cost summary below; estimate unless reconciled."
        table.append(f"| {row['day']} | {row['scheduled_date']} | {status} | {budget} | {alerts} | {cost_cell} |")
    lines = [
        "# DataForge M5 soak daily log",
        "",
        f"**Status:** Finalized on {finalized_at} from read-only evidence. D0 was checked same-day; "
        "D1-D4 were late checks; D5-D11 were reconstructed after the fact on 2026-12-21; D12-D13 "
        "were checked after 10:15 ICT on 2026-12-22 and 2026-12-23. Observation mode is recorded "
        "per row; no entry is fabricated as contemporaneous when it was late or after the fact.",
        "",
        "**Rules applied:** a scheduled day is GOOD only with one qualifying scheduled success, "
        "both domains' completeness actual >= expected, enforced safety PASS, publication inside "
        "09:00-10:00 ICT and no late recovery; late recovery never rewrites the original day; "
        "recovery, diagnostic and drill runs never add good days; any drill breaching the 10:00 ICT "
        "consumer deadline counts bad. Target >= 13/14; one bad day allowed.",
        "",
        *table,
        "",
        "## Final notes",
        "",
        f"- **Final result:** {summary['good_days']}/14 GOOD, {summary['bad_days']} BAD; budget "
        f"{summary['budget_consumed']} consumed / {summary['budget_remaining']} remaining; "
        f"W7-06 **{w7_06}**.",
        f"- **B4 shadow -> block:** {b4}",
        f"- **B3 drills and H-9:** {b3} H-9 receipt/search status: {h9}",
        f"- **Incidents:** {incidents}",
        f"- **Cost:** {cost}",
        "- **Retention/closeout:** accepted soak data retained only to R = 2026-12-31T00:00:00Z; "
        "closeout only under reviewed plan + owner GO M8.3 + ADR-0040.",
    ]
    return "\n".join(lines) + "\n"


def render_reports(payload: dict[str, Any]) -> tuple[str, str, dict[str, Any]]:
    """Validate payload and return (slo_report_md, daily_log_md, summary)."""
    final_days = _extract_final_records(payload)
    finalized_at = _require_text(payload, "finalized_at_ict")
    rows = _final_days_table_rows(final_days)
    summary = _summary(rows)
    slo_report = _render_slo_report(rows, summary, payload, finalized_at)
    daily_log = _render_daily_log(rows, summary, payload, finalized_at)
    return slo_report, daily_log, summary


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--days-json", type=Path, required=True, help="Private JSON with final D12/D13 evidence and outcome text")
    parser.add_argument("--out-dir", type=Path, default=Path("docs/ops/soak"), help="Directory for final slo_report.md and daily_log.md")
    parser.add_argument("--write", action="store_true", help="Write final Markdown files; without this flag only validate and print the summary")
    args = parser.parse_args(argv)
    try:
        payload = json.loads(args.days_json.read_text(encoding="utf-8"))
        slo_report, daily_log, summary = render_reports(payload)
    except (OSError, ValueError) as exc:
        # FinalizeError and json.JSONDecodeError are ValueError subclasses; malformed dates and
        # timestamps are converted to FinalizeError so no raw traceback ever reaches the operator.
        print(f"FINALIZE_FAIL: {exc}", file=sys.stderr)
        return 1
    if args.write:
        args.out_dir.mkdir(parents=True, exist_ok=True)
        (args.out_dir / "slo_report.md").write_text(slo_report, encoding="utf-8", newline="\n")
        (args.out_dir / "daily_log.md").write_text(daily_log, encoding="utf-8", newline="\n")
        print(f"FINALIZE_OK: wrote {args.out_dir / 'slo_report.md'} and {args.out_dir / 'daily_log.md'}")
    else:
        print(f"FINALIZE_OK: validated; would write {args.out_dir / 'slo_report.md'} and {args.out_dir / 'daily_log.md'}")
    print(json.dumps(summary, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
