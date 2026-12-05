"""Pure-Python M5 soak 14-day SLO scorecard evaluator and rendered chart helper."""

from __future__ import annotations

import json
import re
import xml.etree.ElementTree as ET
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from html import escape
from pathlib import Path
from typing import Any

from dataforge.generator_v2.daily import expected_daily_order_count
from dataforge.generator_v2.profiles import PROFILES
from dataforge.soak.platform import compute_slo_deadline
from dataforge.weather import CITY_LOCATIONS

SOAK_WINDOW_DAYS = 14
SLO_TARGET_GOOD_DAYS = 13
CONTROL_KEYS = frozenset({"commerce_orders", "weather_rows"})
INT64_MAX = (1 << 63) - 1
MAX_CONTROL_COUNT = 999_999_999_999_999
_EPOCH_UTC = datetime(1970, 1, 1, tzinfo=timezone.utc)
_MAX_UTC = datetime(9999, 12, 31, 23, 59, 59, 999999, tzinfo=timezone.utc)
_WS = r"[ \t\r\n]*"
_COUNT = r"(?:0|[1-9][0-9]{0,14})"
_COMMERCE = rf'"commerce_orders"{_WS}:{_WS}{_COUNT}'
_WEATHER = rf'"weather_rows"{_WS}:{_WS}{_COUNT}'
# SQL uses this same bounded JSON grammar; the parity harness asserts equality.
CONTROL_OBJECT_PATTERN = (
    rf"^{_WS}\{{{_WS}(?:{_COMMERCE}{_WS},{_WS}{_WEATHER}"
    rf"|{_WEATHER}{_WS},{_WS}{_COMMERCE}){_WS}\}}{_WS}$"
)


@dataclass(frozen=True)
class SloDayEvaluation:
    """Single day evaluation across the fixed 14-day soak denominator."""

    soak_date: date
    scheduled_day_status: str  # GOOD, BAD_LATE_RECOVERY, BAD_GATE_OR_TIMEOUT, MISSING_METADATA
    is_good_slo_day: bool
    enforced_safety_verdict: str
    shadow_dq_verdict: str
    completeness_ok: bool
    deadline_mismatch: bool
    late_recovery_count: int
    drill_runs_count: int
    diagnostic_runs_count: int


@dataclass(frozen=True)
class SloScorecard:
    """14-day fixed-denominator SLO rollup distinguishing live vs rendered artifacts."""

    t0_date: date
    days: tuple[SloDayEvaluation, ...]
    good_days: int
    bad_days: int
    error_budget_remaining: int
    rollout_frozen: bool
    source_kind: str  # "ILLUSTRATIVE_DRY_RUN_RENDERED" or "LIVE_CAPTURED"


def _parse_optional_ts(raw: Any) -> datetime | None:
    if raw is None:
        return None
    if isinstance(raw, datetime):
        parsed = raw
    elif isinstance(raw, str) and raw.strip():
        parsed = datetime.fromisoformat(raw.strip().replace("Z", "+00:00"))
    else:
        return None
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _is_late_flag(raw: Any) -> bool:
    """Return True for True or any non-bool/non-None value (preserving None -> False)."""
    if raw is None:
        return False
    if type(raw) is bool:
        return raw
    return True


def _primary_sort_key(row: dict[str, Any]) -> tuple[bool, datetime, bool, int, str]:
    deadline_ts = _parse_optional_ts(row.get("slo_deadline_utc"))
    ended_ts = _parse_optional_ts(row.get("ended_at"))
    ended_desc_us = (
        -((ended_ts - _EPOCH_UTC) // timedelta(microseconds=1))
        if ended_ts is not None
        else 0
    )
    return (
        deadline_ts is None,
        deadline_ts or _MAX_UTC,
        ended_ts is None,
        ended_desc_us,
        str(row.get("run_id") or ""),
    )


def _decode_controls(
    decoded: Any, raw_json: Any
) -> dict[str, int] | None:
    """Normalize the closed two-counter schema documented in docs/ops/slo.md."""
    if raw_json is not None:
        if not isinstance(raw_json, str) or not re.fullmatch(CONTROL_OBJECT_PATTERN, raw_json):
            return None
        loaded = json.loads(raw_json)
        if decoded is not None and decoded != loaded:
            return None
    else:
        loaded = decoded
    if not isinstance(loaded, dict) or loaded.keys() != CONTROL_KEYS:
        return None
    if any(
        type(value) is not int or not 0 < value <= MAX_CONTROL_COUNT
        for value in loaded.values()
    ):
        return None
    return {key: int(loaded[key]) for key in CONTROL_KEYS}


def evaluate_run_completeness(
    expected_controls: Any = None,
    actual_controls: Any = None,
    *,
    expected_controls_json: Any = None,
    actual_controls_json: Any = None,
    explicit_flag: Any = None,
) -> bool:
    """Require explicit TRUE and two complete positive INT64 counter objects."""
    if explicit_flag is not True:
        return False
    exp = _decode_controls(expected_controls, expected_controls_json)
    act = _decode_controls(actual_controls, actual_controls_json)
    return exp is not None and act is not None and all(act[key] >= exp[key] for key in CONTROL_KEYS)


def evaluate_soak_scorecard(
    t0_date: date,
    run_rows: list[dict[str, Any]],
    *,
    source_kind: str = "ILLUSTRATIVE_DRY_RUN_RENDERED",
) -> SloScorecard:
    """Evaluate 14 scheduled days (D0..D13) using canonical 10:00 ICT boundary parity with SQL."""
    by_day: dict[date, list[dict[str, Any]]] = {}
    for row in run_rows:
        raw_day = row.get("logical_date")
        day_val = raw_day if isinstance(raw_day, date) else date.fromisoformat(str(raw_day)[:10])
        by_day.setdefault(day_val, []).append(row)

    evaluations: list[SloDayEvaluation] = []
    for offset in range(SOAK_WINDOW_DAYS):
        soak_day = t0_date + timedelta(days=offset)
        day_rows = by_day.get(soak_day, [])
        scheduled = [r for r in day_rows if r.get("run_classification") == "SCHEDULED"]
        primary = min(scheduled, key=_primary_sort_key) if scheduled else None

        late_count = sum(
            1
            for r in day_rows
            if r.get("run_classification") == "RECOVERY"
            or _is_late_flag(r.get("is_late_recovery"))
        )
        drill_count = sum(1 for r in day_rows if r.get("run_classification") == "DRILL")
        diag_count = sum(
            1 for r in day_rows if r.get("run_classification") == "OFF_SLO_DIAGNOSTIC"
        )

        if primary is None:
            evaluations.append(
                SloDayEvaluation(
                    soak_date=soak_day,
                    scheduled_day_status="MISSING_METADATA",
                    is_good_slo_day=False,
                    enforced_safety_verdict="MISSING",
                    shadow_dq_verdict="MISSING",
                    completeness_ok=False,
                    deadline_mismatch=False,
                    late_recovery_count=late_count,
                    drill_runs_count=drill_count,
                    diagnostic_runs_count=diag_count,
                )
            )
            continue

        # Authoritative deadline comes strictly from soak_day (never shifted by stored metadata).
        _, authoritative_deadline_utc = compute_slo_deadline(soak_day)
        authoritative_window_start_utc = authoritative_deadline_utc - timedelta(hours=1)
        stored_deadline = _parse_optional_ts(primary.get("slo_deadline_utc"))
        deadline_mismatch = (stored_deadline is None) or (
            stored_deadline != authoritative_deadline_utc
        )
        inconsistent_stored_deadline = (stored_deadline is not None) and (
            stored_deadline != authoritative_deadline_utc
        )

        published_at = _parse_optional_ts(primary.get("published_at"))
        derived_is_late = _is_late_flag(primary.get("is_late_recovery")) or (
            published_at is not None and published_at > authoritative_deadline_utc
        )
        completeness_ok = evaluate_run_completeness(
            expected_controls_json=primary.get("expected_controls_json"),
            actual_controls_json=primary.get("actual_controls_json"),
            explicit_flag=primary.get("completeness_ok"),
        )
        safety = str(primary.get("enforced_safety_verdict") or "MISSING")
        shadow = str(primary.get("shadow_dq_verdict") or "MISSING")
        status = str(primary.get("status") or "MISSING")
        qualifying = primary.get("slo_qualifying") is True

        is_good = (
            status == "SUCCESS"
            and safety == "PASS"
            and completeness_ok
            and qualifying
            and not derived_is_late
            and not inconsistent_stored_deadline
            and published_at is not None
            and authoritative_window_start_utc <= published_at <= authoritative_deadline_utc
        )
        if is_good:
            day_status = "GOOD"
        elif derived_is_late:
            day_status = "BAD_LATE_RECOVERY"
        else:
            day_status = "BAD_GATE_OR_TIMEOUT"

        evaluations.append(
            SloDayEvaluation(
                soak_date=soak_day,
                scheduled_day_status=day_status,
                is_good_slo_day=is_good,
                enforced_safety_verdict=safety,
                shadow_dq_verdict=shadow,
                completeness_ok=completeness_ok,
                deadline_mismatch=deadline_mismatch,
                late_recovery_count=late_count,
                drill_runs_count=drill_count,
                diagnostic_runs_count=diag_count,
            )
        )

    good_days = sum(1 for d in evaluations if d.is_good_slo_day)
    bad_days = SOAK_WINDOW_DAYS - good_days
    budget_allowed = SOAK_WINDOW_DAYS - SLO_TARGET_GOOD_DAYS
    remaining = max(0, budget_allowed - bad_days)
    return SloScorecard(
        t0_date=t0_date,
        days=tuple(evaluations),
        good_days=good_days,
        bad_days=bad_days,
        error_budget_remaining=remaining,
        rollout_frozen=bad_days > budget_allowed,
        source_kind=source_kind,
    )


def render_slo_chart_svg(scorecard: SloScorecard) -> str:
    """Render deterministic SVG scorecard clearly badged with source_kind."""
    width = 860
    height = 290
    colors = {
        "GOOD": "#1b7f46",
        "BAD_LATE_RECOVERY": "#c95b0c",
        "BAD_GATE_OR_TIMEOUT": "#b42318",
        "MISSING_METADATA": "#6b7280",
    }
    bars: list[str] = []
    start_x = 40
    step_x = 56
    for idx, day in enumerate(scorecard.days):
        x = start_x + idx * step_x
        fill = colors.get(day.scheduled_day_status, "#6b7280")
        bar_h = 110 if day.is_good_slo_day else 55
        y = 190 - bar_h
        bars.append(
            f'<rect x="{x}" y="{y}" width="40" height="{bar_h}" rx="4" fill="{fill}"/>'
        )
        bars.append(
            f'<text x="{x + 20}" y="208" font-size="10" text-anchor="middle" fill="#1f2937">'
            f"D{idx}</text>"
        )
        if day.shadow_dq_verdict == "WARN":
            bars.append(
                f'<text x="{x + 20}" y="{y - 6}" font-size="9" text-anchor="middle" fill="#92400e">WARN</text>'
            )
        if day.drill_runs_count > 0:
            bars.append(
                f'<text x="{x + 20}" y="224" font-size="9" text-anchor="middle" fill="#1d4ed8">DRILL</text>'
            )

    badge = (
        "ILLUSTRATIVE DRY-RUN (RENDERED \u2014 NOT LIVE DATA)"
        if scorecard.source_kind != "LIVE_CAPTURED"
        else "LIVE SOAK TELEMETRY"
    )
    title = (
        f"DataForge M5 14-Day SLO Scorecard | Target >= {SLO_TARGET_GOOD_DAYS}/14 | "
        f"Good={scorecard.good_days}/14 | Bad={scorecard.bad_days} | "
        f"BudgetRemaining={scorecard.error_budget_remaining}"
    )
    svg = (
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" '
        f'viewBox="0 0 {width} {height}">\n'
        f'<rect width="{width}" height="{height}" fill="#f8fafc"/>\n'
        f'<text x="40" y="30" font-size="14" font-weight="bold" fill="#0f172a">'
        f"{escape(title)}</text>\n"
        f'<text x="40" y="50" font-size="11" fill="#475569">{escape(badge)} | '
        f"T0={scorecard.t0_date.isoformat()}</text>\n"
        + "\n".join(bars)
        + '\n<text x="40" y="260" font-size="10" fill="#334155">'
        "Green=GOOD (&lt;=10:00 ICT) | Orange=BAD_LATE_RECOVERY | Red=BAD_GATE | Gray=MISSING_METADATA"
        "</text>\n</svg>\n"
    )
    ET.fromstring(svg)
    return svg


def write_illustrative_slo_chart(output_path: Path, t0_date: date = date(2026, 12, 5)) -> Path:
    """Write an explicitly labeled illustrative *_RENDERED.svg SLO chart (zero live claims)."""
    sample_rows: list[dict[str, Any]] = []
    for day_offset in range(SOAK_WINDOW_DAYS):
        d = t0_date + timedelta(days=day_offset)
        _, deadline_utc = compute_slo_deadline(d)
        if day_offset == 3:
            sample_rows.append(
                {
                    "run_id": f"sim-d{day_offset}",
                    "logical_date": d.isoformat(),
                    "run_classification": "SCHEDULED",
                    "slo_qualifying": True,
                    "is_late_recovery": False,
                    "completeness_ok": True,
                    "published_at": (deadline_utc - timedelta(minutes=20)).isoformat(),
                    "slo_deadline_utc": deadline_utc.isoformat(),
                    "enforced_safety_verdict": "PASS",
                    "shadow_dq_verdict": "WARN",
                    "status": "SUCCESS",
                }
            )
        elif day_offset == 6:
            sample_rows.append(
                {
                    "run_id": f"sim-d{day_offset}",
                    "logical_date": d.isoformat(),
                    "run_classification": "SCHEDULED",
                    "slo_qualifying": False,
                    "is_late_recovery": True,
                    "completeness_ok": True,
                    "published_at": (deadline_utc + timedelta(minutes=25)).isoformat(),
                    "slo_deadline_utc": deadline_utc.isoformat(),
                    "enforced_safety_verdict": "PASS",
                    "shadow_dq_verdict": "PASS",
                    "status": "SUCCESS",
                }
            )
        elif day_offset == 10:
            sample_rows.append(
                {
                    "run_id": f"sim-d{day_offset}",
                    "logical_date": d.isoformat(),
                    "run_classification": "SCHEDULED",
                    "slo_qualifying": True,
                    "is_late_recovery": False,
                    "completeness_ok": True,
                    "published_at": (deadline_utc - timedelta(minutes=15)).isoformat(),
                    "slo_deadline_utc": deadline_utc.isoformat(),
                    "enforced_safety_verdict": "PASS",
                    "shadow_dq_verdict": "PASS",
                    "status": "SUCCESS",
                }
            )
            sample_rows.append(
                {
                    "run_id": f"sim-d{day_offset}-drill",
                    "logical_date": d.isoformat(),
                    "run_classification": "DRILL",
                    "slo_qualifying": False,
                    "is_late_recovery": False,
                    "completeness_ok": False,
                    "published_at": None,
                    "slo_deadline_utc": deadline_utc.isoformat(),
                    "enforced_safety_verdict": "FAIL",
                    "shadow_dq_verdict": "PASS",
                    "status": "FAILED",
                }
            )
        else:
            sample_rows.append(
                {
                    "run_id": f"sim-d{day_offset}",
                    "logical_date": d.isoformat(),
                    "run_classification": "SCHEDULED",
                    "slo_qualifying": True,
                    "is_late_recovery": False,
                    "completeness_ok": True,
                    "published_at": (deadline_utc - timedelta(minutes=25)).isoformat(),
                    "slo_deadline_utc": deadline_utc.isoformat(),
                    "enforced_safety_verdict": "PASS",
                    "shadow_dq_verdict": "PASS",
                    "status": "SUCCESS",
                }
            )

    for row in sample_rows:
        sample_day = date.fromisoformat(str(row["logical_date"])[:10])
        # These are illustrative rows; keep their synthetic control counts aligned
        # with the deterministic daily profile instead of implying a fixed 120.
        controls = {
            "commerce_orders": expected_daily_order_count(sample_day, PROFILES["daily"]),
            "weather_rows": len(CITY_LOCATIONS),
        }
        row["expected_controls_json"] = json.dumps(controls, sort_keys=True)
        row["actual_controls_json"] = json.dumps(controls, sort_keys=True)
    scorecard = evaluate_soak_scorecard(
        t0_date, sample_rows, source_kind="ILLUSTRATIVE_DRY_RUN_RENDERED"
    )
    svg = render_slo_chart_svg(scorecard)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(svg, encoding="utf-8")
    return output_path
