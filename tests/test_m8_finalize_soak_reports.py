"""Offline tests for the M8.3 soak report finalizer (no cloud access)."""

from __future__ import annotations

import json
from copy import deepcopy
from pathlib import Path
from typing import Any

import pytest

from scripts.m8_finalize_soak_reports import (
    FinalizeError,
    main,
    render_reports,
)


def _final_day(
    day: str,
    scheduled_date: str,
    *,
    published: str | None = None,
    late: bool = False,
) -> dict[str, Any]:
    return {
        "day": day,
        "scheduled_date": scheduled_date,
        "business_date": "2026-12-21" if day == "D12" else "2026-12-22",
        "run_status": "SUCCESS",
        "classification": "SCHEDULED",
        "slo_qualifying": True,
        "is_late_recovery": late,
        "completeness_ok": True,
        "enforced_safety_verdict": "PASS",
        "shadow_dq_verdict": "PASS",
        "commerce_expected": 5472 if day == "D12" else 6019,
        "commerce_actual": 5472 if day == "D12" else 6019,
        "weather_expected": 3,
        "weather_actual": 3,
        "p1_passed": 5,
        "p1_total": 5,
        "p2_passed": 4,
        "p2_total": 4,
        "published_at_utc": published
        or ("2026-12-22T02:02:10Z" if day == "D12" else "2026-12-23T02:02:12Z"),
        "observation": f"Same-day read-only check {scheduled_date} ~10:25 ICT",
        "notes": "",
    }


def _payload() -> dict[str, Any]:
    return {
        "finalized_at_ict": "2026-12-23 10:30 ICT",
        "days": [_final_day("D12", "2026-12-22"), _final_day("D13", "2026-12-23")],
        "b4_outcome": "Not promoted; kept shadow through D13; quantitative condition met at 14 clean runs; no live F-N0/per-check GO.",
        "b3_outcome": "Parked with explicit reason: no isolated target/harness, AF7 email allowance delivery-unverified, no owner GO.",
        "h9_status": "No drill receipts captured because drills were parked; historical 11-alert inbox search remains owner-pending.",
        "cost_summary": "Estimate only; metadata snapshot not a deduplicated ledger or invoice; H-19 billing reconciliation pending.",
        "incident_summary": "0 M5/soak-policy incidents during D0-D13; 17 historical pre-T0 alerts closed; delivery not inferred.",
        "lessons": "No soak-window incident postmortem; historical postmortem-001 documents the AF7 baseline.",
    }


def test_render_reports_accepts_clean_14_day_result(tmp_path: Path) -> None:
    slo, log, summary = render_reports(_payload())
    assert summary["good_days"] == 14
    assert summary["bad_days"] == 0
    assert summary["missing_days"] == 0
    assert summary["target_met"] is True
    assert "D0" in slo and "D13" in slo
    assert "PENDING_D12_D13" not in slo
    assert "PENDING_D12_D13" not in log
    assert "14/14 GOOD" in slo
    assert "W7-06 status: **MET**" in slo
    assert "Shadow -> block gate switch outcome (C-R2):" in slo
    assert "D13 | 2026-12-23" in log

    out = tmp_path / "out"
    payload_file = tmp_path / "final.json"
    payload_file.write_text(json.dumps(_payload()), encoding="utf-8")
    assert main(["--days-json", str(payload_file), "--out-dir", str(out)]) == 0
    assert not (out / "slo_report.md").exists()
    assert main(["--days-json", str(payload_file), "--out-dir", str(out), "--write"]) == 0
    assert (out / "slo_report.md").is_file()
    assert (out / "daily_log.md").is_file()


def test_render_reports_honestly_classifies_bad_days_and_target() -> None:
    payload = _payload()
    payload["days"][0] = _final_day(
        "D12",
        "2026-12-22",
        published="2026-12-22T03:05:00Z",
        late=True,
    )
    slo, _, summary = render_reports(payload)
    assert summary["good_days"] == 13
    assert summary["bad_days"] == 1
    assert summary["late_recovery_days"] == 1
    assert summary["target_met"] is True
    assert "13/14 GOOD; 1 BAD" in slo
    assert "BAD_LATE_RECOVERY" in slo

    payload["days"][1]["run_status"] = "FAILED"
    payload["days"][1]["completeness_ok"] = False
    payload["days"][1]["p1_passed"] = 4
    _, log, summary = render_reports(payload)
    assert summary["good_days"] == 12
    assert summary["bad_days"] == 2
    assert summary["target_met"] is False
    assert "W7-06 **PARTIAL**" in log


def test_finalizer_rejects_pending_missing_and_inconsistent_claims() -> None:
    pending = _payload()
    pending["days"][0]["notes"] = "PENDING_D12_D13"
    with pytest.raises(FinalizeError, match="placeholder"):
        render_reports(pending)

    missing = _payload()
    missing["days"] = [missing["days"][0]]
    with pytest.raises(FinalizeError, match="exactly D12"):
        render_reports(missing)

    wrong_date = _payload()
    wrong_date["days"][1]["scheduled_date"] = "2026-12-24"
    with pytest.raises(FinalizeError, match="not D12/D13"):
        render_reports(wrong_date)

    mislabelled = _payload()
    mislabelled["days"][0]["published_at_utc"] = "2026-12-22T03:01:00Z"
    mislabelled["days"][0]["slo_verdict"] = "GOOD"
    with pytest.raises(FinalizeError, match="disagrees"):
        render_reports(mislabelled)

    missing_text = deepcopy(_payload())
    missing_text.pop("cost_summary")
    with pytest.raises(FinalizeError, match="cost_summary"):
        render_reports(missing_text)

    payload_file = Path("unused-does-not-exist.json")
    assert main(["--days-json", str(payload_file)]) == 1


@pytest.mark.parametrize(
    ("key", "needle"),
    (
        ("classification", "classification is required"),
        ("slo_qualifying", "slo_qualifying is required"),
        ("is_late_recovery", "is_late_recovery is required"),
    ),
)
def test_finalizer_requires_explicit_classification_fields(key: str, needle: str) -> None:
    for day_index in (0, 1):
        payload = _payload()
        payload["days"][day_index].pop(key)
        with pytest.raises(FinalizeError, match=needle):
            render_reports(payload)

    empty = _payload()
    empty["days"][0]["classification"] = "  "
    with pytest.raises(FinalizeError, match="classification is required"):
        render_reports(empty)


def test_finalizer_recovery_classification_never_counts_as_good() -> None:
    payload = _payload()
    payload["days"][0]["classification"] = "RECOVERY"
    payload["days"][0]["slo_qualifying"] = False
    _, _, summary = render_reports(payload)
    assert summary["good_days"] == 13
    assert summary["bad_days"] == 1


@pytest.mark.parametrize(
    ("key", "value"),
    (
        ("p1_total", 1),
        ("p1_total", 4),
        ("p1_total", 6),
        ("p2_total", 3),
        ("p2_total", 5),
        ("p2_total", 0),
    ),
)
def test_finalizer_pins_p1_and_p2_gate_totals(key: str, value: int) -> None:
    payload = _payload()
    payload["days"][0][key] = value
    with pytest.raises(FinalizeError, match=f"{key} must equal"):
        render_reports(payload)


@pytest.mark.parametrize("key", ("p1_total", "p2_total"))
def test_finalizer_requires_explicit_gate_totals(key: str) -> None:
    payload = _payload()
    payload["days"][1].pop(key)
    with pytest.raises(FinalizeError, match=f"{key} is required"):
        render_reports(payload)


@pytest.mark.parametrize(
    ("field", "value"),
    (
        ("published_at_utc", "not-a-timestamp"),
        ("published_at_utc", "2026-12-22T02:02:10+25:00"),
        ("published_at_utc", "2026-12-22T25:02:10Z"),
        ("business_date", "garbage"),
        ("business_date", "2026-13-40"),
        ("scheduled_date", "bad_month"),
    ),
)
def test_finalizer_cli_turns_malformed_dates_into_clean_finalize_fail(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    field: str,
    value: str,
) -> None:
    payload = _payload()
    payload["days"][0][field] = value
    days_file = tmp_path / "final_days.json"
    days_file.write_text(json.dumps(payload), encoding="utf-8")
    out_dir = tmp_path / "out"
    rc = main(["--days-json", str(days_file), "--out-dir", str(out_dir), "--write"])
    err = capsys.readouterr().err
    assert rc == 1
    assert "FINALIZE_FAIL:" in err
    assert "Traceback" not in err
    assert "ValueError" not in err
    assert not (out_dir / "slo_report.md").exists()
    assert not (out_dir / "daily_log.md").exists()


@pytest.mark.parametrize(
    "value", ("not-a-timestamp", "2026-12-22T02:02:10+25:00", "2026-12-22T25:02:10Z")
)
def test_finalizer_malformed_published_timestamp_raises_finalize_error(value: str) -> None:
    payload = _payload()
    payload["days"][0]["published_at_utc"] = value
    with pytest.raises(FinalizeError, match="published_at_utc"):
        render_reports(payload)
