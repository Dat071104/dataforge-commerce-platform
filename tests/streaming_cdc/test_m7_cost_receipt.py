from __future__ import annotations

import json
import re
from datetime import datetime
from pathlib import Path

import pytest

RECEIPT = Path(__file__).resolve().parents[2] / "docs" / "evidence" / "m7" / "cost_estimate.json"


@pytest.fixture(scope="module")
def receipt() -> dict:
    return json.loads(RECEIPT.read_text(encoding="utf-8"))


def _hours(created: str, deleted: str) -> float:
    start = datetime.fromisoformat(created.replace("Z", "+00:00"))
    end = datetime.fromisoformat(deleted.replace("Z", "+00:00"))
    return (end - start).total_seconds() / 3600


def test_vm_hours_reconcile_with_the_recorded_timestamps(receipt):
    recorded = {vm["id"]: vm["recorded_duration_hours"] for vm in receipt["vms"]}
    assert set(recorded) == {"VM1", "VM2"}
    for vm in receipt["vms"]:
        derived = _hours(vm["created_utc"], vm["deleted_utc"])
        # Minute-precision timestamps bound the difference; the recorded figure is rounded.
        assert abs(derived - vm["recorded_duration_hours"]) < 0.02
        assert vm["duration_from_timestamps_hours"] == pytest.approx(derived, abs=0.0006)
    assert sum(recorded.values()) == pytest.approx(receipt["usage"]["vm_hours_total"])
    assert receipt["usage"]["vm_hours_total"] == 6.585
    assert receipt["usage"]["vm_slots_used"] == 2
    assert receipt["usage"]["vm_slots_used"] <= receipt["usage"]["vm_slots_limit"] == 4
    assert receipt["usage"]["vm_hours_total"] <= receipt["usage"]["vm_hours_limit"] == 12


def test_cost_components_follow_the_dated_rates(receipt):
    hours = receipt["usage"]["vm_hours_total"]
    rates = receipt["rates"]
    disk_gib = receipt["vm_shape"]["boot_disk_gib"]
    compute = hours * rates["e2_standard_4_usd_per_hour"]["value"]
    disk = hours * disk_gib * rates["balanced_pd_usd_per_gib_hour"]["value"]
    address = hours * rates["in_use_external_ipv4_usd_per_hour"]["value"]
    components = receipt["components_usd"]
    assert components["compute"]["value"] == pytest.approx(compute, abs=1e-6)
    assert components["boot_disk"]["value"] == pytest.approx(disk, abs=1e-6)
    assert components["external_ipv4"]["value"] == pytest.approx(address, abs=1e-6)
    total = compute + disk + address
    assert receipt["estimate_usd"]["value"] == pytest.approx(total, abs=1e-6)
    assert round(total, 3) == receipt["estimate_usd"]["rounded_for_reports"] == 0.961
    ceiling = 12 * (
        rates["e2_standard_4_usd_per_hour"]["value"]
        + disk_gib * rates["balanced_pd_usd_per_gib_hour"]["value"]
        + rates["in_use_external_ipv4_usd_per_hour"]["value"]
    )
    assert receipt["twelve_hour_ceiling_forecast_usd"]["value"] == pytest.approx(ceiling, abs=1e-6)
    assert all(rate["source"].startswith("https://cloud.google.com/") for rate in rates.values())


def test_public_receipt_names_no_project_identifiers_hosts_or_addresses(receipt):
    text = RECEIPT.read_text(encoding="utf-8")
    assert not re.search(r"\b\d{1,3}(\.\d{1,3}){3}\b", text)
    assert not re.search(r"[\w.+-]+@[\w-]+\.[\w.]+", text)
    assert "m7-stream-2026" not in text
    assert "88a2ffe3" not in text
    assert [vm["id"] for vm in receipt["vms"]] == ["VM1", "VM2"]
