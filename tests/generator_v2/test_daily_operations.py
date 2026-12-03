from __future__ import annotations

import json
from datetime import date
from pathlib import Path

from dataforge.generator_v2 import generate_dataset
from dataforge.incremental.source import _prepare_event


def test_daily_operations_match_source_contract_and_resends_are_stable(tmp_path: Path) -> None:
    output = tmp_path / "daily"
    result = generate_dataset(
        "daily",
        seed=42,
        output=output,
        business_date=date(2026, 1, 2),
    )
    assert result["profile"] == "daily"
    assert result["total_lines"] > 0
    operations_path = output / "operations.jsonl"
    operations = [json.loads(line) for line in operations_path.read_text(encoding="utf-8").splitlines()]
    expected_keys = {
        "source_table", "business_key", "operation", "payload",
        "source_updated_at", "business_event_at", "change_id",
    }
    event_hashes: dict[str, str] = {}
    duplicate_count = 0
    for event in operations:
        assert set(event) == expected_keys
        _, _, _, _, event_sha, change_id = _prepare_event(
            event["source_table"],
            event["business_key"],
            event["operation"],
            event["payload"],
            event["source_updated_at"],
            event["business_event_at"],
            event["change_id"],
        )
        if change_id in event_hashes:
            duplicate_count += 1
            assert event_hashes[change_id] == event_sha
        else:
            event_hashes[change_id] = event_sha
    assert duplicate_count == result["tables"]["operations"]["duplicate_rows"]
    operations_table = result["tables"]["operations"]
    assert len(operations) == operations_table["physical_rows"]


def test_hr_stub_refuses_before_creating_output(tmp_path: Path) -> None:
    output = tmp_path / "hr-output"
    try:
        generate_dataset("large", seed=42, output=output, domain="hr")
    except NotImplementedError as exc:
        assert "hr-extension-interface" in str(exc)
    else:
        raise AssertionError("HR generation must remain an interface stub")
    assert not output.exists()
