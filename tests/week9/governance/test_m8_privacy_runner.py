from __future__ import annotations

import json
import subprocess
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from dataforge.privacy.erasure import M8_PRIVACY_LABELS, M8_PRIVACY_TARGETS
from scripts import m8_privacy_drill as runner
from scripts.m8_privacy_drill import (
    M8CloudGuardError,
    _base_source_select,
    _bq_dataset_not_found,
    _bq_phase_m8_inventory,
    _compute_phase_m8_inventory,
    _create_schema_sql,
    _ctas_sql,
    _job_labels,
    _read_manifest,
    _verify_m8_resume,
    assert_m8_job_window,
    run_x1_preflight,
)


@pytest.mark.parametrize(
    "moment",
    [
        datetime(2026, 12, 10, 1, 55, tzinfo=timezone.utc),
        datetime(2026, 12, 10, 2, 30, tzinfo=timezone.utc),
        datetime(2026, 12, 10, 3, 14, 59, tzinfo=timezone.utc),
        datetime(2026, 12, 10, 1, 46, tzinfo=timezone.utc),
    ],
    ids=["window-start", "inside-window", "window-end-minus-one", "timeout-buffer-overlap"],
)
def test_m8_job_guard_refuses_soak_window_and_jobs_that_may_overlap(moment: datetime) -> None:
    with pytest.raises(M8CloudGuardError):
        assert_m8_job_window(moment)


def test_m8_job_guard_allows_safe_boundaries_and_requires_aware_time() -> None:
    assert_m8_job_window(datetime(2026, 12, 10, 1, 45, 59, tzinfo=timezone.utc)) is None
    assert_m8_job_window(datetime(2026, 12, 10, 3, 15, tzinfo=timezone.utc)) is None
    with pytest.raises(M8CloudGuardError, match="aware"):
        assert_m8_job_window(datetime(2026, 12, 10, 12, 0))


def test_m8_query_labels_cannot_be_used_for_another_phase() -> None:
    assert _job_labels("m8-privacy-count") == {
        "team": "dataforge",
        "phase": "m8",
        "purpose": "m8-privacy-count",
    }
    with pytest.raises(M8CloudGuardError):
        _job_labels("m5-maintenance")


def test_source_slice_is_explicit_and_uses_only_current_synthetic_dimension_row() -> None:
    sql = _base_source_select("dataforge-test-1234", "2026-12-10T12:00:00Z")

    assert "SELECT *" not in sql
    assert "is_current IS TRUE" in sql
    assert "is_inferred IS FALSE" in sql
    assert "is_unknown IS FALSE" in sql
    assert "ROW_NUMBER() OVER (ORDER BY customer_id) = 1" in sql
    assert "LIMIT 1" not in sql
    assert "TO_HEX(SHA256(CAST(customer_id AS STRING)))" in sql


def test_m8_schema_and_table_ddl_fix_location_labels_and_absolute_expiry() -> None:
    schema_sql = _create_schema_sql("dataforge-test-1234", "m8_privacy", M8_PRIVACY_LABELS)
    table_sql = _ctas_sql(
        "dataforge-test-1234",
        "raw_customer_profiles",
        "SELECT 1 AS ingested_at",
        "2026-12-24T00:00:00Z",
    )

    assert "max_time_travel_hours=48" in schema_sql
    assert "default_table_expiration_days=14" in schema_sql
    assert "location='us-central1'" in schema_sql
    assert "PARTITION BY DATE(ingested_at)" in table_sql
    assert "partition_expiration_days=14" in table_sql
    assert "expiration_timestamp=TIMESTAMP(\"2026-12-24T00:00:00Z\")" in table_sql
    assert '"purpose", "m8-privacy"' in table_sql


def test_private_manifest_reader_accepts_windows_utf8_bom(tmp_path: Path) -> None:
    manifest = {
        "subphase": "M8.1+M8.2",
        "project_id": "dataforge-test-1234",
        "location": "us-central1",
        "datasets": [
            {"dataset_id": "m8_privacy", "create_options": {"labels": dict(M8_PRIVACY_LABELS)}}
        ],
        "table_manifest": [
            {
                "table": table,
                "table_type": "BASE TABLE",
                "table_expiration_utc": "2026-12-24T00:00:00Z",
                "labels": dict(M8_PRIVACY_LABELS),
            }
            for _, table in M8_PRIVACY_TARGETS
        ],
    }
    path = tmp_path / "private_manifest.json"
    path.write_text(json.dumps(manifest), encoding="utf-8-sig")

    assert _read_manifest(path)["location"] == "us-central1"


def test_x1_bigquery_listing_uses_only_the_phase_m8_filter(monkeypatch) -> None:
    calls: list[list[str]] = []

    def fake_cli(arguments):
        calls.append(list(arguments))
        return subprocess.CompletedProcess(arguments, 0, "[]", "")

    monkeypatch.setattr(runner, "_run_readonly_cli", fake_cli)

    assert _bq_phase_m8_inventory("dataforge-test-1234") == []
    assert calls == [
        [
            "bq",
            "ls",
            "--format=prettyjson",
            "--filter=labels.phase:m8",
            "--project_id=dataforge-test-1234",
        ]
    ]


def test_x1_bq_show_accepts_not_found_and_rejects_permission_errors(monkeypatch) -> None:
    monkeypatch.setattr(
        runner,
        "_run_readonly_cli",
        lambda args: subprocess.CompletedProcess(
            args, 1, "", "BigQuery error: Not found: Dataset dataforge-test-1234:m8_privacy"
        ),
    )
    assert _bq_dataset_not_found("dataforge-test-1234", "m8_privacy") is True

    monkeypatch.setattr(
        runner,
        "_run_readonly_cli",
        lambda args: subprocess.CompletedProcess(args, 1, "", "Access Denied: permission denied"),
    )
    with pytest.raises(M8CloudGuardError, match="NotFound"):
        _bq_dataset_not_found("dataforge-test-1234", "m8_privacy")


def test_x1_compute_lists_exact_services_with_label_or_name_filter(monkeypatch) -> None:
    calls: list[list[str]] = []

    def fake_cli(arguments):
        calls.append(list(arguments))
        return subprocess.CompletedProcess(arguments, 0, "[]", "")

    monkeypatch.setattr(runner, "_run_readonly_cli", fake_cli)
    result = _compute_phase_m8_inventory("dataforge-test-1234")

    assert result == {"instances": [], "disks": [], "firewall_rules": []}
    assert [call[2] for call in calls] == ["instances", "disks", "firewall-rules"]
    assert all("--filter=labels.phase=m8 OR name~m8" in call for call in calls)


def test_x1_receipt_records_read_only_inventory_and_source_metadata(tmp_path: Path, monkeypatch) -> None:
    manifest = {
        "project_id": "dataforge-test-1234",
        "location": "us-central1",
        "datasets": [{"dataset_id": "m8_privacy"}, {"dataset_id": "m8_restore"}],
        "retention": {"partition_date_utc": "2026-12-10"},
    }
    path = tmp_path / "private_manifest.json"
    path.write_text(json.dumps(manifest), encoding="utf-8")
    monkeypatch.setattr(runner, "_bq_phase_m8_inventory", lambda project_id: [])
    monkeypatch.setattr(runner, "_bq_dataset_not_found", lambda project_id, dataset_id: True)
    monkeypatch.setattr(
        runner,
        "_compute_phase_m8_inventory",
        lambda project_id: {"instances": [], "disks": [], "firewall_rules": []},
    )
    monkeypatch.setattr(
        runner,
        "_dataset_snapshot",
        lambda client, project, dataset: {
            "dataset_id": dataset,
            "location": "us-central1",
            "labels": {},
            "default_table_expiration_ms": None,
            "max_time_travel_hours": 168,
        },
    )
    monkeypatch.setattr(
        runner,
        "_run_query",
        lambda *args, **kwargs: (SimpleNamespace(total_bytes_processed=256), []),
    )

    receipt = run_x1_preflight(object(), manifest, path)

    assert receipt["m8_datasets_absent"] is True
    assert receipt["m8_dataset_not_found"] == {"m8_privacy": True, "m8_restore": True}
    assert receipt["bq_phase_m8_resource_count"] == 0
    assert receipt["compute_phase_m8_resource_counts"] == {
        "instances": 0,
        "disks": 0,
        "firewall_rules": 0,
    }
    assert "bq ls --format=prettyjson" in receipt["inventory_method"]
    assert Path(tmp_path / "x1_preflight.json").exists()


def test_resume_requires_exact_owned_schema_jobs_failed_raw_ctas_and_empty_datasets(
    tmp_path: Path, monkeypatch
) -> None:
    project = "dataforge-test-1234"
    datasets = [
        {
            "dataset_id": dataset_id,
            "create_options": {
                "labels": {
                    **dict(M8_PRIVACY_LABELS),
                    "purpose": f"m8-{purpose}",
                },
                "location": "us-central1",
                "default_table_expiration_days": 14,
                **({"max_time_travel_hours": 48} if dataset_id == "m8_privacy" else {}),
            },
        }
        for dataset_id, purpose in (("m8_privacy", "privacy"), ("m8_restore", "restore"))
    ]
    manifest = {"project_id": project, "location": "us-central1", "datasets": datasets}
    manifest_path = tmp_path / "private_manifest.json"
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
    ledger_path = tmp_path / "bytes_ledger.md"
    ledger_path.write_text(
        "| job_id | purpose | estimated_bytes | billed_bytes | status |\n"
        "| --- | --- | ---: | ---: | --- |\n"
        "| m8_daily_soak_check_20261210_1047z | m8-daily-soak-check | 500 | 20971520 | DONE |\n"
        "| schema-privacy | m8-m8-privacy-schema | 10485760 | 0 | DONE |\n"
        "| schema-restore | m8-m8-restore-schema | 10485760 | 0 | DONE |\n"
        "| raw-ctas | m8-privacy-raw-ctas | 10485760 | 0 | FAILED |\n",
        encoding="utf-8",
    )
    monkeypatch.setattr(
        runner,
        "_require_fresh_preflight",
        lambda path: {"checked_at_utc": "2026-12-10T05:21:21Z"},
    )

    class _ResumeClient:
        def get_job(self, job_id: str, *, location: str) -> Any:
            purposes = {
                "schema-privacy": "m8-m8-privacy-schema",
                "schema-restore": "m8-m8-restore-schema",
                "raw-ctas": "m8-privacy-raw-ctas",
            }
            purpose = purposes[job_id]
            return SimpleNamespace(
                state="DONE",
                labels={"team": "dataforge", "phase": "m8", "purpose": purpose},
                error_result=(
                    {
                        "reason": "invalidQuery",
                        "message": "Result of ORDER BY queries cannot be partitioned by field 'ingested_at'",
                    }
                    if job_id == "raw-ctas"
                    else None
                ),
            )

        def get_dataset(self, resource: str) -> Any:
            dataset_id = resource.split(".")[-1]
            labels = next(item["create_options"]["labels"] for item in datasets if item["dataset_id"] == dataset_id)
            return SimpleNamespace(
                location="us-central1",
                labels=labels,
                default_table_expiration_ms=14 * 24 * 60 * 60 * 1000,
                max_time_travel_hours=48 if dataset_id == "m8_privacy" else 168,
            )

        def list_tables(self, resource: str) -> list[Any]:
            return []

    receipt = _verify_m8_resume(_ResumeClient(), manifest, manifest_path)

    assert receipt["safe_to_resume_listed_raw_ctas"] is True
    assert len(receipt["owned_dataset_creation_jobs"]) == 3
    assert receipt["datasets"]["m8_privacy"]["max_time_travel_hours"] == 48
    assert receipt["datasets"]["m8_restore"]["max_time_travel_hours"] == 168
    assert Path(tmp_path / "resume_verification.json").exists()
