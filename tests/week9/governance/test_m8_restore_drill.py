"""Offline safety and SQL-shape tests for the M8.2 restore runner."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

from scripts.m8_restore_drill import (
    DESTINATION_TABLE,
    RESTORE_LABELS,
    RestoreDrillError,
    _assert_outside_p3,
    _labels,
    _parse_utc,
    _resolve_copy_job,
    _row_multiset_sql,
    _schema_signature,
    _table_ref,
    _table_storage_bytes,
)


def test_p3_guard_refuses_the_entire_ict_soak_window() -> None:
    with pytest.raises(RestoreDrillError, match="08:55-10:15"):
        _assert_outside_p3(datetime(2026, 12, 10, 2, 0, tzinfo=timezone.utc))

    timeout_ms = _assert_outside_p3(datetime(2026, 12, 10, 1, 54, tzinfo=timezone.utc))
    assert 0 < timeout_ms <= 600_000
    after_window_ms = _assert_outside_p3(datetime(2026, 12, 10, 3, 16, tzinfo=timezone.utc))
    assert after_window_ms == 600_000


def test_identifier_and_label_freeze_are_exact() -> None:
    project = "p" + "x" * 4 + "z"
    assert _table_ref(project, "m8_restore", DESTINATION_TABLE).endswith(
        f"m8_restore.{DESTINATION_TABLE}"
    )
    with pytest.raises(RestoreDrillError, match="identifier"):
        _table_ref("bad project", "m8_restore", DESTINATION_TABLE)
    with pytest.raises(RestoreDrillError, match="labels"):
        _labels({"labels": {**RESTORE_LABELS, "phase": "m5"}})
    assert _labels({"labels": RESTORE_LABELS}) == RESTORE_LABELS


def test_clone_comparison_sql_uses_explicit_duplicate_preserving_projection() -> None:
    schema = [
        SimpleNamespace(name="order_id", field_type="INTEGER", mode="REQUIRED", fields=[]),
        SimpleNamespace(name="amount", field_type="NUMERIC", mode="NULLABLE", fields=[]),
    ]
    project = "p" + "x" * 4 + "z"
    sql = _row_multiset_sql(
        f"{project}.m_soak_marts.mart_soak_commerce_weather_daily",
        schema,
        "2026-12-10T02:03:04.123456Z",
    )
    assert "STRUCT(`order_id` AS `order_id`, `amount` AS `amount`)" in sql
    assert "FOR SYSTEM_TIME AS OF TIMESTAMP '2026-12-10T02:03:04.123456Z'" in sql
    assert "STRING_AGG(row_hash, '' ORDER BY row_hash)" in sql
    assert "SELECT *" not in sql
    assert _schema_signature(schema)[0]["name"] == "order_id"


def test_frozen_timestamp_must_be_timezone_aware() -> None:
    with pytest.raises(RestoreDrillError, match="offset"):
        _parse_utc("2026-12-10T02:03:04")
    assert _parse_utc("2026-12-10T02:03:04Z").tzinfo == timezone.utc


def test_publication_job_lookup_accepts_bigquery_lowercase_copy_type() -> None:
    project = "p" + "x" * 4 + "z"
    ended = datetime(2026, 12, 10, 2, 3, tzinfo=timezone.utc)
    expected = SimpleNamespace(
        job_id="copy-job",
        job_type="copy",
        destination=SimpleNamespace(
            project=project,
            dataset_id="m_soak_marts",
            table_id="mart_soak_commerce_weather_daily",
        ),
        state="DONE",
        error_result=None,
        ended=ended,
    )

    class FakeClient:
        @staticmethod
        def get_job(job_id: str, *, location: str) -> SimpleNamespace:
            assert job_id == "copy-job"
            assert location == "us-central1"
            return expected

    row = {"job_ids_json": json.dumps(["copy-job"])}
    assert _resolve_copy_job(FakeClient(), "us-central1", row, project) is expected




def test_storage_byte_parser_keeps_physical_bytes_separate_when_available() -> None:
    table = SimpleNamespace(
        to_api_repr=lambda: {"numTotalLogicalBytes": "1083", "numTotalPhysicalBytes": "512"}
    )
    assert _table_storage_bytes(table) == (1083, 512)

    table_without_physical = SimpleNamespace(to_api_repr=lambda: {"numBytes": "1083"})
    assert _table_storage_bytes(table_without_physical) == (1083, None)
