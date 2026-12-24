"""Unit tests for PostgreSQL logical replication slot lag evaluation and CLI."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from dataforge.lakehouse import slot_lag as slot_lag_module
from dataforge.lakehouse.slot_lag import (
    DB_PASSWORD_ENV,
    SlotLag,
    evaluate_slot_lag,
    main,
)

T0 = datetime(2026, 12, 24, 10, 0, 0, tzinfo=UTC)


def _slot(
    *,
    slot_name: str = "dataforge_lakehouse_slot",
    active: bool = True,
    restart_lsn: str | None = "0/16B3748",
    confirmed_flush_lsn: str | None = "0/16B3748",
    wal_status: str | None = "reserved",
    retained_bytes: int | None = 4096,
) -> SlotLag:
    return SlotLag(
        slot_name=slot_name,
        active=active,
        plugin="pgoutput",
        restart_lsn=restart_lsn,
        confirmed_flush_lsn=confirmed_flush_lsn,
        wal_status=wal_status,
        retained_bytes=retained_bytes,
    )


def test_evaluate_slot_lag_missing_slot_is_unhealthy() -> None:
    healthy, reasons, evaluated = evaluate_slot_lag(
        [],
        max_retained_bytes=10_000,
        max_inactive_seconds=60.0,
        state_path=None,
        now=T0,
    )

    assert healthy is False
    assert reasons == ["slot_missing"]
    assert evaluated == []


def test_evaluate_slot_lag_healthy_without_state_file_reports_null_inactivity() -> None:
    healthy, reasons, evaluated = evaluate_slot_lag(
        [_slot(retained_bytes=1024)],
        max_retained_bytes=10_000,
        max_inactive_seconds=60.0,
        state_path=None,
        now=T0,
    )

    assert healthy is True
    assert reasons == []
    assert len(evaluated) == 1
    assert evaluated[0].inactive_seconds is None


def test_evaluate_slot_lag_flags_retained_bytes_inactive_and_lost_wal() -> None:
    healthy, reasons, _ = evaluate_slot_lag(
        [_slot(active=False, retained_bytes=20_000, wal_status="lost")],
        max_retained_bytes=10_000,
        max_inactive_seconds=60.0,
        state_path=None,
        now=T0,
    )

    assert healthy is False
    assert "retained_bytes_exceeded" in reasons
    assert "slot_inactive_with_retained_wal" in reasons
    assert "wal_status_lost" in reasons


def test_evaluate_slot_lag_inactive_slot_with_zero_retained_wal_stays_healthy() -> None:
    healthy, reasons, _ = evaluate_slot_lag(
        [_slot(active=False, retained_bytes=0)],
        max_retained_bytes=10_000,
        max_inactive_seconds=60.0,
        state_path=None,
        now=T0,
    )

    assert healthy is True
    assert reasons == []


def test_evaluate_slot_lag_tracks_inactivity_and_resets_when_lsn_advances(tmp_path: Path) -> None:
    state_file = tmp_path / "slot_lag_state.json"

    # Run 1: seeds state file -> 0s inactive, healthy
    h1, r1, e1 = evaluate_slot_lag(
        [_slot(restart_lsn="0/1000", retained_bytes=2048)],
        max_retained_bytes=10_000,
        max_inactive_seconds=60.0,
        state_path=state_file,
        now=T0,
    )
    assert h1 is True and r1 == []
    assert e1[0].inactive_seconds == 0.0
    assert state_file.exists()

    # Run 2: +30s, LSN unchanged -> still within 60s threshold
    h2, r2, e2 = evaluate_slot_lag(
        [_slot(restart_lsn="0/1000", retained_bytes=4096)],
        max_retained_bytes=10_000,
        max_inactive_seconds=60.0,
        state_path=state_file,
        now=T0 + timedelta(seconds=30),
    )
    assert h2 is True and r2 == []
    assert e2[0].inactive_seconds == 30.0

    # Run 3: +75s, LSN still unchanged with retained WAL -> unhealthy
    h3, r3, e3 = evaluate_slot_lag(
        [_slot(restart_lsn="0/1000", retained_bytes=8192)],
        max_retained_bytes=10_000,
        max_inactive_seconds=60.0,
        state_path=state_file,
        now=T0 + timedelta(seconds=75),
    )
    assert h3 is False
    assert r3 == ["inactive_seconds_exceeded"]
    assert e3[0].inactive_seconds == 75.0

    # Run 4: LSN advances -> resets inactivity timer, healthy again
    h4, r4, e4 = evaluate_slot_lag(
        [_slot(restart_lsn="0/2000", retained_bytes=1024)],
        max_retained_bytes=10_000,
        max_inactive_seconds=60.0,
        state_path=state_file,
        now=T0 + timedelta(seconds=80),
    )
    assert h4 is True and r4 == []
    assert e4[0].inactive_seconds == 0.0


def test_evaluate_slot_lag_fresh_null_restart_lsn_flags_never_advanced_after_timeout(
    tmp_path: Path,
) -> None:
    state_file = tmp_path / "fresh_slot.json"
    fresh = _slot(restart_lsn=None, confirmed_flush_lsn=None, retained_bytes=None)

    h1, r1, _ = evaluate_slot_lag(
        [fresh],
        max_retained_bytes=10_000,
        max_inactive_seconds=60.0,
        state_path=state_file,
        now=T0,
    )
    assert h1 is True and r1 == []

    h2, r2, _ = evaluate_slot_lag(
        [fresh],
        max_retained_bytes=10_000,
        max_inactive_seconds=60.0,
        state_path=state_file,
        now=T0 + timedelta(seconds=65),
    )
    assert h2 is False
    assert r2 == ["slot_never_advanced"]


def test_evaluate_slot_lag_rejects_negative_thresholds() -> None:
    with pytest.raises(ValueError, match="max_retained_bytes"):
        evaluate_slot_lag(
            [_slot()],
            max_retained_bytes=-1,
            max_inactive_seconds=60.0,
            state_path=None,
            now=T0,
        )
    with pytest.raises(ValueError, match="max_inactive_seconds"):
        evaluate_slot_lag(
            [_slot()],
            max_retained_bytes=100,
            max_inactive_seconds=-1.0,
            state_path=None,
            now=T0,
        )


def test_cli_main_exits_0_healthy_1_unhealthy_and_2_on_config_or_connect_error(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    # Missing password env -> exit 2
    monkeypatch.delenv(DB_PASSWORD_ENV, raising=False)
    code = main(["--slot", "dataforge_lakehouse_slot"])
    assert code == 2
    out = json.loads(capsys.readouterr().out)
    assert out["healthy"] is False
    assert "missing_password_env" in out["reasons"]

    # Negative threshold -> exit 2
    monkeypatch.setenv(DB_PASSWORD_ENV, "test-secret")
    code = main(["--max-retained-bytes", "-5"])
    assert code == 2
    capsys.readouterr()

    # Connection error -> exit 2
    def fail_connect(**_kwargs: Any) -> list[SlotLag]:
        raise RuntimeError("connection refused")

    monkeypatch.setattr(slot_lag_module, "fetch_slot_lag", fail_connect)
    code = main([])
    assert code == 2
    err_out = json.loads(capsys.readouterr().out)
    assert err_out["healthy"] is False
    assert "connection_or_query_error" in err_out["reasons"]

    # Healthy slot -> exit 0
    state_file = tmp_path / "cli_state.json"
    monkeypatch.setattr(
        slot_lag_module, "fetch_slot_lag", lambda **_kwargs: [_slot(retained_bytes=512)]
    )
    code = main(["--max-retained-bytes", "1048576", "--state-file", str(state_file)])
    assert code == 0
    ok_out = json.loads(capsys.readouterr().out)
    assert ok_out["healthy"] is True
    assert ok_out["retained_bytes"] == 512
    assert ok_out["inactive_seconds"] == 0.0
    assert ok_out["thresholds"]["max_retained_bytes"] == 1048576

    # Unhealthy slot -> exit 1
    monkeypatch.setattr(
        slot_lag_module,
        "fetch_slot_lag",
        lambda **_kwargs: [_slot(active=False, retained_bytes=5_000_000)],
    )
    code = main(["--max-retained-bytes", "1048576"])
    assert code == 1
    bad_out = json.loads(capsys.readouterr().out)
    assert bad_out["healthy"] is False
    assert "retained_bytes_exceeded" in bad_out["reasons"]
    assert "slot_inactive_with_retained_wal" in bad_out["reasons"]


def test_cli_never_accepts_password_argument() -> None:
    with pytest.raises(SystemExit):
        main(["--password", "should-fail"])
