"""PostgreSQL logical replication slot lag and inactivity monitor."""

from __future__ import annotations

import argparse
import json
import os
import sys
from collections.abc import Sequence
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

DEFAULT_SLOT_NAME = "dataforge_lakehouse_slot"
DEFAULT_MAX_RETAINED_BYTES = 10_485_760
DEFAULT_MAX_INACTIVE_SECONDS = 60.0
DEFAULT_PG_HOST = "127.0.0.1"
DEFAULT_PG_PORT = 55433
DEFAULT_PG_USER = "dataforge_lakehouse"
DEFAULT_PG_DBNAME = "dataforge_operational"
DB_PASSWORD_ENV = "DATAFORGE_LAKEHOUSE_DB_PASSWORD"

_SLOT_LAG_SQL = """
SELECT slot_name, plugin, active, restart_lsn::text, confirmed_flush_lsn::text, wal_status,
       pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn) AS retained_bytes
FROM pg_replication_slots
WHERE slot_name = %(slot_name)s
"""


@dataclass(frozen=True)
class SlotLag:
    """Observed state of one PostgreSQL logical replication slot."""

    slot_name: str
    active: bool
    plugin: str
    restart_lsn: str | None
    confirmed_flush_lsn: str | None
    wal_status: str | None
    retained_bytes: int | None
    inactive_seconds: float | None = None


def _utc_now(now: datetime | None = None) -> datetime:
    moment = datetime.now(timezone.utc) if now is None else now
    if moment.tzinfo is None:
        return moment.replace(tzinfo=timezone.utc)
    return moment.astimezone(timezone.utc)


def _write_state(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(payload, sort_keys=True, indent=2), encoding="utf-8")
    temporary.replace(path)


def _read_state(path: Path) -> dict[str, Any] | None:
    if not path.exists():
        return None
    raw = json.loads(path.read_text(encoding="utf-8"))
    return raw if isinstance(raw, dict) else None


def fetch_slot_lag(
    *,
    host: str,
    port: int,
    user: str,
    password: str,
    dbname: str,
    slot_name: str = DEFAULT_SLOT_NAME,
) -> list[SlotLag]:
    """Query pg_replication_slots for WAL retention on the configured logical slot."""
    import psycopg

    with psycopg.connect(
        host=host,
        port=port,
        user=user,
        password=password,
        dbname=dbname,
        connect_timeout=10,
    ) as conn:
        with conn.cursor() as cur:
            cur.execute(_SLOT_LAG_SQL, {"slot_name": slot_name})
            rows = cur.fetchall()

    results: list[SlotLag] = []
    for row in rows:
        retained = None if row[6] is None else int(row[6])
        results.append(
            SlotLag(
                slot_name=str(row[0]),
                plugin=str(row[1]),
                active=bool(row[2]),
                restart_lsn=None if row[3] is None else str(row[3]),
                confirmed_flush_lsn=None if row[4] is None else str(row[4]),
                wal_status=None if row[5] is None else str(row[5]),
                retained_bytes=retained,
            )
        )
    return results


def evaluate_slot_lag(
    slots: Sequence[SlotLag],
    *,
    max_retained_bytes: int,
    max_inactive_seconds: float,
    state_path: Path | None,
    now: datetime,
) -> tuple[bool, list[str], list[SlotLag]]:
    """Evaluate WAL retention and inactivity thresholds against observed slot rows."""
    if max_retained_bytes < 0:
        raise ValueError("max_retained_bytes must be non-negative")
    if max_inactive_seconds < 0:
        raise ValueError("max_inactive_seconds must be non-negative")

    now_utc = _utc_now(now)
    if not slots:
        return False, ["slot_missing"], []

    reasons: list[str] = []
    evaluated: list[SlotLag] = []
    prior_state = _read_state(state_path) if state_path is not None else None

    for slot in slots:
        effective_retained = 0 if slot.retained_bytes is None else int(slot.retained_bytes)

        if slot.wal_status == "lost":
            reasons.append("wal_status_lost")
        if effective_retained > max_retained_bytes:
            reasons.append("retained_bytes_exceeded")
        if not slot.active and effective_retained > 0:
            reasons.append("slot_inactive_with_retained_wal")

        inactive_seconds: float | None
        if state_path is None:
            inactive_seconds = None
        else:
            same_slot = (
                prior_state is not None
                and prior_state.get("slot_name") == slot.slot_name
                and isinstance(prior_state.get("last_advanced_at"), str)
            )
            prior_restart_lsn = prior_state.get("restart_lsn") if same_slot and prior_state else None

            if not same_slot or (
                slot.restart_lsn is not None and prior_restart_lsn != slot.restart_lsn
            ):
                _write_state(
                    state_path,
                    {
                        "slot_name": slot.slot_name,
                        "restart_lsn": slot.restart_lsn,
                        "last_advanced_at": now_utc.isoformat(),
                    },
                )
                inactive_seconds = 0.0
            else:
                assert prior_state is not None
                last_advanced = _utc_now(
                    datetime.fromisoformat(str(prior_state["last_advanced_at"]).replace("Z", "+00:00"))
                )
                inactive_seconds = round(max(0.0, (now_utc - last_advanced).total_seconds()), 3)
                if slot.restart_lsn is None and inactive_seconds > max_inactive_seconds:
                    reasons.append("slot_never_advanced")
                elif inactive_seconds > max_inactive_seconds and effective_retained > 0:
                    reasons.append("inactive_seconds_exceeded")

        evaluated.append(replace(slot, inactive_seconds=inactive_seconds))

    deduped_reasons = list(dict.fromkeys(reasons))
    return len(deduped_reasons) == 0, deduped_reasons, evaluated


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Check PostgreSQL logical replication slot WAL retention and inactivity."
    )
    parser.add_argument(
        "--max-retained-bytes",
        type=int,
        default=DEFAULT_MAX_RETAINED_BYTES,
        help="Maximum allowed retained WAL bytes before failing unhealthy.",
    )
    parser.add_argument(
        "--max-inactive-seconds",
        type=float,
        default=DEFAULT_MAX_INACTIVE_SECONDS,
        help="Maximum allowed seconds without restart_lsn advancement while WAL is retained.",
    )
    parser.add_argument(
        "--slot",
        default=DEFAULT_SLOT_NAME,
        help="Logical replication slot name to inspect.",
    )
    parser.add_argument(
        "--state-file",
        type=Path,
        default=None,
        help="Optional local JSON state file used to track restart_lsn advancement.",
    )
    parser.add_argument(
        "--host",
        default=os.environ.get("DATAFORGE_LAKEHOUSE_PG_HOST", DEFAULT_PG_HOST),
        help="PostgreSQL host.",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=int(os.environ.get("DATAFORGE_LAKEHOUSE_PG_PORT", str(DEFAULT_PG_PORT))),
        help="PostgreSQL port.",
    )
    parser.add_argument(
        "--user",
        default=os.environ.get("DATAFORGE_LAKEHOUSE_PG_USER", DEFAULT_PG_USER),
        help="PostgreSQL user.",
    )
    parser.add_argument(
        "--dbname",
        default=os.environ.get("DATAFORGE_LAKEHOUSE_PG_DBNAME", DEFAULT_PG_DBNAME),
        help="PostgreSQL database name.",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint emitting one JSON evidence line and returning 0/1/2."""
    parser = _build_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)
    checked_at = _utc_now()

    if args.max_retained_bytes < 0 or args.max_inactive_seconds < 0:
        error_payload = {
            "slot": args.slot,
            "healthy": False,
            "reasons": ["invalid_threshold"],
            "error": "thresholds must be non-negative",
            "checked_at": checked_at.isoformat(),
        }
        print(json.dumps(error_payload, sort_keys=True))
        return 2

    password = os.environ.get(DB_PASSWORD_ENV, "").strip()
    if not password:
        error_payload = {
            "slot": args.slot,
            "healthy": False,
            "reasons": ["missing_password_env"],
            "error": f"Environment variable {DB_PASSWORD_ENV} must be set",
            "checked_at": checked_at.isoformat(),
        }
        print(json.dumps(error_payload, sort_keys=True))
        return 2

    try:
        slots = fetch_slot_lag(
            host=args.host,
            port=args.port,
            user=args.user,
            password=password,
            dbname=args.dbname,
            slot_name=args.slot,
        )
        healthy, reasons, evaluated = evaluate_slot_lag(
            slots,
            max_retained_bytes=args.max_retained_bytes,
            max_inactive_seconds=args.max_inactive_seconds,
            state_path=args.state_file,
            now=checked_at,
        )
    except Exception as exc:  # noqa: BLE001 - exit 2 on connect/query/state errors
        error_payload = {
            "slot": args.slot,
            "healthy": False,
            "reasons": ["connection_or_query_error"],
            "error": str(exc),
            "checked_at": checked_at.isoformat(),
        }
        print(json.dumps(error_payload, sort_keys=True))
        return 2

    first = evaluated[0] if evaluated else None
    payload = {
        "slot": first.slot_name if first is not None else args.slot,
        "active": first.active if first is not None else None,
        "plugin": first.plugin if first is not None else None,
        "retained_bytes": first.retained_bytes if first is not None else None,
        "restart_lsn": first.restart_lsn if first is not None else None,
        "confirmed_flush_lsn": first.confirmed_flush_lsn if first is not None else None,
        "wal_status": first.wal_status if first is not None else None,
        "inactive_seconds": first.inactive_seconds if first is not None else None,
        "thresholds": {
            "max_retained_bytes": args.max_retained_bytes,
            "max_inactive_seconds": args.max_inactive_seconds,
        },
        "healthy": healthy,
        "reasons": reasons,
        "checked_at": checked_at.isoformat(),
    }
    print(json.dumps(payload, sort_keys=True))
    return 0 if healthy else 1


if __name__ == "__main__":  # pragma: no cover - invoked as CLI
    sys.exit(main())
