"""Offline contract coverage for one-connection operational journal appends."""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any

from dataforge.incremental import source


def test_append_changes_validates_and_uses_one_pg_connection(monkeypatch: Any) -> None:
    calls: list[tuple[str, str, str, str]] = []
    connect_calls: list[str] = []

    class _Cursor:
        def __enter__(self) -> "_Cursor":
            return self

        def __exit__(self, *_args: object) -> None:
            return None

    class _Connection:
        def __enter__(self) -> "_Connection":
            return self

        def __exit__(self, *_args: object) -> None:
            return None

        def cursor(self, *, row_factory: object) -> _Cursor:
            assert row_factory == "dict_row"
            return _Cursor()

    fake_psycopg = SimpleNamespace(
        connect=lambda dsn: (connect_calls.append(dsn), _Connection())[1],
        rows=SimpleNamespace(dict_row="dict_row"),
    )
    monkeypatch.setattr(source, "_psycopg", lambda: fake_psycopg)

    def append_one(
        _cur: object,
        source_table: str,
        business_key: str,
        operation: str,
        _prepared: tuple[dict[str, str], str, str, str, str, str],
    ) -> SimpleNamespace:
        calls.append((source_table, business_key, operation, "single-cursor"))
        return SimpleNamespace(change_seq=len(calls))

    monkeypatch.setattr(source, "_append_prepared_change", append_one)
    events = source.append_changes(
        [
            {
                "source_table": "orders",
                "business_key": "OD1",
                "operation": "I",
                "payload": {
                    "order_id": "OD1",
                    "customer_id": "CD1",
                    "order_date": "2026-12-04",
                    "province_id": "HCM",
                    "status": "delivered",
                    "order_net_amount": "100.00",
                },
                "source_updated_at": "2026-12-04T09:00:00Z",
                "business_event_at": "2026-12-04T09:00:00Z",
                "change_id": "daily-order-1",
            },
            {
                "source_table": "payment_events",
                "business_key": "PD1",
                "operation": "I",
                "payload": {
                    "payment_id": "PD1",
                    "order_id": "OD1",
                    "payment_date": "2026-12-04",
                    "amount": "100.00",
                    "status": "success",
                    "method": "card",
                },
                "source_updated_at": "2026-12-04T11:00:00Z",
                "business_event_at": "2026-12-04T11:00:00Z",
                "change_id": "daily-payment-1",
            },
        ],
        dsn="postgresql://fake-source",
    )
    assert connect_calls == ["postgresql://fake-source"]
    assert len(events) == 2
    assert calls == [
        ("orders", "OD1", "I", "single-cursor"),
        ("payment_events", "PD1", "I", "single-cursor"),
    ]
