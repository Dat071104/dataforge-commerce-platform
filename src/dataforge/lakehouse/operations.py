"""Shared operation vocabulary for the lakehouse CDC pipeline."""

from __future__ import annotations

OP_UPSERT = "upsert"
OP_DELETE = "delete"
OP_TOMBSTONE = "tombstone"

DEBEZIUM_OPERATIONS: dict[str, str] = {
    "c": OP_UPSERT,
    "u": OP_UPSERT,
    "d": OP_DELETE,
    "r": OP_UPSERT,
}
