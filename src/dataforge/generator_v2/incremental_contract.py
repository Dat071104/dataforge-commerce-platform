"""Typed adapter to the offline operational-source event validator."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any, cast


def prepare_event(event: Mapping[str, object]) -> tuple[dict[str, str], str, str, str, str, str]:
    from dataforge.incremental.source import _prepare_event

    payload = cast(Mapping[str, Any], event["payload"])
    return _prepare_event(
        cast(str, event["source_table"]),
        cast(str, event["business_key"]),
        cast(str, event["operation"]),
        payload,
        cast(str, event["source_updated_at"]),
        cast(str, event["business_event_at"]),
        cast(str | None, event["change_id"]),
    )
