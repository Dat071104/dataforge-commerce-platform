"""Landing-level idempotency guard on request_id executed before G1 (PM1-A3)."""
from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Protocol

from .results import DQResult, ResultSink, add_result_context, make_result

IDEMPOTENCY_CHECK_ID = "G1.LANDING.IDEMPOTENCY_REPLAY"
_VOLATILE_COLUMNS = frozenset({"landed_at"})


class IdempotencyConflictError(ValueError):
    """Raised when an existing request_id is replayed with conflicting landing rows."""


@dataclass(frozen=True)
class IdempotencyRecord:
    request_id: str
    payload_sha256: str
    row_count: int
    recorded_at_utc: str


@dataclass(frozen=True)
class IdempotencyVerdict:
    action: str  # PROCEED | NO_OP | BLOCK
    status: str  # PASS | NOOP | FAIL
    request_id: str
    payload_sha256: str
    reason: str
    result: DQResult | None = None


class IdempotencyStore(Protocol):
    def get(self, request_id: str) -> IdempotencyRecord | None: ...

    def put(self, record: IdempotencyRecord) -> None: ...


class MemoryIdempotencyStore:
    """In-process request_id ledger for local G1/WAP tests."""

    def __init__(self) -> None:
        self._records: dict[str, IdempotencyRecord] = {}

    def get(self, request_id: str) -> IdempotencyRecord | None:
        return self._records.get(request_id)

    def put(self, record: IdempotencyRecord) -> None:
        existing = self._records.get(record.request_id)
        if existing is not None:
            if existing.payload_sha256 == record.payload_sha256:
                return
            raise IdempotencyConflictError(
                f"request_id {record.request_id} already exists with a different payload digest"
            )
        self._records[record.request_id] = record


class JsonlIdempotencyStore:
    """Append-only file-backed request_id ledger for local drill runs."""

    def __init__(self, path: str | Path) -> None:
        self.path = Path(path)

    def _load(self) -> dict[str, IdempotencyRecord]:
        if not self.path.is_file():
            return {}
        loaded: dict[str, IdempotencyRecord] = {}
        for line in self.path.read_text(encoding="utf-8").splitlines():
            if not line.strip():
                continue
            row = json.loads(line)
            rec = IdempotencyRecord(
                request_id=str(row["request_id"]),
                payload_sha256=str(row["payload_sha256"]),
                row_count=int(row["row_count"]),
                recorded_at_utc=str(row["recorded_at_utc"]),
            )
            loaded[rec.request_id] = rec
        return loaded

    def get(self, request_id: str) -> IdempotencyRecord | None:
        return self._load().get(request_id)

    def put(self, record: IdempotencyRecord) -> None:
        existing = self.get(record.request_id)
        if existing is not None:
            if existing.payload_sha256 == record.payload_sha256:
                return
            raise IdempotencyConflictError(
                f"request_id {record.request_id} already exists with a different payload digest"
            )
        self.path.parent.mkdir(parents=True, exist_ok=True)
        payload = {
            "request_id": record.request_id,
            "payload_sha256": record.payload_sha256,
            "row_count": record.row_count,
            "recorded_at_utc": record.recorded_at_utc,
        }
        with self.path.open("a", encoding="utf-8", newline="\n") as stream:
            stream.write(json.dumps(payload, sort_keys=True) + "\n")


def _normalize_cell(value: Any) -> Any:
    if value is None:
        return None
    try:
        import pandas as pd  # type: ignore[import-untyped]

        if pd.isna(value):
            return None
    except (TypeError, ValueError):
        pass
    if hasattr(value, "isoformat"):
        return value.isoformat()
    if isinstance(value, float):
        return repr(float(value))
    return str(value) if not isinstance(value, (bool, int, str)) else value


def canonical_landing_payload_sha256(frame: Any) -> str:
    """Compute a stable SHA-256 digest over non-volatile landing row contents."""
    columns = sorted(str(col) for col in frame.columns if str(col) not in _VOLATILE_COLUMNS)
    normalized_rows = []
    for _, row in frame[columns].iterrows():
        normalized_rows.append({col: _normalize_cell(row[col]) for col in columns})
    normalized_rows.sort(
        key=lambda item: (
            str(item.get("request_id", "")),
            str(item.get("observation_date", "")),
            str(item.get("province_id", "")),
            json.dumps(item, sort_keys=True),
        )
    )
    encoded = json.dumps(
        {"columns": columns, "rows": normalized_rows},
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def extract_single_request_id(frame: Any) -> str | None:
    """Return the unique non-null request_id if the batch is keyed to a single request."""
    if "request_id" not in frame.columns:
        return None
    raw_values = [val for val in frame["request_id"].tolist() if val is not None and str(val) != "nan"]
    unique = {str(val).strip() for val in raw_values if str(val).strip()}
    if len(unique) != 1:
        return None
    return next(iter(unique))


def check_landing_idempotency(
    frame: Any,
    store: IdempotencyStore,
    *,
    dataset: str,
    observation_date: str,
    run_id: str,
    contract_version: str = "1.0.0",
    result_sink: ResultSink | None = None,
) -> IdempotencyVerdict:
    """Reject conflicting request_id replays and short-circuit identical replays before G1."""
    if "request_id" not in frame.columns or len(frame) == 0:
        return IdempotencyVerdict(
            action="PROCEED",
            status="PASS",
            request_id="",
            payload_sha256="",
            reason="no request_id key to deduplicate before G1",
        )

    raw_ids = [
        None if (val is None or (isinstance(val, float) and val != val)) else str(val).strip()
        for val in frame["request_id"].tolist()
    ]
    non_empty = sorted({rid for rid in raw_ids if rid})
    if not non_empty:
        return IdempotencyVerdict(
            action="PROCEED",
            status="PASS",
            request_id="",
            payload_sha256="",
            reason="null request_id handled by G1 schema check",
        )

    payload_sha = canonical_landing_payload_sha256(frame)
    per_request_sha: dict[str, str] = {}
    for rid in non_empty:
        subframe = (
            frame
            if len(non_empty) == 1
            else frame.loc[frame["request_id"].astype(str).str.strip() == rid]
        )
        per_request_sha[rid] = canonical_landing_payload_sha256(subframe)

    existing_records: dict[str, IdempotencyRecord] = {}
    for rid in non_empty:
        record = store.get(rid)
        if record is not None:
            existing_records[rid] = record

    if not existing_records:
        return IdempotencyVerdict(
            action="PROCEED",
            status="PASS",
            request_id=",".join(non_empty),
            payload_sha256=payload_sha,
            reason="unseen request_id batch",
        )

    # Identical single/multi-request batch replay: every key exists AND matches its subframe digest -> NO_OP before G1.
    all_known_match = (len(existing_records) == len(non_empty)) and all(
        existing_records[rid].payload_sha256 == per_request_sha[rid] for rid in non_empty
    )
    if all_known_match:
        request_id_label = non_empty[0] if len(non_empty) == 1 else ",".join(non_empty)
        first_recorded_at = existing_records[non_empty[0]].recorded_at_utc
        result = add_result_context(
            make_result(
                run_id=run_id,
                check_id=IDEMPOTENCY_CHECK_ID,
                layer="G1",
                severity="None",
                status="NOOP",
                observed={
                    "request_id": request_id_label,
                    "request_ids": non_empty,
                    "payload_sha256": payload_sha,
                    "per_request_sha256": per_request_sha,
                    "prior_recorded_at_utc": first_recorded_at,
                    "pre_g1_replay_noop": True,
                },
                threshold="identical request_id + payload_sha256 is NO_OP before G1",
                failing_rows=0,
                contract_version=contract_version,
            ),
            dataset=dataset,
            event_date=observation_date,
            publish_action="PUBLISH",
        )
        if result_sink is not None:
            result_sink.write([result])
        return IdempotencyVerdict(
            action="NO_OP",
            status="NOOP",
            request_id=request_id_label,
            payload_sha256=payload_sha,
            reason="identical request_id batch already landed; skipping G1 and publish as NO_OP",
            result=result,
        )

    # Conflict: partial overlap or mismatched payload digest on at least one request_id -> BLOCK.
    mismatched_ids = sorted(
        rid
        for rid in existing_records
        if existing_records[rid].payload_sha256 != per_request_sha[rid]
    )
    conflict_ids = mismatched_ids or sorted(existing_records)
    result = add_result_context(
        make_result(
            run_id=run_id,
            check_id=IDEMPOTENCY_CHECK_ID,
            layer="G1",
            severity="P1",
            status="FAIL",
            observed={
                "conflicting_request_ids": conflict_ids,
                "payload_sha256": payload_sha,
                "pre_g1_idempotency_conflict": True,
            },
            threshold="reusing request_id with differing payload must fail closed",
            failing_rows=int(len(frame)),
            contract_version=contract_version,
        ),
        dataset=dataset,
        event_date=observation_date,
        publish_action="BLOCK",
    )
    if result_sink is not None:
        result_sink.write([result])
    return IdempotencyVerdict(
        action="BLOCK",
        status="FAIL",
        request_id=",".join(conflict_ids),
        payload_sha256=payload_sha,
        reason="request_id conflict: payload hash does not match landed record",
        result=result,
    )


def record_landed_request_ids(frame: Any, store: IdempotencyStore) -> list[IdempotencyRecord]:
    """Persist committed request_id -> canonical payload hash after gate pass."""
    if "request_id" not in frame.columns or len(frame) == 0:
        return []
    now_utc = datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")
    request_ids = sorted(
        {
            str(val).strip()
            for val in frame["request_id"].tolist()
            if val is not None and str(val).strip() and str(val) != "nan"
        }
    )
    if len(request_ids) == 1:
        rid = request_ids[0]
        rec = IdempotencyRecord(
            request_id=rid,
            payload_sha256=canonical_landing_payload_sha256(frame),
            row_count=int(len(frame)),
            recorded_at_utc=now_utc,
        )
        store.put(rec)
        return [rec]

    records: list[IdempotencyRecord] = []
    for rid in request_ids:
        subframe = frame.loc[frame["request_id"].astype(str).str.strip() == rid]
        rec = IdempotencyRecord(
            request_id=rid,
            payload_sha256=canonical_landing_payload_sha256(subframe),
            row_count=int(len(subframe)),
            recorded_at_utc=now_utc,
        )
        store.put(rec)
        records.append(rec)
    return records


def record_mapping_for_test(rows: Sequence[Mapping[str, object]]) -> str:
    """Helper for canonical hashing tests without pandas dataframe construction boilerplate."""
    import pandas as pd

    return canonical_landing_payload_sha256(pd.DataFrame(list(rows)))
