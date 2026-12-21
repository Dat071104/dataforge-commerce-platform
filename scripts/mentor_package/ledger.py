"""Parse a frozen syllabus matrix into a validated, separately scoped ledger."""

from __future__ import annotations

import re
from collections import Counter
from dataclasses import asdict, dataclass, fields

EXPECTED = frozenset(
    f"W{week}-{number:02d}"
    for week, maximum in enumerate((6, 6, 8, 7, 5, 5, 8, 5, 7), start=1)
    for number in range(1, maximum + 1)
)
STATUSES = frozenset({"MET", "PARTIAL", "NOT_RUN", "MENTOR_CONFIRMATION_PENDING", "OUT_OF_SCOPE"})
STAT_ORDER = ("MET", "PARTIAL", "NOT_RUN", "MENTOR_CONFIRMATION_PENDING", "OUT_OF_SCOPE")
SCOPES = ("syllabus", "goal", "deliverable", "checkpoint", "later_scope")
COMPANION_URL = "https://github.com/Dat071104/Meterproof"
DRAFT_DATE = "2026-12-21"
PLANNED_FINAL_DATE = "24/12/2026"

COURSE_IDS = ("W1-06", "W2-06", "W3-08", "W4-07", "W5-05", "W8-05")
SUBSTITUTION_IDS = ("W4-01", "W4-02", "W4-03", "W4-04", "W4-06", "W5-01")

OVERRIDES = {
    "W3-05": (
        "pending: giữ waiver ảnh đã thống nhất và bằng chứng SQL/schema thay thế; "
        f"Desktop refresh/DAX chưa kiểm chứng ({PLANNED_FINAL_DATE})"
    ),
    "W3-07": f"pending: bài SQL 60 phút có chấm điểm và review checkpoint GĐ1 (H-13) ({PLANNED_FINAL_DATE})",
    "W7-02": f"pending: receipt drill và tìm 11 alert lịch sử (H-9) ({PLANNED_FINAL_DATE})",
    "W7-06": f"pending: báo cáo soak 14 ngày và drill sau M8.3 ({PLANNED_FINAL_DATE})",
    "W7-08": f"pending: demo trực tiếp và xác nhận mentor (H-7) ({PLANNED_FINAL_DATE})",
    "W8-01": f"pending: receipt laptop của chủ sở hữu với preflight 6,144 MiB ({PLANNED_FINAL_DATE})",
    "W9-04": (
        "pending: quan sát expiry đúng đối tượng lịch sử và bảng/partition có ngày; "
        f"chưa suy diễn từ ngày trôi qua ({PLANNED_FINAL_DATE})"
    ),
    "W9-07": f"pending: mentor review RFC-001 (H-17) ({PLANNED_FINAL_DATE})",
    "W6-05": "Ngoài phạm vi DataForge (F13); không tính hoàn thành.",
    "W7-07": "Ngoài phạm vi DataForge (F13); không tính hoàn thành.",
}
for _identifier in COURSE_IDS:
    OVERRIDES[_identifier] = (
        f"pending: xác nhận hoàn thành khóa học kèm bằng chứng cho {_identifier} (H-14) "
        f"({PLANNED_FINAL_DATE})"
    )
for _identifier in SUBSTITUTION_IDS:
    OVERRIDES[_identifier] = (
        "pending: xác nhận bằng văn bản về GCP, dữ liệu synthetic và change-seq (H-21) "
        f"({PLANNED_FINAL_DATE})"
    )

HUMAN_TAGS = {
    "W3-05": "H-5",
    "W3-07": "H-13",
    "W7-02": "H-9",
    "W7-06": "M8.3",
    "W7-08": "H-7",
    "W8-01": "owner-laptop-receipt",
    "W9-04": "A7/M8",
    "W9-07": "H-17",
    "W6-05": "F13-scope",
    "W7-07": "F13-scope",
}
for _identifier in COURSE_IDS:
    HUMAN_TAGS[_identifier] = "H-14"
for _identifier in SUBSTITUTION_IDS:
    HUMAN_TAGS[_identifier] = "H-21"

GAPS = {
    "MET": "—",
    "PARTIAL": "pending: xem giới hạn trong bằng chứng được trích dẫn và bổ sung phần còn thiếu.",
    "NOT_RUN": "pending: xác nhận của chủ sở hữu kèm bằng chứng hoàn thành.",
    "MENTOR_CONFIRMATION_PENDING": "pending: xác nhận hoặc review của mentor.",
    "OUT_OF_SCOPE": "Ngoài phạm vi DataForge; không khẳng định hoàn thành.",
}

MILESTONE_LINKS = (
    "W1-05", "W2-05", "W3-06", "W3-07", "W4-06", "W5-04",
    "W6-01", "W7-06", "W7-08", "W8-01", "W9-06", "W9-07",
)
CHECKPOINT_POSITIONS = frozenset({4, 9, 12})


@dataclass(frozen=True)
class Row:
    id: str
    scope: str
    requirement: str
    status: str
    evidence: str
    remaining_gap: str
    source_revision: str
    human_override: str = ""


def parse_coverage(text: str, revision: str) -> list[Row]:
    if not re.fullmatch(r"[0-9a-f]{40}", revision):
        raise ValueError("source revision must be a full immutable Git SHA")
    result = []
    for line in text.splitlines():
        match = re.match(r"^\| (W[1-9]-\d{2}) \| (.*?) \| (.*?) \| \*\*([A-Z_]+)\*\* \|$", line)
        if not match:
            continue
        ident, requirement, evidence, status = match.groups()
        if status not in STATUSES:
            raise ValueError(f"unknown status {status} for {ident}")
        result.append(
            Row(
                ident,
                "syllabus",
                requirement,
                status,
                evidence,
                OVERRIDES.get(ident, GAPS[status]),
                revision,
                HUMAN_TAGS.get(ident, ""),
            )
        )
    ids = [row.id for row in result]
    if len(ids) != len(EXPECTED) or set(ids) != EXPECTED or len(ids) != len(set(ids)):
        raise ValueError("syllabus IDs do not match the expected 57 unique rows")
    return result


def parse_coverage_summary(text: str) -> dict[str, int]:
    """Read the computed summary table in the pinned coverage document."""
    found: dict[str, int] = {}
    pattern = re.compile(r"^\| (?:\*\*)?([A-Z_]+)(?:\*\*)? \| (?:\*\*)?(\d+)(?:\*\*)? \|$")
    for line in text.splitlines():
        match = pattern.match(line)
        if match and match.group(1) in STATUSES:
            status, value = match.groups()
            if status in found:
                raise ValueError(f"duplicate coverage summary row: {status}")
            found[status] = int(value)
    if set(found) != STATUSES:
        raise ValueError("coverage summary table does not contain all statuses")
    return found


def counts(rows: list[Row]) -> dict[str, int]:
    values = Counter(row.status for row in rows if row.scope == "syllabus")
    return {key: values[key] for key in STAT_ORDER}


def scope_counts(groups: list[Row]) -> dict[str, Counter[str]]:
    """Count statuses by scope bucket used by the report summary tables."""
    buckets = {"W1–W7": Counter(), "W8": Counter(), "W9": Counter(), "total": Counter()}
    for row in groups:
        if row.scope != "syllabus":
            continue
        week = int(row.id[1])
        buckets["W1–W7" if week <= 7 else f"W{week}"][row.status] += 1
        buckets["total"][row.status] += 1
    return buckets


def grouped_counts(rows: list[Row]) -> dict[str, dict[str, int]]:
    buckets = scope_counts(rows)
    order = ("W1–W7", "W8", "W9", "total")
    return {name: {key: buckets[name][key] for key in STAT_ORDER} for name in order}


def scope_summary(all_rows: list[Row]) -> dict[str, dict[str, int]]:
    """Counts for syllabus buckets, deliverables/checkpoints and later scopes."""
    buckets = scope_counts(all_rows)
    order = ("W1–W7", "W8", "W9", "total")
    syllabus = {name: {key: buckets[name][key] for key in STAT_ORDER} for name in order}
    deliverable_rows = [row for row in all_rows if row.scope in {"deliverable", "checkpoint"}]
    later_rows = [row for row in all_rows if row.scope == "later_scope"]
    deliverable = Counter(row.status for row in deliverable_rows)
    later = Counter(row.status for row in later_rows)
    return {
        "syllabus": syllabus,
        "deliverable_checkpoint": {key: deliverable[key] for key in STAT_ORDER},
        "later_scope": {key: later[key] for key in STAT_ORDER},
    }


def serialise(rows: list[Row]) -> list[dict[str, str]]:
    return [asdict(row) for row in rows]


def with_goal(rows: list[Row], revision: str) -> list[Row]:
    goal = Row(
        "GOAL-OBJ",
        "goal",
        "Core data engineering objectives and domain acceptance",
        "PARTIAL",
        "Commerce synthetic implemented; HR domain not implemented and mentor acceptance pending.",
        "pending: quyết định domain HR hoặc chấp nhận phạm vi commerce (H-18)",
        revision,
        "H-18",
    )
    return [*rows, goal]


def milestone_rows(requirements: list[str], syllabus: list[Row], revision: str) -> list[Row]:
    if len(requirements) != 16:
        raise ValueError("unexpected milestone template")
    by_id = {row.id: row for row in syllabus}
    result = []
    for index, requirement in enumerate(requirements, start=1):
        if index <= len(MILESTONE_LINKS):
            linked = by_id[MILESTONE_LINKS[index - 1]]
            scope = "checkpoint" if index in CHECKPOINT_POSITIONS else "deliverable"
            result.append(
                Row(
                    f"{scope.upper()}-{index:02d}",
                    scope,
                    requirement,
                    linked.status,
                    f"Bằng chứng liên quan {linked.id}: {linked.evidence}",
                    linked.remaining_gap,
                    revision,
                    linked.human_override,
                )
            )
        else:
            result.append(
                Row(
                    f"LATER-{index:02d}",
                    "later_scope",
                    requirement,
                    "OUT_OF_SCOPE",
                    f"Ngoài phạm vi DataForge; companion Meterproof chịu trách nhiệm ({COMPANION_URL}).",
                    "Chỉ nêu trạng thái companion có bằng chứng; không tính hoàn thành tại DataForge.",
                    revision,
                    "companion-scope",
                )
            )
    return result


def validate_rows(rows: list[Row], schema: dict) -> None:
    required = list(schema["required"])
    expected_fields = [item.name for item in fields(Row)]
    if set(required) != set(expected_fields):
        raise ValueError("row schema fields do not match Row")
    if not rows:
        raise ValueError("empty ledger")
    if set(schema["statuses"]) != STATUSES:
        raise ValueError("row schema statuses do not match")
    if set(schema["scopes"]) != set(SCOPES):
        raise ValueError("row schema scopes do not match")
    syllabus = [row for row in rows if row.scope == "syllabus"]
    if len(syllabus) != int(schema["syllabus_count"]):
        raise ValueError("syllabus count does not match schema")
    if len([row for row in rows if row.scope == "goal"]) != int(schema["goal_rows"]):
        raise ValueError("goal row count does not match schema")
    milestones = [row for row in rows if row.scope in {"deliverable", "checkpoint"}]
    if len(milestones) != int(schema["deliverable_checkpoint_count"]):
        raise ValueError("deliverable/checkpoint count does not match schema")
    if len([row for row in rows if row.scope == "later_scope"]) != int(schema["later_scope_count"]):
        raise ValueError("later scope count does not match schema")
    for row in rows:
        if row.status not in STATUSES or row.scope not in SCOPES:
            raise ValueError(f"invalid row: {row.id}")
        if not re.fullmatch(r"[0-9a-f]{40}", row.source_revision):
            raise ValueError(f"unpinned row revision: {row.id}")
        if row.scope == "syllabus" and row.status != "MET" and not row.remaining_gap:
            raise ValueError(f"missing remaining gap: {row.id}")
