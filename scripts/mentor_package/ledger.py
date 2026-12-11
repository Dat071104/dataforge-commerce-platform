"""Parse a frozen syllabus matrix into a validated, separately scoped ledger."""

from __future__ import annotations

import re
from collections import Counter
from dataclasses import asdict, dataclass

EXPECTED = frozenset(
    f"W{week}-{number:02d}"
    for week, maximum in enumerate((6, 6, 8, 7, 5, 5, 8, 5, 7), start=1)
    for number in range(1, maximum + 1)
)
STATUSES = frozenset({"MET", "PARTIAL", "NOT_RUN", "MENTOR_CONFIRMATION_PENDING", "OUT_OF_SCOPE"})
GAPS = {
    "MET": "—",
    "PARTIAL": "Pending: review the limitation in the cited evidence and complete any missing proof.",
    "NOT_RUN": "Pending: owner confirmation of the specified course or completion evidence.",
    "MENTOR_CONFIRMATION_PENDING": "Pending: documented mentor checkpoint or review.",
    "OUT_OF_SCOPE": "Outside the current DataForge scope; no completion claimed.",
}
OVERRIDES = {
    "W3-05": "Screenshot waiver retained; Desktop refresh and DAX execution unverified.",
    "W7-02": "Pending: planned drill receipts and historical alert search (H-9).",
    "W7-06": "Pending: final sustained-run report after the soak (M8.3).",
    "W7-08": "Pending: live demonstration and mentor acknowledgement (H-7).",
    "W8-01": "Pending: owner laptop receipt with 6,144 MiB preflight.",
    "W9-04": "Pending: dated exact-object historical-window and table/partition expiry observations.",
    "W9-07": "Pending: mentor RFC review (H-17).",
}
for _identifier in ("W4-01", "W4-02", "W4-03", "W4-04", "W4-06", "W5-01"):
    OVERRIDES[_identifier] = "Pending H-21: written confirmation of GCP, synthetic data and change-seq substitution."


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
        result.append(Row(ident, "syllabus", requirement, status, evidence,
                          OVERRIDES.get(ident, GAPS[status]), revision))
    ids = [row.id for row in result]
    if len(ids) != len(EXPECTED) or set(ids) != EXPECTED or len(ids) != len(set(ids)):
        raise ValueError("syllabus IDs do not match the expected 57 unique rows")
    return result


def counts(rows: list[Row]) -> dict[str, int]:
    values = Counter(row.status for row in rows if row.scope == "syllabus")
    return {key: values[key] for key in sorted(STATUSES)}


def serialise(rows: list[Row]) -> list[dict[str, str]]:
    return [asdict(row) for row in rows]


def with_goal(rows: list[Row], revision: str) -> list[Row]:
    goal = Row("GOAL-OBJ", "goal", "Core data engineering objectives and domain acceptance",
               "PARTIAL", "Commerce synthetic implemented; HR domain not implemented.",
               "Pending H-18: mentor domain decision; AI scope is the companion.", revision)
    return [*rows, goal]
