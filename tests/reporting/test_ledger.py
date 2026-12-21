"""Ledger checks protect the report against stale totals and missing syllabus IDs."""

import json
from pathlib import Path

import pytest

from scripts.mentor_package.ledger import (
    COMPANION_URL,
    COURSE_IDS,
    EXPECTED,
    SUBSTITUTION_IDS,
    counts,
    grouped_counts,
    milestone_rows,
    parse_coverage,
    parse_coverage_summary,
    scope_summary,
    validate_rows,
    with_goal,
)
from scripts.mentor_package.package import missing_relative_links

ROOT = Path(__file__).resolve().parents[2]
REVISION = "a" * 40
SCHEMA = json.loads(
    (ROOT / "scripts/mentor_package/row_schema.json").read_text(encoding="utf-8")
)
REQUIREMENTS = [f"milestone-{index}" for index in range(1, 17)]


def coverage_text() -> str:
    return (ROOT / "docs/SYLLABUS_COVERAGE.md").read_text(encoding="utf-8")


def full_rows():
    rows = parse_coverage(coverage_text(), REVISION)
    return [*with_goal(rows, REVISION), *milestone_rows(REQUIREMENTS, rows, REVISION)]


def test_canonical_rows_and_summary():
    text = coverage_text()
    rows = parse_coverage(text, REVISION)
    assert {row.id for row in rows} == EXPECTED
    assert len(rows) == 57
    summary = counts(rows)
    assert summary == {
        "MET": 41,
        "PARTIAL": 5,
        "NOT_RUN": 6,
        "MENTOR_CONFIRMATION_PENDING": 3,
        "OUT_OF_SCOPE": 2,
    }
    assert sum(summary.values()) == 57
    assert parse_coverage_summary(text) == summary
    assert next(row for row in rows if row.id == "W8-05").status == "NOT_RUN"
    goal_rows = with_goal(rows, REVISION)
    assert goal_rows[-1].id == "GOAL-OBJ"
    assert goal_rows[-1].scope == "goal"
    assert goal_rows[-1].status == "PARTIAL"
    assert sum(counts(goal_rows).values()) == 57
    assert grouped_counts(goal_rows)["total"] == summary


def test_rejects_duplicate_missing_unknown_status_and_unpinned_revision():
    text = coverage_text()
    row = next(line for line in text.splitlines() if line.startswith("| W1-01 |"))
    for invalid in (text + "\n" + row, text.replace(row, ""),
                    text.replace("**MET** |", "**BAD** |", 1)):
        with pytest.raises(ValueError):
            parse_coverage(invalid, REVISION)
    with pytest.raises(ValueError):
        parse_coverage(text, "main")


def test_coverage_summary_mismatch_is_detected():
    text = coverage_text()
    rows = parse_coverage(text, REVISION)
    assert parse_coverage_summary(text.replace("| MET | 41 |", "| MET | 40 |")) != counts(rows)
    with pytest.raises(ValueError):
        parse_coverage_summary(text.replace("| PARTIAL | 5 |\n", ""))


def test_human_and_soak_dependent_rows_keep_pending_status():
    rows = parse_coverage(coverage_text(), REVISION)
    by_id = {row.id: row for row in rows}
    for ident in ("W7-02", "W7-06", "W7-08", "W8-01", "W3-05", "W9-04", "W9-07", "W3-07"):
        assert by_id[ident].remaining_gap.startswith("pending:")
        assert "24/12/2026" in by_id[ident].remaining_gap
    assert by_id["W7-02"].status == "PARTIAL"
    assert by_id["W7-06"].status == "PARTIAL"
    assert by_id["W8-01"].status == "PARTIAL"
    assert by_id["W3-05"].status == "PARTIAL"
    assert by_id["W9-04"].status == "PARTIAL"
    assert by_id["W7-08"].status == "MENTOR_CONFIRMATION_PENDING"
    assert by_id["W3-07"].status == "MENTOR_CONFIRMATION_PENDING"
    assert by_id["W9-07"].status == "MENTOR_CONFIRMATION_PENDING"
    for ident in COURSE_IDS:
        assert by_id[ident].status == "NOT_RUN"
        assert by_id[ident].human_override == "H-14"
        assert by_id[ident].remaining_gap.startswith("pending:")
    for ident in SUBSTITUTION_IDS:
        assert by_id[ident].status == "MET"
        assert by_id[ident].human_override == "H-21"
        assert by_id[ident].remaining_gap.startswith("pending:")
    assert by_id["W6-05"].status == "OUT_OF_SCOPE"
    assert by_id["W7-07"].status == "OUT_OF_SCOPE"
    assert by_id["W9-04"].human_override == "A7/M8"
    assert by_id["W3-05"].human_override == "H-5"
    assert by_id["W8-01"].human_override == "owner-laptop-receipt"


def test_scopes_and_validation():
    all_rows = full_rows()
    validate_rows(all_rows, SCHEMA)
    summary = scope_summary(all_rows)
    assert summary["syllabus"]["total"] == counts(all_rows)
    assert sum(summary["deliverable_checkpoint"].values()) == 12
    assert sum(summary["later_scope"].values()) == 4
    assert summary["later_scope"]["OUT_OF_SCOPE"] == 4
    later = [row for row in all_rows if row.scope == "later_scope"]
    assert len(later) == 4
    assert all(COMPANION_URL in row.evidence for row in later)
    with pytest.raises(ValueError):
        validate_rows(all_rows[:-1], SCHEMA)
    bad = dict(SCHEMA)
    bad["syllabus_count"] = 56
    with pytest.raises(ValueError):
        validate_rows(all_rows, bad)
    with pytest.raises(ValueError):
        milestone_rows(REQUIREMENTS[:-1], all_rows, REVISION)


def test_coverage_evidence_links_resolve_in_repo():
    text = coverage_text()
    assert "](" in text
    assert missing_relative_links(text, ROOT / "docs", ROOT) == []


def test_schema_matches_row_fields():
    assert SCHEMA["syllabus_count"] == 57
    assert set(SCHEMA["statuses"]) == set(counts(parse_coverage(coverage_text(), REVISION)))
