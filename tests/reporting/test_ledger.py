"""Ledger checks protect the report against stale totals and missing syllabus IDs."""

from pathlib import Path

import pytest

from scripts.mentor_package.ledger import EXPECTED, counts, parse_coverage, with_goal

ROOT = Path(__file__).resolve().parents[2]
REVISION = "a" * 40


def test_canonical_rows_and_summary():
    rows = parse_coverage((ROOT / "docs/SYLLABUS_COVERAGE.md").read_text(encoding="utf-8"), REVISION)
    assert {row.id for row in rows} == EXPECTED
    assert sum(counts(rows).values()) == 57
    assert next(row for row in rows if row.id == "W8-05").status == "NOT_RUN"
    assert with_goal(rows, REVISION)[-1].id == "GOAL-OBJ"
    assert sum(counts(with_goal(rows, REVISION)).values()) == 57


def test_rejects_duplicate_missing_unknown_status_and_unpinned_revision():
    text = (ROOT / "docs/SYLLABUS_COVERAGE.md").read_text(encoding="utf-8")
    row = next(line for line in text.splitlines() if line.startswith("| W1-01 |"))
    for invalid in (text + "\n" + row, text.replace(row, ""), text.replace("**MET** |", "**BAD** |", 1)):
        with pytest.raises(ValueError):
            parse_coverage(invalid, REVISION)
    with pytest.raises(ValueError):
        parse_coverage(text, "main")
