"""README, human-evidence register and manifest checks for the draft package."""

import json
from pathlib import Path

import pytest

from scripts.mentor_package.ledger import (
    COMPANION_URL,
    COURSE_IDS,
    milestone_rows,
    parse_coverage,
    serialise,
    with_goal,
)
from scripts.mentor_package.package import (
    assert_status_table_matches,
    extract_markdown_links,
    manifest_record,
    missing_relative_links,
    parse_status_table,
    render_evidence_index,
    render_human_register,
    render_status_table,
    summary_table_counts,
    validate_manifest_files,
)

ROOT = Path(__file__).resolve().parents[2]
REVISION = "b" * 40
REQUIREMENTS = [f"milestone-{index}" for index in range(1, 17)]


def all_rows():
    rows = parse_coverage((ROOT / "docs/SYLLABUS_COVERAGE.md").read_text(encoding="utf-8"),
                          REVISION)
    return [*with_goal(rows, REVISION), *milestone_rows(REQUIREMENTS, rows, REVISION)]


def test_status_table_roundtrip_and_mismatch_detection():
    rows = all_rows()
    table = render_status_table(rows)
    expected = summary_table_counts(rows)
    parsed = parse_status_table(table)
    assert parsed["TOTAL"]["total"] == 57
    assert parsed["TOTAL"]["statuses"] == expected["TOTAL"]
    assert parsed["MILESTONE"]["total"] == 12
    assert_status_table_matches(table, expected, "README")
    with pytest.raises(ValueError):
        assert_status_table_matches(table.replace("| **Tổng 57 ID** | 41 |", "| **Tổng 57 ID** | 40 |"),
                                    expected, "README")
    with pytest.raises(ValueError):
        parse_status_table(table.replace("| 41 |", "| x |", 1))


def test_readme_table_rejects_numeric_total_mismatch():
    rows = all_rows()
    table = render_status_table(rows)
    broken = table.replace("| 57 |", "| 56 |", 1)
    with pytest.raises(ValueError):
        parse_status_table(broken)


def test_human_register_covers_required_items():
    text = render_human_register()
    required = (
        "H-5", "W3-05", "Desktop refresh/DAX", "W8-01", "6,144 MiB", "H-7", "W7-08",
        "H-9", "11 alert", "H-11", "H-13", "H-14", *COURSE_IDS, "NOT_RUN", "H-17",
        "H-18", "GOAL-OBJ", "H-21", "H-20", "W6-05", "W7-07", "OUT_OF_SCOPE",
        COMPANION_URL, "DRAFT",
    )
    for token in required:
        assert token in text
    assert "không yêu cầu lại ảnh đã miễn" in text
    assert "không pre-write" in text


def test_manifest_validation_and_records():
    record = manifest_record("a/b.txt", "0" * 64, "docs/a.md", REVISION, "2026-12-21", "copy")
    validate_manifest_files([record])
    with pytest.raises(ValueError):
        validate_manifest_files([])
    with pytest.raises(ValueError):
        validate_manifest_files([record, record])
    with pytest.raises(ValueError):
        validate_manifest_files([{**record, "sha256": "xyz"}])
    missing = dict(record)
    del missing["transform"]
    with pytest.raises(ValueError):
        validate_manifest_files([missing])
    first = manifest_record("b.txt", "1" * 64, "docs/b.md", REVISION, "2026-12-21", "copy")
    with pytest.raises(ValueError):
        validate_manifest_files([first, record])


def test_link_helpers_and_evidence_index():
    text = "See [local](a.md#frag) and [web](https://example.org/x) and [folder](../dir)."
    assert extract_markdown_links(text) == ["a.md#frag", "https://example.org/x", "../dir"]
    tmp = Path(__file__).resolve().parent
    assert missing_relative_links(text, tmp, ROOT) == ["a.md#frag", "../dir"]
    index = render_evidence_index(
        [{"path": "04_TaiLieu/a.md", "source": "docs/a.md", "sha256": "0" * 64}],
        [{"path": "02_BangChung/x_REAL.png", "original": "x.png", "kind": "Chụp",
          "date": "2026-11-18", "sha256": "1" * 64}],
        REVISION[:7], "2026-12-14",
    )
    assert "docs/a.md" in index and "v1/02_BangChung/x.png" in index
    assert "04_TaiLieu/a.md" in index and "history_v1" in index
    assert json.dumps(serialise([all_rows()[0]]), ensure_ascii=False)
