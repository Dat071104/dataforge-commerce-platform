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
    assert_no_absolute_local_paths,
    assert_no_bytecode,
    assert_status_table_matches,
    extract_markdown_links,
    find_absolute_local_paths,
    manifest_record,
    missing_relative_links,
    parse_status_table,
    render_evidence_index,
    render_human_register,
    render_status_table,
    sanitise_local_paths,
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
        assert_status_table_matches(table.replace("| **Tổng 57 ID** | 43 |", "| **Tổng 57 ID** | 42 |"),
                                    expected, "README")
    with pytest.raises(ValueError):
        parse_status_table(table.replace("| 43 |", "| x |", 1))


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


@pytest.mark.parametrize("path", [
    "03_Code_DataForge/src/dataforge/__pycache__/__init__.cpython-311.pyc",
    "03_Code_DataForge/src/dataforge/__pycache__/notes.txt",
    "03_Code_DataForge/src/dataforge/cdc_reference.pyc",
    "04_TaiLieu/__pycache__/x.py",
])
def test_manifest_validation_rejects_pycache_and_bytecode(path):
    record = manifest_record(path, "0" * 64, "generated", REVISION, "2026-12-21", "generated")
    with pytest.raises(ValueError):
        validate_manifest_files([record])


def test_bytecode_tree_guard_detects_pollution(tmp_path):
    clean = tmp_path / "clean"
    (clean / "src" / "pkg").mkdir(parents=True)
    (clean / "src" / "pkg" / "mod.py").write_text("VALUE = 1\n", encoding="utf-8")
    assert_no_bytecode(clean)
    polluted = tmp_path / "polluted"
    cache = polluted / "src" / "pkg" / "__pycache__"
    cache.mkdir(parents=True)
    (cache / "mod.cpython-311.pyc").write_bytes(b"\x00")
    with pytest.raises(ValueError):
        assert_no_bytecode(polluted)
    stray = tmp_path / "stray"
    stray.mkdir()
    (stray / "orphan.pyc").write_bytes(b"\x00")
    with pytest.raises(ValueError):
        assert_no_bytecode(stray)


def test_sanitise_local_paths_removes_drive_letters():
    samples = [
        r"Get-Content D:\DATA_ENGINEER\DataForge\docs\cloud\week6\output_reconciliation.json"
        r" | ConvertFrom-Json",
        r"Get-Content D:\DATA_ENGINEER\DataForge_D_Week7_Final\evidence"
        r"\c10-dev-post-a3-plan-20261117.log -Tail 8",
        r"Get-Content D:\DATA_ENGINEER\DataForge\docs\week8\evidence\t5_watermark.json; "
        r"Get-Content D:\DATA_ENGINEER\DataForge\docs\week8\evidence\gold_progress.json",
        r"D:\DATA_ENGINEER\_tmp\w8_submit\ruff_final.log; pytest_final2.log; dbt_parse.log",
        r"D:\DATA_ENGINEER\_tmp\w9_submit\*.log (ngoài folder nộp)",
        r"C:\Users\someone\secret.txt",
    ]
    cleaned = [sanitise_local_paths(sample) for sample in samples]
    assert cleaned[0] == (
        "Get-Content <REPO_ROOT>/docs/cloud/week6/output_reconciliation.json | ConvertFrom-Json"
    )
    assert cleaned[1] == (
        "Get-Content <LOCAL_WORKDIR>/DataForge_D_Week7_Final/evidence/"
        "c10-dev-post-a3-plan-20261117.log -Tail 8"
    )
    assert "<REPO_ROOT>/docs/week8/evidence/t5_watermark.json" in cleaned[2]
    assert "<REPO_ROOT>/docs/week8/evidence/gold_progress.json" in cleaned[2]
    assert cleaned[3] == (
        "<LOCAL_WORKDIR>/_tmp/w8_submit/ruff_final.log; pytest_final2.log; dbt_parse.log"
    )
    assert cleaned[4] == "<LOCAL_WORKDIR>/_tmp/w9_submit/*.log (ngoài folder nộp)"
    assert cleaned[5] == "<LOCAL_PATH>/Users/someone/secret.txt"
    for value in cleaned:
        assert not find_absolute_local_paths(value)
    assert_no_absolute_local_paths(cleaned, "test")
    with pytest.raises(ValueError):
        assert_no_absolute_local_paths([samples[0]], "test")
    url = "https://github.com/Dat071104/dataforge-commerce-platform/actions?query=branch%3Amain"
    assert sanitise_local_paths(url) == url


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
