"""Regression guards for packaged-tree bytecode, sheet 02 header and sheet 09 paths."""

import pytest

from scripts.mentor_package.build import run_offline_entrypoint
from scripts.mentor_package.package import assert_no_bytecode
from scripts.mentor_package.workbook import (
    SHEET_02,
    SHEET_09,
    sanitise_catalog_references,
    sheet02_header_text,
    stamp_sheet02_header,
)

REVISION = "51293ee02dbbc302a58ff989abd3d966ca31710c"


def test_offline_smoke_leaves_no_pycache_or_pyc(tmp_path, monkeypatch):
    monkeypatch.delenv("PYTHONDONTWRITEBYTECODE", raising=False)
    code = tmp_path / "03_Code_DataForge"
    package = code / "src" / "demo"
    package.mkdir(parents=True)
    (package / "__init__.py").write_text("", encoding="utf-8")
    (package / "mod.py").write_text("VALUE = 42\n", encoding="utf-8")
    result = run_offline_entrypoint(code, "import demo.mod; print(demo.mod.VALUE)")
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == "42"
    assert not list(code.rglob("__pycache__"))
    assert not list(code.rglob("*.pyc"))
    assert not list(code.rglob("*.pyo"))
    assert_no_bytecode(code)


def test_sheet02_header_carries_pinned_short_sha():
    openpyxl = pytest.importorskip("openpyxl")
    workbook = openpyxl.Workbook()
    sheet = workbook.active
    sheet.title = SHEET_02
    sheet["H1"] = "Tóm tắt evidence (nguồn SYLLABUS_COVERAGE @21a0bef)"
    stamped = stamp_sheet02_header(sheet, REVISION[:7])
    assert stamped == sheet02_header_text("51293ee")
    assert sheet["H1"].value == "Tóm tắt evidence (nguồn SYLLABUS_COVERAGE @51293ee)"
    assert "@51293ee" in sheet["H1"].value
    assert "@21a0bef" not in sheet["H1"].value


def test_sheet09_references_have_no_absolute_local_paths():
    openpyxl = pytest.importorskip("openpyxl")
    workbook = openpyxl.Workbook()
    sheet = workbook.active
    sheet.title = SHEET_09
    sheet.append(["STT", "Tên file", "Nội dung", "Milestone", "Loại ảnh", "Nguồn"])
    sheet.append([1, "a.png", "x", "W1", "Chụp", "https://example.org/run"])
    sheet.append([2, "b.png", "x", "W6", "Chụp",
                  r"Get-Content D:\DATA_ENGINEER\DataForge\docs\cloud\week6\out.json"])
    sheet.append([3, "c.png", "x", "W9", "Chụp",
                  r"D:\DATA_ENGINEER\_tmp\w9_submit\*.log (ngoài folder nộp)"])
    changed = sanitise_catalog_references(sheet)
    assert changed == 2
    assert sheet.cell(2, 6).value == "https://example.org/run"
    assert sheet.cell(3, 6).value == "Get-Content <REPO_ROOT>/docs/cloud/week6/out.json"
    assert sheet.cell(4, 6).value == "<LOCAL_WORKDIR>/_tmp/w9_submit/*.log (ngoài folder nộp)"
    for row in range(2, sheet.max_row + 1):
        value = str(sheet.cell(row, 6).value or "")
        assert "D:\\" not in value and "C:\\" not in value
