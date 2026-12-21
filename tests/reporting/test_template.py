"""Template preservation checks for docx and xlsx editing helpers."""

from copy import copy
from pathlib import Path

import pytest

from scripts.mentor_package.docx_build import replace_labeled, replace_plain, set_cell
from scripts.mentor_package.ledger import parse_coverage
from scripts.mentor_package.workbook import changelog_records, copy_row_style, set_wrap

ROOT = Path(__file__).resolve().parents[2]
REVISION = "c" * 40


def test_changelog_matches_by_id_not_position():
    rows = parse_coverage((ROOT / "docs/SYLLABUS_COVERAGE.md").read_text(encoding="utf-8"),
                          REVISION)
    shuffled = {row.id: f"OLD-{row.id}" for row in reversed(rows) if row.id != "W8-05"}
    records = changelog_records(rows, shuffled)
    assert len(records) == 57
    by_id = {record[0]: record for record in records}
    assert by_id["W8-05"][1] == "MISSING"
    assert by_id["W8-05"][2] == "NOT_RUN"
    assert by_id["W1-01"][1] == "OLD-W1-01"
    assert by_id["W1-01"][2] == "MET"


def test_openpyxl_row_style_and_wrap_preserved():
    openpyxl = pytest.importorskip("openpyxl")
    from openpyxl.styles import Alignment, Font, PatternFill

    workbook = openpyxl.Workbook()
    sheet = workbook.active
    sheet.title = "Sheet"
    sheet["A1"] = "header"
    sheet["A1"].font = Font(bold=True, color="FF112233", name="Aptos", size=10)
    sheet["A1"].fill = PatternFill("solid", fgColor="FFDDEEFF")
    sheet["A1"].alignment = Alignment(horizontal="center", vertical="center")
    sheet["A1"].border = openpyxl.styles.Border(bottom=openpyxl.styles.Side(style="thin"))
    sheet.column_dimensions["A"].width = 24
    sheet.merge_cells("C1:D1")
    sheet["C1"] = "=SUM(B1:B2)"
    sheet.row_dimensions[1].height = 30
    sheet.insert_rows(2, 1)
    copy_row_style(sheet, 1, 2, 4)
    assert sheet["A2"].font.name == "Aptos"
    assert sheet["A2"].font.bold is True
    assert str(sheet["A2"].font.color.rgb) == "FF112233"
    assert sheet["A2"].fill.fgColor.rgb == "FFDDEEFF"
    assert sheet["A2"].border.bottom.style == "thin"
    assert sheet.row_dimensions[2].height == 30
    assert sheet.merged_cells.ranges
    assert sheet.column_dimensions["A"].width == 24
    assert sheet["C1"].value == "=SUM(B1:B2)"
    sheet["A2"].alignment = copy(sheet["A2"].alignment)
    set_wrap(sheet["A2"])
    assert sheet["A2"].alignment.wrap_text is True
    assert sheet["A2"].alignment.horizontal == "center"


def test_docx_helpers_preserve_runs_and_styles():
    docx = pytest.importorskip("docx")

    document = docx.Document()
    heading = document.add_heading("old heading", level=1)
    replace_plain(heading, "new heading")
    assert heading.text == "new heading"
    assert heading.style.name == "Heading 1"

    paragraph = document.add_paragraph(style="List Paragraph")
    lead = paragraph.add_run("Old lead:")
    lead.bold = True
    lead.font.name = "Arial"
    body = paragraph.add_run(" old body")
    body.font.name = "Arial"
    replace_labeled(paragraph, "New lead:", "new body text")
    assert paragraph.runs[0].text == "New lead:"
    assert paragraph.runs[0].bold is True
    assert paragraph.runs[1].text == " new body text"
    assert paragraph.runs[1].font.name == "Arial"
    assert paragraph.style.name == "List Paragraph"

    table = document.add_table(rows=1, cols=1)
    cell = table.rows[0].cells[0]
    cell.paragraphs[0].add_run("old cell").bold = True
    set_cell(cell, "new cell")
    assert cell.text == "new cell"
    assert cell.paragraphs[0].runs[0].bold is True

    single = document.add_paragraph()
    replace_labeled(single, "Lead:", "body")
    assert single.text == "Lead: body"
