"""Edit the supplied v1 workbook with openpyxl; v1 itself is never modified."""

from __future__ import annotations

from collections import Counter
from copy import copy
from datetime import date
from pathlib import Path

from scripts.mentor_package.ledger import (
    EXPECTED,
    STAT_ORDER,
    STATUSES,
    Row,
    scope_summary,
)
from scripts.mentor_package.package import assert_no_absolute_local_paths, sanitise_local_paths

SHEET_02 = "02_Syllabus_vs_ThucHien"
SHEET_00 = "00_TongQuan"
SHEET_01 = "01_Milestone_BaoCao_Mentor"
SHEET_09 = "09_DanhMuc_Anh"
SHEET_11 = "11_Changelog_v1_v2"
EXPECTED_SHEETS = [
    "00_TongQuan", "01_Milestone_BaoCao_Mentor", "02_Syllabus_vs_ThucHien",
    "03_ThayDoi_DuLieu", "04_Azure_vs_GCP", "05_VuotSyllabus", "06_CICD_Evidence",
    "07_Gap_Impact_KeHoach", "08_ChiPhi_Cloud", "09_DanhMuc_Anh", "10_HuongDan_ChayLai",
]
HISTORICAL_SHEETS = [
    "03_ThayDoi_DuLieu", "04_Azure_vs_GCP", "05_VuotSyllabus",
    "06_CICD_Evidence", "07_Gap_Impact_KeHoach", "08_ChiPhi_Cloud", "10_HuongDan_ChayLai",
]
STALE_V1_SHORT = "21a0bef"
SHEET_02_HEADER_PREFIX = "Tóm tắt evidence (nguồn SYLLABUS_COVERAGE @"


def sheet02_header_text(input_short: str) -> str:
    return f"{SHEET_02_HEADER_PREFIX}{input_short})"


def stamp_sheet02_header(sheet, input_short: str) -> str:
    """Rewrite inherited v1 header H1 so the evidence column names the pinned input SHA."""
    value = sheet02_header_text(input_short)
    sheet["H1"] = value
    return value


def sanitise_catalog_references(sheet) -> int:
    """Relativise local machine paths in sheet 09 column F; returns the number changed."""
    changed = 0
    for row_index in range(2, sheet.max_row + 1):
        cell = sheet.cell(row_index, 6)
        if cell.value is None:
            continue
        text = str(cell.value)
        cleaned = sanitise_local_paths(text)
        if cleaned != text:
            cell.value = cleaned
            changed += 1
    references = [
        str(sheet.cell(row_index, 6).value or "") for row_index in range(2, sheet.max_row + 1)
    ]
    assert_no_absolute_local_paths(references, "sheet 09 column F")
    return changed


def changelog_records(rows: list[Row], old_statuses: dict[str, str]) -> list[list[str]]:
    """Match v1 and v2 rows strictly by ID, never by position."""
    syllabus = {row.id: row for row in rows if row.scope == "syllabus"}
    ordered = [
        f"W{week}-{number:02d}"
        for week, maximum in enumerate((6, 6, 8, 7, 5, 5, 8, 5, 7), start=1)
        for number in range(1, maximum + 1)
    ]
    if set(syllabus) != set(ordered):
        raise ValueError("changelog requires the 57 syllabus rows")
    return [
        [
            ident,
            old_statuses.get(ident, "MISSING"),
            syllabus[ident].status,
            syllabus[ident].evidence,
            syllabus[ident].remaining_gap,
        ]
        for ident in ordered
    ]


def read_milestone_requirements(v1_xlsx: Path) -> list[str]:
    from openpyxl import load_workbook

    workbook = load_workbook(v1_xlsx, data_only=True, read_only=True)
    sheet = workbook[SHEET_01]
    requirements = []
    for row in sheet.iter_rows(min_row=2, max_row=17, values_only=True):
        requirements.append(str(row[4] or row[2] or ""))
    if len(requirements) != 16 or any(not item for item in requirements):
        raise ValueError("unexpected milestone template")
    return requirements


def read_template_metadata(v1_xlsx: Path) -> dict[str, object]:
    from openpyxl import load_workbook

    workbook = load_workbook(v1_xlsx, data_only=False, read_only=True)
    if workbook.sheetnames != EXPECTED_SHEETS:
        raise ValueError("v1 workbook sheet list changed")
    old_statuses: dict[str, str] = {}
    sheet = workbook[SHEET_02]
    goal_row = list(sheet.iter_rows(min_row=2, max_row=2, values_only=True))[0]
    if goal_row[0] != "GOAL-OBJ":
        raise ValueError("v1 goal row missing")
    for row in sheet.iter_rows(min_row=3, values_only=True):
        if row[0]:
            old_statuses[str(row[0])] = str(row[6] or "")
    if set(old_statuses) != EXPECTED - {"W8-05"}:
        raise ValueError("v1 syllabus row list changed")
    return {"sheetnames": list(workbook.sheetnames), "old_statuses": old_statuses,
            "goal_status": str(goal_row[6] or "")}


def copy_row_style(sheet, source_row: int, target_row: int, max_col: int) -> None:
    for col in range(1, max_col + 1):
        source = sheet.cell(source_row, col)
        target = sheet.cell(target_row, col)
        target._style = copy(source._style)
    source_dim = sheet.row_dimensions[source_row]
    target_dim = sheet.row_dimensions[target_row]
    target_dim.height = source_dim.height
    target_dim.hidden = source_dim.hidden


def set_wrap(cell) -> None:
    alignment = copy(cell.alignment)
    alignment.wrap_text = True
    cell.alignment = alignment


def insert_milestone_row(sheet, row_index: int, source_row: int, max_col: int) -> None:
    sheet.insert_rows(row_index, 1)
    copy_row_style(sheet, source_row, row_index, max_col)
    for col in range(1, max_col + 1):
        sheet.cell(row_index, col).value = sheet.cell(source_row, col).value


def edit_workbook(v1_xlsx: Path, output_xlsx: Path, all_rows: list[Row],
                  images: list[dict[str, str]], input_sha: str, generator_sha: str,
                  draft_iso: str) -> dict[str, object]:
    from openpyxl import load_workbook

    metadata = read_template_metadata(v1_xlsx)
    old_statuses: dict[str, str] = metadata["old_statuses"]  # type: ignore[assignment]
    summary = scope_summary(all_rows)
    syllabus_rows = {row.id: row for row in all_rows if row.scope == "syllabus"}
    goal = next(row for row in all_rows if row.scope == "goal")
    milestones = [row for row in all_rows if row.scope in {"deliverable", "checkpoint"}]
    later = [row for row in all_rows if row.scope == "later_scope"]
    short = input_sha[:7]
    workbook = load_workbook(v1_xlsx)

    overview = workbook[SHEET_00]
    overview["A1"] = "BẢN NHÁP (DRAFT) — BÁO CÁO TIẾN ĐỘ TỔNG HỢP W1–W9 — DATAFORGE"
    overview["A2"] = (
        f"Bản nháp v2 • Nguồn code: {short} • Trạng thái từ docs/SYLLABUS_COVERAGE.md "
        f"@{short} • Chưa gửi mentor"
    )
    overview["B3"] = "Đạt"
    overview["E3"] = "Tuần 1–9 (bản nháp v2)"
    overview["H3"] = date.fromisoformat(draft_iso)
    overview["B4"] = "Dat071104/dataforge-commerce-platform"
    overview["D4"] = "Nguồn code (SHA input)"
    overview["E4"] = input_sha
    overview["G4"] = "Trạng thái gói"
    overview["H4"] = "DRAFT — chưa gửi mentor"
    overview["B5"] = "Bằng chứng CI lịch sử trong sheet 06"
    overview["D5"] = "Gói v1"
    overview["E5"] = "21a0bef (23/11/2026) — chỉ lịch sử"
    overview["G5"] = "Generator SHA"
    overview["H5"] = generator_sha
    overview["A7"] = (
        "ĐẾM STATUS — 57 SYLLABUS IDs (không gồm GOAL-OBJ; tính từ sheet 02)"
    )
    overview["E7"] = (
        "ĐẾM DELIVERABLES — 12 deliverable/checkpoint (sheet 01; W10–W12 OUT_OF_SCOPE riêng)"
    )
    for offset, status in enumerate(STAT_ORDER):
        row_number = 8 + offset
        overview.cell(row_number, 1).value = status
        overview.cell(row_number, 2).value = summary["syllabus"]["total"][status]
        overview.cell(row_number, 3).value = f"57 syllabus ID; {status}"
        overview.cell(row_number, 5).value = status
        overview.cell(row_number, 6).value = summary["deliverable_checkpoint"][status]
        overview.cell(row_number, 7).value = "deliverable/checkpoint"
    overview["A13"] = "PLANNED (không dùng trong v2)"
    overview["B13"] = 0
    overview["C13"] = "Từ vựng trạng thái v2 không có PLANNED"
    overview["E13"] = "PLANNED (không dùng trong v2)"
    overview["F13"] = 0
    overview["G13"] = "không dùng trong v2"
    overview["A14"] = "TỔNG 57 ID"
    overview["B14"] = sum(summary["syllabus"]["total"].values())
    overview["C14"] = "Đủ 57 ID (không gồm GOAL-OBJ)"
    overview["E14"] = "TỔNG 12"
    overview["F14"] = sum(summary["deliverable_checkpoint"].values())
    overview["G14"] = "W10–W12/Capstone là OUT_OF_SCOPE riêng (4 hàng sheet 01)"
    w1_w7 = summary["syllabus"]["W1–W7"]
    w8 = summary["syllabus"]["W8"]
    w9 = summary["syllabus"]["W9"]
    overview["A15"] = "Tóm tắt theo khối (từ sheet 02)"
    overview["B15"] = (
        "W1–W7: " + " · ".join(f"{key[:3]} {w1_w7[key]}" for key in STAT_ORDER)
        + " | W8: " + " · ".join(f"{key[:3]} {w8[key]}" for key in STAT_ORDER)
        + " | W9: " + " · ".join(f"{key[:3]} {w9[key]}" for key in STAT_ORDER)
    )
    highlights = [
        (
            "A17",
            "ĐIỂM NỔI BẬT (nguồn @" + short + "; lịch sử ghi rõ ngày/revision)",
        ),
        (
            "A18",
            "• Nguồn code: main " + short + " (14/12/2026), gồm các thay đổi đã merge; gói v1 "
            "(21a0bef, 23/11/2026) chỉ được giữ làm lịch sử.",
        ),
        (
            "A19",
            "• 57 syllabus ID: "
            + " · ".join(f"{summary['syllabus']['total'][key]} {key}" for key in STAT_ORDER)
            + "; W8-05 thêm mới (NOT_RUN). GOAL-OBJ PARTIAL đếm riêng.",
        ),
        (
            "A20",
            "• Deliverable/checkpoint: 12 hàng đếm riêng theo sheet 01; W10–W12/Capstone "
            "OUT_OF_SCOPE trong DataForge, trách nhiệm companion Meterproof.",
        ),
        (
            "A21",
            "• Soak 14 ngày, drill, unit cost cuối và xác nhận mentor chưa nghiệm thu; các hàng "
            "phụ thuộc soak/người giữ trạng thái hiện tại kèm pending.",
        ),
        (
            "A22",
            "• W3-05 MET: H-5 Desktop refresh/DAX kiểm chứng 24/24 control (All + HCM RLS) "
            "cùng 5 ảnh thật. W8-01 chờ receipt laptop preflight 6,144 MiB.",
        ),
        (
            "A23",
            "• W9-04 vẫn PARTIAL: chưa quan sát expiry từng đối tượng; W6-05/W7-07 OUT_OF_SCOPE; "
            "khóa học NOT_RUN (H-14).",
        ),
        ("A25", "RỦI RO CHÍNH VÀ HƯỚNG ĐỌC"),
        (
            "A26",
            "• Bản nháp: không gửi mentor trước khi có phê duyệt H-20 và gói cuối sau M8.3. "
            "Ảnh/receipt v1 là lịch sử 21a0bef.",
        ),
        (
            "A27",
            "• H-18/GOAL-OBJ: chờ quyết định domain HR hoặc chấp nhận phạm vi commerce; "
            "không tự suy diễn.",
        ),
        (
            "A28",
            "• H-21: xác nhận bằng văn bản GCP/synthetic/change-seq còn chờ; mapping không "
            "khẳng định tương đương 1-1.",
        ),
        (
            "A29",
            "• H-11 review ADR, H-17 review RFC, H-13 SQL test có chấm điểm, H-9 drill receipts "
            "+ tìm 11 alert lịch sử còn chờ.",
        ),
        (
            "A30",
            "• Đọc 00_README.md → báo cáo PDF/DOCX → Excel sheet 00/01/02/11 → "
            "03_Code_DataForge/RUN.md → 04_TaiLieu → HUMAN_EVIDENCE_PENDING.md.",
        ),
    ]
    for coordinate, value in highlights:
        overview[coordinate] = value

    milestone_sheet = workbook[SHEET_01]
    linked_ids = (
        "W1-05", "W2-05", "W3-06", "W3-07", "W4-06", "W5-04",
        "W6-01", "W7-06", "W7-08", "W8-01", "W9-06", "W9-07",
    )
    for index, row in enumerate(milestones, start=1):
        sheet_row = index + 1
        linked = syllabus_rows[linked_ids[index - 1]]
        milestone_sheet.cell(sheet_row, 6).value = (
            f"Bằng chứng tại {short} (xem sheet 02 {linked.id}): {linked.evidence}"
        )
        milestone_sheet.cell(sheet_row, 7).value = linked.status
        mentor_note = "Không"
        if linked.status == "MENTOR_CONFIRMATION_PENDING":
            mentor_note = "Có — mentor cần xác nhận"
        elif linked.status == "PARTIAL":
            mentor_note = "Có thể — còn giới hạn ghi trong gap"
        milestone_sheet.cell(sheet_row, 8).value = mentor_note
        milestone_sheet.cell(sheet_row, 12).value = f"Xem sheet 02 {linked.id} @{short}"
        milestone_sheet.cell(sheet_row, 16).value = linked.remaining_gap
        milestone_sheet.cell(sheet_row, 17).value = (
            f"v2: trạng thái lấy từ sheet 02 {linked.id} @{short}; các cột lịch sử khác giữ từ v1."
        )
        for col in (6, 16, 17):
            set_wrap(milestone_sheet.cell(sheet_row, col))
        milestone_sheet.row_dimensions[sheet_row].height = None
        if row.scope not in {"deliverable", "checkpoint"}:
            raise ValueError("unexpected milestone ordering")
    for offset, row in enumerate(later, start=1):
        sheet_row = 13 + offset
        milestone_sheet.cell(sheet_row, 6).value = (
            "Ngoài phạm vi DataForge; companion Meterproof chịu trách nhiệm W10–W12/Capstone."
        )
        milestone_sheet.cell(sheet_row, 7).value = "OUT_OF_SCOPE"
        milestone_sheet.cell(sheet_row, 8).value = "Không — ngoài phạm vi DataForge"
        milestone_sheet.cell(sheet_row, 12).value = "—"
        milestone_sheet.cell(sheet_row, 13).value = "—"
        milestone_sheet.cell(sheet_row, 14).value = "—"
        milestone_sheet.cell(sheet_row, 16).value = (
            "Chỉ nêu trạng thái companion có bằng chứng; không tính hoàn thành ở DataForge."
        )
        milestone_sheet.cell(sheet_row, 17).value = "v2: OUT_OF_SCOPE trong DataForge."
        for col in (6, 16, 17):
            set_wrap(milestone_sheet.cell(sheet_row, col))

    syllabus_sheet = workbook[SHEET_02]
    milestone_row = syllabus_sheet["A2"].row
    if milestone_row != 2 or syllabus_sheet["A58"].value != "W9-07":
        raise ValueError("unexpected v1 sheet 02 layout")
    insert_milestone_row(syllabus_sheet, 52, 51, 17)
    stamp_sheet02_header(syllabus_sheet, short)
    syllabus_sheet.cell(52, 1).value = "W8-05"
    syllabus_sheet.cell(52, 3).value = "Bài tập W8"
    for row_index in range(3, 60):
        ident = str(syllabus_sheet.cell(row_index, 1).value or "")
        if ident not in syllabus_rows:
            raise ValueError(f"unexpected sheet 02 ID at row {row_index}: {ident}")
        record = syllabus_rows[ident]
        syllabus_sheet.cell(row_index, 1).value = record.id
        syllabus_sheet.cell(row_index, 2).value = record.id[:2]
        if ident == "W8-05":
            syllabus_sheet.cell(row_index, 3).value = "Bài tập W8"
        syllabus_sheet.cell(row_index, 4).value = record.requirement
        syllabus_sheet.cell(row_index, 7).value = record.status
        syllabus_sheet.cell(row_index, 8).value = record.evidence
        syllabus_sheet.cell(row_index, 9).value = "03_Code_DataForge/docs/SYLLABUS_COVERAGE.md"
        syllabus_sheet.cell(row_index, 10).value = f"SYLLABUS_COVERAGE.md @{short}"
        syllabus_sheet.cell(row_index, 11).value = "—"
        syllabus_sheet.cell(row_index, 12).value = "— (bằng chứng lịch sử v1: xem sheet 09)"
        syllabus_sheet.cell(row_index, 13).value = "—"
        syllabus_sheet.cell(row_index, 14).value = record.remaining_gap
        note = f"DRAFT @{short}"
        if record.human_override:
            note += f" · {record.human_override}"
        syllabus_sheet.cell(row_index, 15).value = note
        syllabus_sheet.cell(row_index, 16).value = "—"
        syllabus_sheet.cell(row_index, 17).value = (
            f"v2: trạng thái theo {short}; lịch sử v1 xem sheet 11"
        )
        for col in (4, 8, 14, 15, 17):
            set_wrap(syllabus_sheet.cell(row_index, col))
        syllabus_sheet.row_dimensions[row_index].height = None
    goal_cells = {
        2: "W1–W12", 3: "Goal & Objectives", 4: goal.requirement, 7: goal.status,
        8: goal.evidence, 9: "03_Code_DataForge/docs/SYLLABUS_COVERAGE.md",
        10: f"SYLLABUS_COVERAGE.md @{short}", 11: "—", 12: "—", 13: "—",
        14: goal.remaining_gap, 15: f"DRAFT @{short} · {goal.human_override}",
        16: "Domain/phạm vi", 17: "v2: PARTIAL; GOAL-OBJ đếm riêng",
    }
    for col, value in goal_cells.items():
        syllabus_sheet.cell(2, col).value = value
    for col in (4, 8, 14, 15):
        set_wrap(syllabus_sheet.cell(2, col))

    changelog = workbook.create_sheet(SHEET_11)
    header_values = ["ID", "v1", "v2", "Evidence", "Reason / gap"]
    for col, value in enumerate(header_values, start=1):
        target = changelog.cell(1, col)
        target._style = copy(syllabus_sheet.cell(1, col)._style)
        target.value = value
    widths = {"A": 11, "B": 16, "C": 18, "D": 80, "E": 60}
    for column, width in widths.items():
        changelog.column_dimensions[column].width = width
    changelog.freeze_panes = "A2"
    for index, values in enumerate(changelog_records(list(syllabus_rows.values()), old_statuses),
                                   start=2):
        for col, value in enumerate(values, start=1):
            cell = changelog.cell(index, col)
            source_column = {1: 1, 2: 7, 3: 7, 4: 8, 5: 14}[col]
            source_cell = syllabus_sheet.cell(index, source_column)
            cell._style = copy(source_cell._style)
            cell.value = value
            if col in (4, 5):
                set_wrap(cell)
        changelog.row_dimensions[index].height = None

    catalog = workbook[SHEET_09]
    sanitise_catalog_references(catalog)
    image_by_name = {item["original"]: item for item in images}
    catalog_rows = 0
    for row_index in range(2, catalog.max_row + 1):
        original = str(catalog.cell(row_index, 2).value or "")
        if original in image_by_name:
            item = image_by_name[original]
            catalog.cell(row_index, 2).value = item["path"].split("/")[-1]
            catalog.cell(row_index, 9).value = (
                f"Lịch sử v1 · {item['transform']} · sha256 {item['sha256']} · gốc {original}"
            )
            catalog_rows += 1
        elif "(PENDING)" in original:
            catalog.cell(row_index, 9).value = (
                "V1 PENDING placeholder; không có file trong gói v2 (lịch sử v1)."
            )
    if catalog_rows != len(images):
        raise ValueError(f"image catalogue rows {catalog_rows} != {len(images)}")

    for sheet_name in HISTORICAL_SHEETS:
        sheet = workbook[sheet_name]
        current = str(sheet["A1"].value or "")
        if not current.startswith("[Lịch sử v1"):
            sheet["A1"] = "[Lịch sử v1 · 21a0bef · 23/11/2026] " + current
    if workbook.calculation is not None:
        workbook.calculation.fullCalcOnLoad = True
    workbook.save(output_xlsx)
    return validate_workbook_output(output_xlsx, all_rows, metadata["old_statuses"], short)  # type: ignore[arg-type]


def validate_workbook_output(output_xlsx: Path, all_rows: list[Row],
                             old_statuses: dict[str, str] | None = None,
                             input_short: str | None = None) -> dict[str, object]:
    from openpyxl import load_workbook

    workbook = load_workbook(output_xlsx, data_only=False)
    expected_sheets = EXPECTED_SHEETS + [SHEET_11]
    if workbook.sheetnames != expected_sheets:
        raise ValueError("generated workbook sheet list mismatch")
    syllabus_rows = {row.id: row for row in all_rows if row.scope == "syllabus"}
    sheet = workbook[SHEET_02]
    header = str(sheet["H1"].value or "")
    if input_short is not None and f"@{input_short}" not in header:
        raise ValueError("sheet 02 H1 does not carry the pinned input SHA")
    if STALE_V1_SHORT in header:
        raise ValueError("sheet 02 H1 still references the stale v1 revision")
    catalog = workbook[SHEET_09]
    assert_no_absolute_local_paths(
        [str(catalog.cell(row_index, 6).value or "")
         for row_index in range(2, catalog.max_row + 1)],
        "sheet 09 column F",
    )
    seen: dict[str, str] = {}
    goal_status = None
    for row in sheet.iter_rows(min_row=2, values_only=True):
        ident = row[0]
        if ident == "GOAL-OBJ":
            goal_status = row[6]
            continue
        if ident in EXPECTED:
            if ident in seen or row[6] not in STATUSES:
                raise ValueError(f"duplicate sheet 02 ID or invalid status: {ident}")
            seen[ident] = str(row[6])
    if set(seen) != EXPECTED:
        raise ValueError("sheet 02 missing syllabus IDs")
    if goal_status != "PARTIAL":
        raise ValueError("sheet 02 GOAL-OBJ must be separate PARTIAL row")
    for ident, record in syllabus_rows.items():
        if seen[ident] != record.status:
            raise ValueError(f"sheet 02 status mismatch for {ident}")
    counts = {key: sum(1 for value in seen.values() if value == key) for key in STAT_ORDER}
    buckets: dict[str, Counter[str]] = {
        "W1–W7": Counter(), "W8": Counter(), "W9": Counter(), "total": Counter(seen.values())
    }
    for ident, status in seen.items():
        week = int(ident[1])
        buckets["W1–W7" if week <= 7 else f"W{week}"][status] += 1
    groups = {
        name: {key: buckets[name][key] for key in STAT_ORDER}
        for name in ("W1–W7", "W8", "W9", "total")
    }
    overview = workbook[SHEET_00]

    def integer(value: object) -> int:
        return -1 if value is None else int(value)

    for offset, status in enumerate(STAT_ORDER):
        row_number = 8 + offset
        if overview.cell(row_number, 1).value != status:
            raise ValueError("00_TongQuan status label mismatch")
        if integer(overview.cell(row_number, 2).value) != counts[status]:
            raise ValueError(f"00_TongQuan count mismatch for {status}")
    if integer(overview["B14"].value) != sum(counts.values()):
        raise ValueError("00_TongQuan total mismatch")
    milestone_counts = Counter(row.status for row in all_rows
                               if row.scope in {"deliverable", "checkpoint"})
    for offset, status in enumerate(STAT_ORDER):
        row_number = 8 + offset
        if integer(overview.cell(row_number, 6).value) != milestone_counts[status]:
            raise ValueError(f"00_TongQuan deliverable count mismatch for {status}")
    if integer(overview["F14"].value) != sum(milestone_counts.values()):
        raise ValueError("00_TongQuan deliverable total mismatch")
    milestones = [row for row in all_rows if row.scope in {"deliverable", "checkpoint"}]
    sheet01 = workbook[SHEET_01]
    for index, row in enumerate(milestones, start=1):
        if sheet01.cell(index + 1, 7).value != row.status:
            raise ValueError(f"sheet 01 status mismatch for {row.id}")
    later = [row for row in all_rows if row.scope == "later_scope"]
    for offset, row in enumerate(later, start=1):
        if sheet01.cell(13 + offset, 7).value != "OUT_OF_SCOPE":
            raise ValueError(f"sheet 01 later scope not OUT_OF_SCOPE: {row.id}")
    changelog = workbook[SHEET_11]
    change_map: dict[str, tuple[str, str]] = {}
    for row in changelog.iter_rows(min_row=2, values_only=True):
        if not row[0]:
            continue
        change_map[str(row[0])] = (str(row[1]), str(row[2]))
    if set(change_map) != EXPECTED:
        raise ValueError("sheet 11 changelog IDs do not match 57 syllabus IDs")
    for ident, status in seen.items():
        if change_map[ident][1] != status:
            raise ValueError(f"sheet 11 v2 status mismatch for {ident}")
    if change_map["W8-05"][0] != "MISSING":
        raise ValueError("sheet 11 must mark W8-05 as MISSING in v1")
    if old_statuses is not None:
        for ident, status in old_statuses.items():
            if change_map[ident][0] != status:
                raise ValueError(f"sheet 11 v1 status mismatch for {ident}")
    summary = scope_summary(all_rows)
    if groups["total"] != summary["syllabus"]["total"]:
        raise ValueError("workbook sheet 02 counts differ from ledger summary")
    if counts != summary["syllabus"]["total"]:
        raise ValueError("workbook counts differ from ledger")
    return {
        "counts": counts,
        "groups": groups,
        "milestone_counts": {key: milestone_counts[key] for key in STAT_ORDER},
        "later_counts": {
            key: sum(1 for row in later if row.status == key) for key in STAT_ORDER
        },
        "goal_status": goal_status,
        "changelog_rows": len(change_map),
    }
