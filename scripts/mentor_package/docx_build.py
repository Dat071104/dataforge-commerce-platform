"""Edit the v1 report template with python-docx, preserving styles and structure."""

from __future__ import annotations

import re
import zipfile
from pathlib import Path

from scripts.mentor_package.ledger import (
    COMPANION_URL,
    COURSE_IDS,
    PLANNED_FINAL_DATE,
    STAT_ORDER,
    Row,
    scope_summary,
)
from scripts.mentor_package.package import summary_table_counts

STATUS_DISPLAY = {
    "MET": "MET",
    "PARTIAL": "PARTIAL",
    "NOT_RUN": "NOT_RUN",
    "MENTOR_CONFIRMATION_PENDING": "CHỜ MENTOR",
    "OUT_OF_SCOPE": "OUT_OF_SCOPE",
}
DELIVERABLE_LINKS = (
    "W1-05", "W2-05", "W3-06", "W3-07", "W4-06", "W5-04",
    "W6-01", "W7-06", "W7-08", "W8-01", "W9-06", "W9-07",
)
DOCX_GAPS = (
    ("A", "Checkpoint GĐ1: bài SQL 60 phút có chấm điểm (H-13)",
     "MENTOR_CONFIRMATION_PENDING", "Cao",
     f"pending: mentor chấm điểm và review checkpoint; dự kiến {PLANNED_FINAL_DATE}."),
    ("A", "Checkpoint GĐ2: demo trực tiếp + review chi phí/thiết kế (H-7 / W7-08)",
     "MENTOR_CONFIRMATION_PENDING", "Cao",
     f"pending: demo trực tiếp và xác nhận mentor; dự kiến {PLANNED_FINAL_DATE}."),
    ("A", "Checkpoint GĐ3: mentor review RFC-001 (H-17 / W9-07)",
     "MENTOR_CONFIRMATION_PENDING", "Cao",
     f"pending: mentor review RFC và trả lời 5 câu §11; dự kiến {PLANNED_FINAL_DATE}."),
    ("A", "Domain HR hoặc chấp nhận phạm vi commerce (H-18 / GOAL-OBJ)",
     "PARTIAL", "Cao",
     f"pending: quyết định của mentor; dự kiến {PLANNED_FINAL_DATE}."),
    ("A", "Xác nhận thay thế GCP / synthetic / change-seq (H-21)",
     "PENDING", "Cao",
     f"pending: xác nhận bằng văn bản; dự kiến {PLANNED_FINAL_DATE}."),
    ("A", "Review ADR của chủ sở hữu (H-11)",
     "PENDING", "TB",
     f"pending: chủ sở hữu review ADR; dự kiến {PLANNED_FINAL_DATE}."),
    ("B", "Soak 14 ngày, drill, alert receipts (W7-02 / W7-06 / H-9)",
     "PARTIAL", "Cao",
     "pending: báo cáo soak cuối sau M8.3, receipt drill và tìm 11 alert lịch sử; "
     f"dự kiến {PLANNED_FINAL_DATE}."),
    ("B", "Receipt laptop CDC (W8-01)",
     "PARTIAL", "Cao",
     f"pending: preflight 6,144 MiB không hạ ngưỡng; dự kiến {PLANNED_FINAL_DATE}."),
    ("B", "Quan sát expiry từng đối tượng (W9-04)",
     "PARTIAL", "TB",
     "pending: receipt đúng đối tượng/partition có ngày; không suy diễn từ ngày trôi qua; "
     f"dự kiến {PLANNED_FINAL_DATE}."),
    ("B", "Unit cost và verifier độc lập (M6.3)",
     "PENDING", "TB",
     f"pending: nghiệm thu báo cáo unit cost; trước gói cuối {PLANNED_FINAL_DATE}."),
    ("B", "Video demo và disposition (M-11)",
     "PENDING", "Thấp",
     f"pending: video hoặc disposition được phê duyệt; trước gói cuối {PLANNED_FINAL_DATE}."),
    ("B", "Báo cáo soak 14 ngày cuối và drill (M8.3)",
     "PENDING", "Cao",
     "pending: chốt sau khi soak đóng (23/12/2026) và được nghiệm thu; không pre-write kết quả; "
     f"dự kiến {PLANNED_FINAL_DATE}."),
    ("C", "Khóa học (H-14: " + ", ".join(COURSE_IDS) + ")",
     "NOT_RUN", "TB",
     "pending: xác nhận hoàn thành kèm bằng chứng; giữ NOT_RUN tới khi xác nhận; "
     f"dự kiến {PLANNED_FINAL_DATE}."),
    ("C", "Khóa học PySpark / Airflow-dbt (W6-05, W7-07)",
     "OUT_OF_SCOPE", "Thấp",
     "Giữ OUT_OF_SCOPE theo F13; không suy diễn đã hoàn thành."),
    ("C", "W10–W12 / Capstone",
     "OUT_OF_SCOPE", "Thấp",
     f"Ngoài phạm vi DataForge; companion Meterproof ({COMPANION_URL}), chỉ nêu trạng thái có bằng chứng."),
    ("A", "Power BI: H-5 hoàn tất; Desktop refresh/DAX kiểm chứng 24/24 control (H-5 / W3-05)",
     "MET", "TB",
     "Đã kiểm chứng 21/12/2026: refresh 15 bảng, 24/24 control PASS (All + HCM RLS), "
     "5 ảnh Desktop thật kèm receipt; không yêu cầu lại ảnh đã miễn."),
    ("D", "Phê duyệt gửi gói cuối (H-20)",
     "PENDING", "Cao",
     "pending: chủ sở hữu phê duyệt bundle đã kiểm toán trước khi gửi mentor; sau 24/12/2026."),
    ("D", "Trạng thái gói",
     "DRAFT", "—",
     "Không gửi mentor; chờ kiểm toán độc lập và phê duyệt H-20."),
)


def replace_plain(paragraph, text: str) -> None:
    if paragraph.runs:
        paragraph.runs[0].text = text
        for run in paragraph.runs[1:]:
            run.text = ""
    else:
        paragraph.add_run(text)


def replace_labeled(paragraph, lead: str, body: str) -> None:
    if len(paragraph.runs) >= 2:
        paragraph.runs[0].text = lead
        paragraph.runs[1].text = " " + body
        for run in paragraph.runs[2:]:
            run.text = ""
    else:
        replace_plain(paragraph, f"{lead} {body}")


def set_cell(cell, text: str) -> None:
    replace_plain(cell.paragraphs[0], text)
    for paragraph in cell.paragraphs[1:]:
        replace_plain(paragraph, "")


def evidence_brief(record: Row) -> str:
    links = re.findall(r"\[([^\]]+)\]\(([^)]+)\)", record.evidence)
    names = [label for label, _ in links[:2]]
    summary = "; ".join(names) if names else "xem ledger và sheet 02"
    return f"{record.id}: {summary}"


def build_docx(template_path: Path, output_path: Path, all_rows: list[Row],
               input_sha: str, generator_sha: str, draft_display: str,
               image_map: dict[str, str]) -> dict[str, object]:
    from docx import Document

    short = input_sha[:7]
    summary = scope_summary(all_rows)
    syllabus = {row.id: row for row in all_rows if row.scope == "syllabus"}
    document = Document(template_path)
    if len(document.tables) != 11 or len(document.paragraphs) < 38:
        raise ValueError("v1 document structure changed")
    expected_rows = {0: 6, 1: 14, 2: 8, 3: 16, 4: 10, 5: 19, 6: 5}
    for index, rows in expected_rows.items():
        if len(document.tables[index].rows) != rows:
            raise ValueError(f"v1 document table {index} structure changed")

    total = summary["syllabus"]["total"]
    milestone = summary["deliverable_checkpoint"]
    plain_paragraphs = {
        1: "Báo cáo tổng hợp Tuần 1–9 so với Syllabus — BẢN NHÁP v2",
        2: (
            f"BẢN NHÁP (DRAFT) · Ngày lập: {draft_display} · Nguồn code: {short} "
            "(main, 14/12/2026) · Thay thế gói v1 23/11/2026 (21a0bef) · Chưa gửi mentor"
        ),
        11: (
            "MET = bằng chứng kỹ thuật trong phạm vi ghi rõ. PARTIAL = còn giới hạn. NOT_RUN = "
            "chưa có bằng chứng (chủ yếu khóa học). MENTOR_CONFIRMATION_PENDING = chờ con người. "
            "OUT_OF_SCOPE = ngoài phạm vi DataForge. So với v1 (56 ID, 21a0bef): thêm W8-05 "
            "(NOT_RUN, tổng 57), trạng thái lấy từ docs/SYLLABUS_COVERAGE.md @"
            + short + "; lịch sử v1 giữ trong 11_Changelog_v1_v2."
        ),
        13: (
            "Mỗi dòng là một bài tập, mini-project hoặc checkpoint trong syllabus. Bảng dưới là "
            "các mốc lịch sử; trạng thái từng ID lấy từ sheet 02 @"
            + short + ". Code và lệnh chạy lại xem sheet 01 và 03_Code_DataForge/RUN.md."
        ),
        16: (
            "3.2 Azure / Fabric → GCP (chấp nhận GCP do người dùng báo cáo; xác nhận bằng văn bản "
            "H-21 còn chờ)"
        ),
        17: (
            "Mapping là phương án kỹ thuật gần nhất để học, không khẳng định tương đương 1-1 hay "
            "xác nhận thay thế bằng văn bản. Bảng đầy đủ ở Excel sheet 04 (lịch sử v1)."
        ),
        28: (
            "Đây là toàn bộ mục còn mở sau W9. Nhóm A cần mentor; nhóm B là việc kỹ thuật/soak "
            "còn chờ; nhóm C là học liệu/sub-item hoặc phạm vi; nhóm D là phê duyệt/quy trình. "
            "Bản nháp giữ trạng thái hiện tại và ghi pending kèm ngày dự kiến."
        ),
        29: "7. W10–W12 / Capstone (ngoài phạm vi DataForge)",
        37: (
            "Bản nháp v2: 02_BangChung giữ 54 ảnh lịch sử v1 (21a0bef, 18–21/11/2026), tên có "
            "hậu tố _REAL / _RENDERED; nguồn và hash ở sheet 09, image_provenance.json và "
            "DRAFT_MANIFEST.json. Ảnh lịch sử không chứng minh trạng thái hiện tại; ảnh render "
            "từ file repo có đường dẫn nguồn trong tiêu đề."
        ),
    }
    for index, text in plain_paragraphs.items():
        replace_plain(document.paragraphs[index], text)
    labeled_paragraphs = {
        4: (
            "Batch trên GCP (W2–W7):",
            "Open-Meteo API → Cloud Run Jobs → GCS → BigQuery → dbt → Gold; Airflow 3 trên GCE "
            "VM đã teardown 18/11 (bằng chứng lịch sử). Spark W6 xử lý 13 triệu dòng NYC Taxi "
            "local và Dataproc Serverless (batch a4 SUCCEEDED).",
        ),
        5: (
            "CDC streaming (W8):",
            "Postgres → Debezium (Avro + Schema Registry) → Kafka KRaft → Spark Structured "
            "Streaming → Delta; test tích hợp là CI fixture, không khẳng định production.",
        ),
        6: (
            "Data Reliability Layer (W9):",
            "quality gate G0/G1/G2, alert Slack + email, PII policy tag + masking, OpenMetadata "
            "ephemeral CI, WIF keyless; fault matrix F01–F15 trên dataset cô lập và controller "
            "G-C là bằng chứng lịch sử 21/11. W9-04 vẫn PARTIAL: chưa quan sát expiry từng đối tượng.",
        ),
        7: (
            "Coverage:",
            f"57 ID W1–W9: {total['MET']} MET · {total['PARTIAL']} PARTIAL · {total['NOT_RUN']} "
            f"NOT_RUN · {total['MENTOR_CONFIRMATION_PENDING']} chờ mentor · "
            f"{total['OUT_OF_SCOPE']} out-of-scope. GOAL-OBJ đếm riêng (PARTIAL); 12 "
            "deliverable/checkpoint đếm riêng; W10–W12/Capstone OUT_OF_SCOPE trong DataForge "
            "(companion Meterproof).",
        ),
        8: (
            "Chạy lại bản code nộp:",
            f"03_Code_DataForge là Git archive của {short} (14/12/2026), không có .git/venv/"
            "binary; entry point offline trong RUN.md đã được generator chạy PASS và ghi trong "
            "DRAFT_MANIFEST.json. Test đầy đủ cần cài dependencies theo RUN.md/CI.",
        ),
        9: (
            "Chi phí:",
            "ước tính lịch sử W7–W9 (~USD 13.18, stop USD 16) giữ từ gói v1 21a0bef; unit cost "
            "cuối và soak 14 ngày chờ nghiệm thu; chưa có invoice.",
        ),
        10: (
            "Cần mentor:",
            "các checkpoint GĐ1/GĐ2/GĐ3 (H-13, H-7, H-17), domain HR (H-18), xác nhận thay thế "
            "GCP/synthetic/change-seq (H-21), review ADR (H-11), khóa học (H-14) và drill/alert "
            "(H-9). Xem mục 6, 8 và HUMAN_EVIDENCE_PENDING.md.",
        ),
        19: (
            "CI exact-head:",
            "bằng chứng CI/receipt lịch sử được ghi kèm revision và run ID trong sheet 06 và "
            "docs/EVIDENCE_INDEX.md; không đại diện trạng thái production hiện tại.",
        ),
        20: (
            "CI/CD keyless (W9):",
            "Workload Identity Federation không dùng SA key; kiểm tra cloud trên PR đã tạm dừng "
            "từ AF12 (21/11); PII-leak guard và data diff là bằng chứng lịch sử.",
        ),
        21: (
            "W8:",
            "test tích hợp CI fixture T1–T11 cho CDC (parity, restart, replay, per-key ordering, "
            "watermark, schema evolution, DLQ/replay, consumer lag); không khẳng định exactly-once "
            "end-to-end hay production.",
        ),
        22: (
            "Vận hành kiểu production (W9):",
            "blind game day 001, postmortem, runbook, cost ledger và controller review độc lập "
            "(G-C) là lịch sử ngày 21/11/2026; không thay thế xác nhận của mentor.",
        ),
        23: (
            "Vận hành cloud:",
            "Terraform remote state, budget VND 512,740/tháng, alert policies, IAM least-privilege "
            "và IAP là quan sát lịch sử; VM tạm đã teardown, không khẳng định inventory hiện tại.",
        ),
        24: (
            "Data correctness:",
            "W5 replay NO_OP + reconciliation, W7 SCD2 versions không overlap, Gold có publication "
            "version + SHA-256 (bằng chứng lịch sử có scope ghi trong docs/EVIDENCE_INDEX.md).",
        ),
        25: (
            "Kỷ luật kỹ thuật:",
            "RCA cho lỗi CI/cloud, cost envelope có stop/cap, tag release theo tuần; mọi số liệu "
            "lịch sử giữ revision gốc và không thay thế bằng chứng hiện tại.",
        ),
        31: (
            "Domain HR (H-18 / GOAL-OBJ):",
            f"chấp nhận commerce synthetic thay HR hay bổ sung mini-model HR? pending: quyết định "
            f"của mentor; dự kiến {PLANNED_FINAL_DATE}.",
        ),
        32: (
            "Checkpoint GĐ1 (H-13):",
            f"lịch bài SQL 60 phút có chấm điểm + review Mini-project 1 và 2; pending: mentor chấm "
            f"và xác nhận; dự kiến {PLANNED_FINAL_DATE}.",
        ),
        33: (
            "Checkpoint GĐ2 (H-7 / W7-08):",
            f"demo pipeline cloud + review chi phí/thiết kế; pending: demo trực tiếp và xác nhận "
            f"mentor; dự kiến {PLANNED_FINAL_DATE}.",
        ),
        34: (
            "Checkpoint GĐ3 (H-17 / W9-07):",
            f"review RFC-001 và trả lời 5 câu hỏi §11; pending: mentor review thật; dự kiến "
            f"{PLANNED_FINAL_DATE}.",
        ),
        35: (
            "Xác nhận thay thế (H-21) và khóa học (H-14):",
            "xác nhận bằng văn bản GCP/synthetic/change-seq; xác nhận sáu khóa học NOT_RUN "
            f"(W1-06, W2-06, W3-08, W4-07, W5-05, W8-05); dự kiến {PLANNED_FINAL_DATE}.",
        ),
    }
    for index, (lead, body) in labeled_paragraphs.items():
        replace_labeled(document.paragraphs[index], lead, body)

    table0 = document.tables[0]
    group_labels = {"W1–W7": "W1–W7", "W8": "W8", "W9": "W9", "total": "Tổng 57 ID"}
    for row_index, name in enumerate(("W1–W7", "W8", "W9", "total"), start=1):
        values = summary["syllabus"][name]
        count = sum(values.values())
        label = group_labels[name]
        if name != "total":
            label = f"{name} ({count} ID)"
        set_cell(table0.rows[row_index].cells[0], label)
        for col, status in enumerate(STAT_ORDER, start=1):
            set_cell(table0.rows[row_index].cells[col], str(values[status]))
        set_cell(table0.rows[row_index].cells[6], "0")
    milestone_label = f"Deliverable / checkpoint ({sum(milestone.values())})"
    set_cell(table0.rows[5].cells[0], milestone_label)
    for col, status in enumerate(STAT_ORDER, start=1):
        set_cell(table0.rows[5].cells[col], str(milestone[status]))
    set_cell(table0.rows[5].cells[6], "0")

    table1 = document.tables[1]
    for row_index, row_id in enumerate(DELIVERABLE_LINKS, start=1):
        record = syllabus[row_id]
        set_cell(table1.rows[row_index].cells[2], evidence_brief(record))
        set_cell(table1.rows[row_index].cells[3], STATUS_DISPLAY[record.status])
        set_cell(table1.rows[row_index].cells[5], record.remaining_gap)
    later_row = table1.rows[13]
    set_cell(later_row.cells[2], "Ngoài phạm vi DataForge; trách nhiệm companion Meterproof.")
    set_cell(later_row.cells[3], "OUT_OF_SCOPE")
    set_cell(later_row.cells[5], "Chỉ nêu trạng thái companion có bằng chứng; không tính MET DataForge.")

    platform = document.tables[3]
    set_cell(platform.rows[3].cells[1], "SA gắn VM / Cloud Run + WIF (không dùng SA key)")
    set_cell(platform.rows[14].cells[2], "Kafka + Debezium local/CI; Pub/Sub mini-lab (optional) chưa làm.")

    details = document.tables[4]
    for index in range(1, 8):
        record = syllabus[f"W9-{index:02d}"]
        set_cell(details.rows[index].cells[1], record.requirement)
        set_cell(details.rows[index].cells[2], evidence_brief(record))
        set_cell(details.rows[index].cells[3], STATUS_DISPLAY[record.status])
    set_cell(details.rows[8].cells[2], "Lịch sử v1: close-out AF12 (21/11/2026), Terraform No changes.")
    set_cell(details.rows[8].cells[3], "LỊCH SỬ v1")
    set_cell(details.rows[9].cells[2], "Lịch sử v1: chi phí W9 là ước tính, không phải invoice.")
    set_cell(details.rows[9].cells[3], "LỊCH SỬ v1")

    gaps = document.tables[5]
    if len(DOCX_GAPS) != len(gaps.rows) - 1:
        raise ValueError("gap table row count changed")
    for index, values in enumerate(DOCX_GAPS, start=1):
        for col, value in enumerate(values):
            set_cell(gaps.rows[index].cells[col], value)

    later_table = document.tables[6]
    for row in later_table.rows[1:]:
        set_cell(row.cells[1], "Ngoài phạm vi DataForge; trách nhiệm companion Meterproof.")
        set_cell(row.cells[2], "Chỉ nêu trạng thái companion có bằng chứng; không import thành MET.")
        set_cell(row.cells[3], "OUT_OF_SCOPE trong DataForge; xem https://github.com/Dat071104/Meterproof")

    old_name_to_path = {}
    for table_index in range(7, 11):
        for row in document.tables[table_index].rows:
            for cell in row.cells:
                for paragraph in cell.paragraphs:
                    text = paragraph.text.strip()
                    match = re.search(r"02_BangChung/([^/\s]+\.png)", text)
                    if match:
                        original = match.group(1)
                        if original in image_map:
                            old_name_to_path[original] = image_map[original]
                            replace_plain(paragraph, image_map[original])
                        else:
                            raise ValueError(f"unknown historical image caption: {original}")
                    elif text and not text.startswith("Lịch sử v1"):
                        replace_plain(paragraph, "Lịch sử v1 · " + text)

    if not old_name_to_path:
        raise ValueError("no historical image captions found")
    document.core_properties.title = "Báo cáo tổng hợp Tuần 1–9 — DataForge (Bản nháp v2)"
    document.save(output_path)
    rewrite_docx_references(output_path, old_name_to_path)
    return validate_docx_output(output_path, all_rows, old_name_to_path)


def rewrite_docx_references(path: Path, image_map: dict[str, str]) -> None:
    replacements = []
    for original, new_path in image_map.items():
        new_name = new_path.split("/")[-1]
        replacements.append((f"02_BangChung/{original}", new_path))
        replacements.append((original, new_name))
    temporary = path.with_suffix(".tmp.docx")
    with zipfile.ZipFile(path, "r") as source, zipfile.ZipFile(temporary, "w",
                                                               zipfile.ZIP_DEFLATED) as target:
        for info in source.infolist():
            data = source.read(info.filename)
            if info.filename.endswith(".xml") or info.filename.endswith(".rels"):
                text = data.decode("utf-8")
                for old, new in replacements:
                    if old in text:
                        text = text.replace(old, new)
                data = text.encode("utf-8")
            target.writestr(info, data)
    temporary.replace(path)


def extract_docx_summary_counts(path: Path) -> dict[str, dict[str, int]]:
    from docx import Document

    document = Document(path)
    table = document.tables[0]
    mapping = {"W1–W7": "W1-W7", "W8": "W8", "W9": "W9", "Tổng": "TOTAL",
               "Deliverable / checkpoint": "MILESTONE"}
    result: dict[str, dict[str, int]] = {}
    for row in table.rows[1:]:
        cells = [cell.text.strip() for cell in row.cells]
        label = cells[0]
        key = next((value for prefix, value in mapping.items() if label.startswith(prefix)), None)
        if key is None:
            raise ValueError(f"unknown docx summary row: {label}")
        try:
            values = {status: int(cells[index + 1]) for index, status in enumerate(STAT_ORDER)}
            planned = int(cells[6])
        except ValueError as error:
            raise ValueError(f"non-numeric docx summary row: {label}") from error
        if planned != 0:
            raise ValueError(f"docx summary PLANNED column must be zero: {label}")
        result[key] = values
    if set(result) != {"W1-W7", "W8", "W9", "TOTAL", "MILESTONE"}:
        raise ValueError("docx summary rows incomplete")
    return result


def validate_docx_output(path: Path, all_rows: list[Row],
                         caption_map: dict[str, str]) -> dict[str, object]:
    from docx import Document

    document = Document(path)
    if len(document.tables) != 11 or len(document.paragraphs) < 38:
        raise ValueError("generated docx structure changed")
    counts = extract_docx_summary_counts(path)
    expected = summary_table_counts(all_rows)
    if counts != expected:
        raise ValueError("docx summary counts do not match sheet 02 / ledger")
    syllabus = {row.id: row for row in all_rows if row.scope == "syllabus"}
    details = document.tables[4]
    for index in range(1, 8):
        record = syllabus[f"W9-{index:02d}"]
        if details.rows[index].cells[1].text.strip() != record.requirement:
            raise ValueError(f"docx W9 detail requirement mismatch for {record.id}")
        if details.rows[index].cells[3].text.strip() != STATUS_DISPLAY[record.status]:
            raise ValueError(f"docx W9 detail status mismatch for {record.id}")
    if "Catalog and lineage" not in details.rows[3].cells[1].text:
        raise ValueError("docx W9-03 must be reconciled with sheet 02 catalog/lineage")
    full_text = "\n".join(paragraph.text for paragraph in document.paragraphs)
    for table in document.tables:
        for row in table.rows:
            for cell in row.cells:
                full_text += "\n" + cell.text
    if "BẢN NHÁP" not in full_text or "DRAFT" not in full_text:
        raise ValueError("generated docx is not marked DRAFT")
    if "W8 (5 ID)" not in document.tables[0].rows[2].cells[0].text:
        raise ValueError("docx W8 summary label must show 5 IDs")
    if len(caption_map) != 8:
        raise ValueError("expected 8 embedded historical image captions")
    for new_path in caption_map.values():
        new_name = new_path.split("/")[-1]
        if new_name not in full_text:
            raise ValueError(f"docx caption missing renamed historical image: {new_name}")
    return {"summary": counts, "tables": len(document.tables),
            "paragraphs": len(document.paragraphs)}
