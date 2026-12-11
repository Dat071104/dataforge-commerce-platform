"""Build a draft mentor package from explicit, immutable inputs.

The workbook renderer is separate so that it uses the supplied artifact-tool runtime.
This program never modifies the v1 package or the checkout's tracked files.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import shutil
import struct
import subprocess
import sys
import tarfile
import tempfile
from collections import Counter
from pathlib import Path

import win32com.client
from docx import Document
from openpyxl import load_workbook

from scripts.mentor_package.ledger import (
    EXPECTED,
    STATUSES,
    Row,
    parse_coverage,
    serialise,
    with_goal,
)

TEMPLATE_DOCX = "00_BaoCao_TongHop_Syllabus_W1-W9.docx"
TEMPLATE_XLSX = "01_BaoCao_TienDo_TongHop_W1-W9_DataForge.xlsx"
STAT_ORDER = ("MET", "PARTIAL", "NOT_RUN", "MENTOR_CONFIRMATION_PENDING", "OUT_OF_SCOPE")


def git(*args: str) -> str:
    return subprocess.run(["git", *args], check=True, capture_output=True, text=True).stdout.strip()


def digest(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def archive_commit(revision: str, destination: Path) -> None:
    destination.mkdir(parents=True)
    with tempfile.TemporaryFile() as archive:
        subprocess.run(["git", "archive", "--format=tar", revision], check=True, stdout=archive)
        archive.seek(0)
        with tarfile.open(fileobj=archive) as tar:
            for member in tar.getmembers():
                if not member.isfile() and not member.isdir():
                    raise ValueError(f"unsupported archive member: {member.name}")
                target = (destination / member.name).resolve()
                if not target.is_relative_to(destination.resolve()):
                    raise ValueError("archive path escapes destination")
            tar.extractall(destination, filter="data")


def copy_historical_images(v1: Path, output: Path) -> list[dict[str, str]]:
    workbook = load_workbook(v1 / TEMPLATE_XLSX, data_only=True, read_only=True)
    records = []
    destination = output / "02_BangChung"
    destination.mkdir()
    for row in workbook["09_DanhMuc_Anh"].iter_rows(min_row=2, values_only=True):
        original, kind = row[1], str(row[4] or "")
        if not original or kind == "PENDING":
            continue
        source = v1 / "02_BangChung" / str(original)
        if not source.is_file():
            raise FileNotFoundError(f"catalogued image missing: {original}")
        with source.open("rb") as image:
            header = image.read(24)
        if header[:8] != b"\x89PNG\r\n\x1a\n" or struct.unpack(">II", header[16:24]) != (1600, 1200):
            raise ValueError(f"invalid screenshot dimensions: {original}")
        label = "RENDERED" if "render" in kind.lower() else "REAL"
        target = destination / f"{source.stem}_{label}.png"
        shutil.copyfile(source, target)
        observed = row[7].isoformat() if hasattr(row[7], "isoformat") else str(row[7] or "unknown")
        records.append({"original": str(original), "path": target.relative_to(output).as_posix(),
                        "sha256": digest(target), "source_sha256": digest(source), "scope": kind,
                        "source_reference": str(row[5] or "unknown"), "date": observed,
                        "transform": "byte-for-byte copy; v1 may document earlier masking or padding"})
    if len(records) != 54 or len({r["path"] for r in records}) != 54:
        raise ValueError("expected 54 uniquely catalogued historical images")
    return records


def other_scopes(template: Path, syllabus: list[Row], revision: str) -> list[Row]:
    workbook = load_workbook(template, data_only=True, read_only=True)
    source = list(workbook["01_Milestone_BaoCao_Mentor"].iter_rows(min_row=2, values_only=True))
    if len(source) != 16:
        raise ValueError("unexpected milestone template")
    by_id = {row.id: row for row in syllabus}
    links = ("W1-05", "W2-05", "W3-06", "W3-07", "W4-06", "W5-04", "W6-01", "W7-06",
             "W7-08", "W8-01", "W9-06", "W9-07")
    result = []
    for index, original in enumerate(source, start=1):
        requirement = str(original[4] or original[2] or "")
        if index <= len(links):
            linked = by_id[links[index - 1]]
            scope = "checkpoint" if index in (4, 9, 12) else "deliverable"
            result.append(Row(f"{scope.upper()}-{index:02d}", scope, requirement, linked.status,
                              f"Related syllabus row {linked.id}: {linked.evidence}",
                              linked.remaining_gap, revision))
        else:
            result.append(Row(f"LATER-{index:02d}", "later_scope", requirement, "OUT_OF_SCOPE",
                              "Companion Meterproof is responsible for this scope.",
                              "Completion is not asserted by DataForge.", revision))
    return result


def workbook_rows(path: Path) -> tuple[dict[str, int], dict[str, Counter[str]]]:
    wb = load_workbook(path, data_only=False, read_only=True)
    sheet = wb["02_Syllabus_vs_ThucHien"]
    seen: dict[str, str] = {}
    for row in sheet.iter_rows(min_row=2, values_only=True):
        ident, status = row[0], row[6]
        if ident in EXPECTED:
            if ident in seen or status not in STATUSES:
                raise ValueError(f"duplicate ID or invalid status: {ident}")
            seen[ident] = status
    if set(seen) != EXPECTED:
        raise ValueError("sheet 02 does not contain all 57 syllabus IDs")
    groups = {"W1–W7": Counter(), "W8": Counter(), "W9": Counter(), "total": Counter(seen.values())}
    for ident, status in seen.items():
        week = int(ident[1])
        groups["W1–W7" if week <= 7 else f"W{week}"][status] += 1
    return {key: groups["total"][key] for key in STAT_ORDER}, groups


def replace_text(paragraph, text: str) -> None:
    if paragraph.runs:
        paragraph.runs[0].text = text
        for run in paragraph.runs[1:]:
            run.text = ""
    else:
        paragraph.add_run(text)


def set_cell(cell, text: str) -> None:
    replace_text(cell.paragraphs[0], text)
    for paragraph in cell.paragraphs[1:]:
        replace_text(paragraph, "")


def evidence_brief(record: dict[str, str]) -> str:
    links = re.findall(r"\[([^\]]+)\]\(([^)]+)\)", record["evidence"])
    names = [label for label, _ in links[:2]]
    return f"{record['id']}: " + ("; ".join(names) if names else "xem ledger và sheet 02")


def display_status(status: str) -> str:
    return "Chờ mentor" if status == "MENTOR_CONFIRMATION_PENDING" else status


def build_docx(template: Path, target: Path, groups: dict[str, Counter[str]], revision: str,
               row_by_id: dict[str, dict[str, str]]) -> None:
    document = Document(template)
    if len(document.tables) != 11 or len(document.paragraphs) < 38:
        raise ValueError("v1 document structure changed")
    values = {
        1: "BÁO CÁO NHÁP — Tuần 1–9 so với Syllabus",
        2: f"DRAFT · nguồn DataForge {revision} · Các xác nhận của người và kết quả soak còn chờ.",
        4: "Nền tảng commerce synthetic có ingestion, kiểm thử chất lượng, mô hình warehouse và bằng chứng khôi phục.",
        5: "CDC chạy trong CI fixture; ảnh lineage fixture không chứng minh quan sát soak trực tiếp.",
        6: "Trạng thái từng yêu cầu được lấy từ sheet 02 và bằng chứng tại revision nguồn.",
        7: "Tổng dưới đây chỉ đếm syllabus W1–W9; GOAL-OBJ và checkpoint được theo dõi riêng.",
        8: "Kiểm thử và benchmark lịch sử có phạm vi, thời gian và revision riêng; xem mục bằng chứng.",
        9: "Chi phí unit cost và báo cáo soak cuối còn chờ nghiệm thu; các số chi phí là ước tính, không phải hóa đơn.",
        10: "Cần xác nhận các checkpoint, domain HR, khóa học, ADR và RFC theo danh sách việc của chủ sở hữu.",
        11: "MET là bằng chứng kỹ thuật có phạm vi; 'Chờ mentor' tương ứng MENTOR_CONFIRMATION_PENDING.",
        13: "Sheet 02 chứa từng ID, trạng thái, bằng chứng và phần còn thiếu; các checkpoint được đếm riêng.",
        16: "3.2 Azure / Fabric → GCP (xác nhận bằng văn bản còn chờ)",
        17: "Mapping là phương án kỹ thuật, không khẳng định tương đương hoặc xác nhận thay thế bằng văn bản.",
        19: "Các phép đo Spark và BigQuery được liên kết từ tài liệu hiệu năng trong bản code nguồn.",
        20: "CI và các test fixture chứng minh hành vi trong phạm vi runner; không khẳng định hệ thống production.",
        21: "CDC có các phép thử replay, DLQ, latency và SCD2 parity; xem bằng chứng có ghi rõ phạm vi.",
        22: "Mỗi pattern trong rubric có dòng đối chiếu; các điều kiện chưa có chứng cứ vẫn được đánh dấu chờ.",
        23: "Báo cáo SLO 14 ngày, drill và unit cost cuối cùng chưa được nghiệm thu.",
        24: "Metric contract phân biệt fulfilled sales proxy với doanh thu kế toán.",
        25: "ADR có trạng thái kỹ thuật riêng với việc chủ sở hữu review (H-11).",
        28: "Các mục còn thiếu và hành động của con người được liệt kê trong thanh ghi của gói.",
        31: "H-18: quyết định domain HR hoặc chấp nhận phạm vi commerce; chưa có xác nhận.",
        32: "H-13: bài SQL có chấm điểm và review checkpoint GĐ1 còn chờ.",
        33: "H-7: demo trực tiếp và xác nhận mentor còn chờ; script là tài liệu chuẩn bị.",
        34: "H-17: review RFC còn chờ; không ghi quyết định thay mentor.",
        35: "W10–W12 và Capstone ngoài phạm vi DataForge; trách nhiệm companion Meterproof.",
        37: "Ảnh trong gói là bản sao lịch sử có nguồn và hash trong manifest; không suy diễn là trạng thái hiện tại.",
    }
    for index, text in values.items():
        replace_text(document.paragraphs[index], text)
    summary = document.tables[0]
    for idx, name in enumerate(("W1–W7", "W8", "W9", "total"), start=1):
        set_cell(summary.rows[idx].cells[0], {"W1–W7": "W1–W7", "W8": "W8", "W9": "W9", "total": "Tổng 57 ID"}[name])
        for col, status in enumerate(STAT_ORDER, start=1):
            set_cell(summary.rows[idx].cells[col], str(groups[name][status]))
        set_cell(summary.rows[idx].cells[6], "0")
    for cell in summary.rows[5].cells:
        set_cell(cell, "Theo dõi riêng trong sheet 01")
    deliverables = document.tables[1]
    for idx, row_id in {1: "W1-05", 2: "W2-05", 3: "W3-06", 4: "W3-07", 5: "W4-06",
                        6: "W5-04", 7: "W6-01", 8: "W7-06", 9: "W7-08", 10: "W8-01",
                        11: "W9-06", 12: "W9-07"}.items():
        record = row_by_id[row_id]
        set_cell(deliverables.rows[idx].cells[2], evidence_brief(record))
        set_cell(deliverables.rows[idx].cells[3], display_status(record["status"]))
        set_cell(deliverables.rows[idx].cells[5], record["remaining_gap"])
    set_cell(deliverables.rows[13].cells[2], "Trách nhiệm companion Meterproof; không khẳng định đã hoàn thành.")
    set_cell(deliverables.rows[13].cells[3], "OUT_OF_SCOPE")
    set_cell(deliverables.rows[13].cells[5], "Theo phạm vi companion và quyết định mentor.")
    changes = document.tables[2]
    set_cell(changes.rows[3].cells[2], "change_seq và một lab updated_at riêng có đối chứng")
    set_cell(changes.rows[3].cells[3], "Tách ngữ nghĩa và giới hạn; xem bằng chứng M4.")
    platform = document.tables[3]
    set_cell(platform.rows[3].cells[1], "WIF / service account gắn workload (không dùng key)")
    set_cell(platform.rows[13].cells[2], "IAP và firewall giới hạn phạm vi truy cập; xem runbook.")
    set_cell(platform.rows[14].cells[2], "Lab Kafka cục bộ và CI; không khẳng định dịch vụ managed.")
    details = document.tables[4]
    for index in range(1, 8):
        record = row_by_id[f"W9-{index:02d}"]
        set_cell(details.rows[index].cells[1], record["requirement"])
        set_cell(details.rows[index].cells[2], evidence_brief(record))
        set_cell(details.rows[index].cells[3], display_status(record["status"]))
    for row in details.rows[8:]:
        set_cell(row.cells[2], "Lịch sử v1, không đại diện inventory hay hóa đơn hiện tại.")
        set_cell(row.cells[3], "HISTORICAL")
    gaps = document.tables[5]
    pending = [
        ("H-13", "SQL test và review GĐ1", "Mentor chấm và xác nhận"),
        ("H-7", "Demo và GĐ2", "Demo trong cửa sổ soak và lưu xác nhận mentor"),
        ("H-17", "RFC review", "Chờ review của mentor"),
        ("H-18", "Domain HR", "Chờ quyết định về phạm vi commerce"),
        ("W9-04", "Erasure và retention", "Chờ receipt quan sát đúng đối tượng và review pháp lý"),
        ("M8.3", "Soak và drill", "Chờ báo cáo cuối và receipt alert"),
        ("M6.3", "Unit cost", "Chờ báo cáo và verifier độc lập"),
        ("H-9", "Alert lịch sử", "Tìm 11 alert và xác nhận drill"),
        ("H-11", "ADR", "Chủ sở hữu review các ADR"),
        ("H-21", "Thay thế GCP", "Chờ xác nhận bằng văn bản"),
        ("H-5", "Power BI", "Giữ waiver ảnh; Desktop refresh/DAX chưa kiểm chứng"),
        ("H-14", "Khóa học", "Xác nhận sáu ID NOT_RUN khi có bằng chứng"),
        ("W8-01", "Laptop CDC", "Receipt laptop với preflight 6,144 MiB"),
        ("P-20", "Live lineage", "Chờ receipt live; ảnh hiện tại là CI fixture"),
        ("M-11", "Demo video", "Chờ video hoặc disposition được phê duyệt"),
        ("H-20", "Giao gói", "Chủ sở hữu phê duyệt gói cuối"),
        ("W6-05/W7-07", "Khóa học ngoài phạm vi", "OUT_OF_SCOPE; không suy diễn đã hoàn thành"),
        ("W10–W12", "Companion", "Theo dõi trách nhiệm tại Meterproof"),
    ]
    for idx, (ident, item, action) in enumerate(pending, start=1):
        for cell, value in zip(gaps.rows[idx].cells, (ident, item, "PENDING", "—", action)):
            set_cell(cell, value)
    for row in document.tables[6].rows[1:]:
        set_cell(row.cells[2], "OUT_OF_SCOPE trong DataForge; trách nhiệm companion Meterproof.")
        set_cell(row.cells[3], "Không suy diễn companion đã hoàn thành.")
    document.save(target)


def export_pdf(docx_path: Path, pdf_path: Path) -> str:
    app = win32com.client.DispatchEx("Word.Application")
    app.Visible = False
    app.DisplayAlerts = 0
    try:
        version = app.Version
        document = app.Documents.Open(str(docx_path.resolve()), ReadOnly=True)
        try:
            document.ExportAsFixedFormat(str(pdf_path.resolve()), 17)
        finally:
            document.Close(False)
    finally:
        app.Quit()
    if not pdf_path.exists() or pdf_path.stat().st_size == 0:
        raise ValueError("Word PDF export failed")
    return str(version)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--input-sha", required=True)
    parser.add_argument("--v1", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--node", required=True)
    args = parser.parse_args()
    revision = args.input_sha
    if git("rev-parse", f"{revision}^{{commit}}") != revision:
        raise ValueError("input must be a full immutable commit SHA")
    generator = git("rev-parse", "HEAD")
    if git("status", "--porcelain", "--untracked-files=no"):
        raise ValueError("generator checkout has tracked changes")
    if args.output.exists():
        raise FileExistsError("output must be a new directory; never replace an existing package")
    coverage = subprocess.run(["git", "show", f"{revision}:docs/SYLLABUS_COVERAGE.md"],
                              capture_output=True, check=True, text=True, encoding="utf-8").stdout
    rows = parse_coverage(coverage, revision)
    args.output.mkdir(parents=True)
    ledger_path = args.output / "ledger.json"
    all_rows = with_goal(rows, revision) + other_scopes(args.v1 / TEMPLATE_XLSX, rows, revision)
    ledger_path.write_text(json.dumps(serialise(all_rows), ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    archive_commit(revision, args.output / "03_Code_DataForge")
    code = args.output / "03_Code_DataForge"
    (code / "RUN.md").write_text("# Offline replay example\n\nSee the offline quickstart in README.md. "
                                  "Python 3.11 is required; no credentials or containers are needed.\n", encoding="utf-8")
    (code / "STRUCTURE.md").write_text("# Source snapshot\n\nThis directory is a tracked-file Git archive of "
                                        f"`{revision}` plus this file and RUN.md. See README.md for navigation.\n", encoding="utf-8")
    docs = args.output / "04_TaiLieu"
    docs.mkdir()
    selected = ("docs/SYLLABUS_COVERAGE.md", "docs/EVIDENCE_INDEX.md", "docs/metric_contract.md",
                "docs/modeling/bus_matrix.md", "docs/process/rubric_crosswalk.md", "docs/finops/cost_design.md")
    for name in selected:
        source = code / name
        dest = docs / name.removeprefix("docs/")
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(source, dest)
    images = copy_historical_images(args.v1, args.output)
    image_path = args.output / "image_provenance.json"
    image_path.write_text(json.dumps(images, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    workbook = args.output / TEMPLATE_XLSX
    subprocess.run([args.node, str(Path(__file__).with_name("workbook.mjs")),
                    str(args.v1 / TEMPLATE_XLSX), str(ledger_path), str(workbook), str(image_path)], check=True)
    totals, groups = workbook_rows(workbook)
    docx_path = args.output / TEMPLATE_DOCX
    build_docx(args.v1 / TEMPLATE_DOCX, docx_path, groups, revision,
               {row.id: record for row, record in zip(rows, serialise(rows))})
    pdf = args.output / TEMPLATE_DOCX.replace(".docx", ".pdf")
    word_version = export_pdf(docx_path, pdf)
    lines = ["# DRAFT — Gói mentor W1–W9", "", f"Nguồn code: `{revision}`; generator: `{generator}`.",
             "", "Tổng từ sheet 02; GOAL-OBJ và deliverable/checkpoint đếm riêng:", ""]
    lines.extend(f"- {key}: {totals[key]}" for key in STAT_ORDER)
    lines += ["", "Soak, unit cost, xác nhận khóa học, mentor và domain HR còn chờ. Không gửi gói này.",
              "W10–W12 / Capstone ngoài phạm vi DataForge; xem https://github.com/Dat071104/Meterproof.", ""]
    (args.output / "00_README.md").write_text("\n".join(lines), encoding="utf-8")
    human = """# Thanh ghi việc cần xác nhận — DRAFT

- H-5 / W3-05: giữ miễn ảnh đã được đồng ý và bằng chứng SQL/schema thay thế; Desktop refresh/DAX chưa kiểm chứng.
- W8-01: chờ receipt laptop của chủ sở hữu với preflight 6,144 MiB; không hạ ngưỡng.
- H-7 / W7-08: demo trực tiếp và xác nhận mentor; H-9: receipt drill và tìm 11 alert lịch sử.
- H-11: chủ sở hữu review ADR; H-13: bài SQL có mentor chấm; H-14: xác nhận sáu khóa học còn NOT_RUN.
- H-17: mentor review RFC; H-18 / GOAL-OBJ: quyết định domain HR hoặc phạm vi commerce.
- H-21: xác nhận bằng văn bản về GCP, synthetic và change-seq; H-20: phê duyệt gửi gói cuối.
- W6-05 và W7-07 giữ OUT_OF_SCOPE. W10–W12 / Capstone là trách nhiệm companion, không tính hoàn thành ở DataForge.
"""
    (args.output / "HUMAN_EVIDENCE_PENDING.md").write_text(human, encoding="utf-8")
    env = dict(os.environ, PYTHONPATH=str(code / "src"))
    smoke = subprocess.run([sys.executable, "-c",
        "from dataforge.cdc_reference import dedupe_cdc_events; e={'order_id':'example','source_lsn':1,'transaction_order':1}; assert len(dedupe_cdc_events([e,e]))==1"],
        cwd=code, env=env, capture_output=True, text=True)
    if smoke.returncode:
        raise RuntimeError(f"archived offline quickstart failed: {smoke.stderr}")
    image_map = {record["path"]: record for record in images}
    records = []
    for path in sorted(args.output.rglob("*")):
        if not path.is_file():
            continue
        relative = path.relative_to(args.output).as_posix()
        image = image_map.get(relative)
        if image:
            source, source_revision, transform = f"v1/02_BangChung/{image['original']}", "21a0bef", image["transform"]
            source_date = image["date"]
        elif path.is_relative_to(code):
            source, source_revision, transform = path.relative_to(code).as_posix(), revision, "git archive"
            source_date = "revision date"
            if path.name in {"RUN.md", "STRUCTURE.md"}:
                source, source_revision, transform = "generated", generator, "generator output"
        elif path.is_relative_to(docs):
            source, source_revision, transform = "docs/" + path.relative_to(docs).as_posix(), revision, "byte copy"
            source_date = "revision date"
        elif path.name in {TEMPLATE_DOCX, TEMPLATE_XLSX}:
            source, source_revision, transform, source_date = "v1/" + path.name, "21a0bef", "template edited", "2026-11-23"
        else:
            source, source_revision, transform, source_date = "generated", generator, "generator output", "generation time"
        records.append({"path": relative, "sha256": digest(path), "source": source,
                        "source_revision": source_revision, "source_date": source_date, "transform": transform})
    (args.output / "DRAFT_MANIFEST.json").write_text(json.dumps({
        "status": "DRAFT_INCOMPLETE", "input_sha": revision, "generator_sha": generator,
        "template_docx_sha256": digest(args.v1 / TEMPLATE_DOCX),
        "template_xlsx_sha256": digest(args.v1 / TEMPLATE_XLSX), "word_version": word_version,
        "reason": "PDF rendering, separate secret scan and complete payload validation required",
        "files": records,
    }, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
