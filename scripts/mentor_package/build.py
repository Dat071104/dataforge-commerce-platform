"""Build a DRAFT mentor package v2 from pinned, immutable inputs.

The generator never modifies the v1 package or tracked repository files, and writes
all generated binaries only to the explicit external output directory.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import struct
import subprocess
import sys
import tarfile
from datetime import date
from pathlib import Path

from scripts.mentor_package.docx_build import build_docx, extract_docx_summary_counts
from scripts.mentor_package.ledger import (
    COMPANION_URL,
    COURSE_IDS,
    DRAFT_DATE,
    Row,
    counts,
    milestone_rows,
    parse_coverage,
    parse_coverage_summary,
    scope_summary,
    serialise,
    validate_rows,
    with_goal,
)
from scripts.mentor_package.package import (
    FORBIDDEN_PACKAGE_PARTS,
    HUMAN_REGISTER,
    assert_no_absolute_local_paths,
    assert_no_bytecode,
    assert_status_table_matches,
    manifest_record,
    render_evidence_index,
    render_human_register,
    render_status_table,
    sanitise_local_paths,
    sha256_bytes,
    sha256_file,
    summary_table_counts,
    validate_manifest_files,
)
from scripts.mentor_package.pdf_backend import export_pdf, pdf_page_count, render_pdf_pages
from scripts.mentor_package.workbook import edit_workbook, read_milestone_requirements

REPO_ROOT = Path(__file__).resolve().parents[2]
SCRIPT_DIR = Path(__file__).resolve().parent
TEMPLATE_DOCX = "00_BaoCao_TongHop_Syllabus_W1-W9.docx"
TEMPLATE_XLSX = "01_BaoCao_TienDo_TongHop_W1-W9_DataForge.xlsx"
V1_REVISION = "21a0bef933fc6b9a578326a4640521b5881c146d"
V1_DATE = "2026-11-23"
EXPECTED_IMAGE_COUNT = 54
SELECTED_DOCS = (
    "docs/SYLLABUS_COVERAGE.md",
    "docs/EVIDENCE_INDEX.md",
    "docs/ENGINEERING_DECISIONS.md",
    "docs/architecture.md",
    "docs/metric_contract.md",
    "docs/MODELING_DECISIONS.md",
    "docs/modeling/bus_matrix.md",
    "docs/modeling/bus_matrix_diagram.md",
    "docs/modeling/normalization_walkthrough.md",
    "docs/process/rubric_crosswalk.md",
    "docs/finops/cost_design.md",
    "docs/finops/unit_costs.md",
    "docs/incremental/backfill.md",
    "docs/incremental/updated_at_vs_change_seq.md",
    "docs/lakehouse/format_lab.md",
    "docs/cloud/week6/final_report.md",
    "docs/week8/README.md",
    "docs/week8/adr_cdc_streaming.md",
    "docs/ops/soak/runbook.md",
    "docs/ops/soak/demo_script.md",
    "docs/releases/v1.0-local.md",
    "docs/releases/v1.0.0-platform.md",
    "docs/evidence/m5/soak_day0_day1.md",
    "docs/evidence/m6/unit_costs.json",
)
FORBIDDEN_PARTS = FORBIDDEN_PACKAGE_PARTS
OFFLINE_ENTRY_CODE = (
    "from dataforge.cdc_reference import dedupe_cdc_events; "
    "e={'order_id':'example','source_lsn':1,'transaction_order':1}; "
    "assert len(dedupe_cdc_events([e,e])) == 1; "
    "print('Replay deduplicated: 2 events -> 1')"
)


def run_offline_entrypoint(code: Path,
                           entry_code: str = OFFLINE_ENTRY_CODE) -> subprocess.CompletedProcess[str]:
    """Run the offline quickstart on a packaged tree without writing bytecode into it."""
    environment = dict(os.environ, PYTHONPATH="src", PYTHONDONTWRITEBYTECODE="1")
    return subprocess.run(
        [sys.executable, "-B", "-c", entry_code], cwd=code, env=environment,
        capture_output=True, text=True, encoding="utf-8",
    )


def git(*args: str) -> str:
    return subprocess.run(
        ["git", *args], cwd=REPO_ROOT, check=True, capture_output=True, text=True,
        encoding="utf-8",
    ).stdout.strip()


def git_bytes(*args: str) -> bytes:
    return subprocess.run(["git", *args], cwd=REPO_ROOT, check=True, capture_output=True).stdout


def git_file(revision: str, path: str) -> bytes:
    return git_bytes("show", f"{revision}:{path}")


def archive_commit(revision: str, destination: Path) -> int:
    destination.parent.mkdir(parents=True, exist_ok=True)
    temporary = destination.parent / (destination.name + ".archive.tmp")
    try:
        subprocess.run(
            ["git", "archive", "--format=tar", f"--output={temporary}", revision],
            cwd=REPO_ROOT, check=True,
        )
        destination.mkdir(parents=True)
        with tarfile.open(temporary) as archive:
            members = archive.getmembers()
            for member in members:
                if not member.isfile() and not member.isdir():
                    raise ValueError(f"unsupported archive member: {member.name}")
                parts = Path(member.name).parts
                if any(part in FORBIDDEN_PARTS for part in parts):
                    raise ValueError(f"forbidden archive member: {member.name}")
                target = (destination / member.name).resolve()
                if not target.is_relative_to(destination.resolve()):
                    raise ValueError("archive path escapes destination")
            archive.extractall(destination, filter="data")
    finally:
        if temporary.exists():
            temporary.unlink()
    file_count = sum(1 for path in destination.rglob("*") if path.is_file())
    expected_files = [name for name in git("ls-tree", "-r", "--name-only", "-z", revision).split("\0")
                      if name]
    if file_count != len(expected_files):
        raise ValueError(f"archive file count {file_count} != tracked files {len(expected_files)}")
    for name in expected_files:
        parts = Path(name).parts
        if any(part in FORBIDDEN_PARTS for part in parts):
            raise ValueError(f"forbidden tracked path in archive: {name}")
    return file_count


def copy_historical_images(v1: Path, output: Path) -> list[dict[str, str]]:
    from openpyxl import load_workbook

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
        observed = row[7]
        if hasattr(observed, "strftime"):
            observed = observed.strftime("%Y-%m-%d")
        records.append(
            {
                "original": str(original),
                "path": target.relative_to(output).as_posix(),
                "sha256": sha256_file(target),
                "source_sha256": sha256_file(source),
                "kind": kind,
                "source_reference": sanitise_local_paths(str(row[5] or "unknown")),
                "date": str(observed or "unknown"),
                "source_revision": V1_REVISION,
                "transform": (
                    f"byte-for-byte copy; historical v1 (21a0bef, {V1_DATE}); "
                    f"v1 may document earlier masking or padding; kind: {kind}"
                ),
            }
        )
    if len(records) != EXPECTED_IMAGE_COUNT or len({r["path"] for r in records}) != EXPECTED_IMAGE_COUNT:
        raise ValueError("expected 54 uniquely catalogued historical images")
    if len(list(destination.glob("*.png"))) != EXPECTED_IMAGE_COUNT:
        raise ValueError("unexpected image count in output")
    return records


def render_run_md(input_sha: str, input_date: str) -> str:
    short = input_sha[:7]
    return f"""# Chạy lại nguồn DataForge — 03_Code_DataForge (BẢN NHÁP v2)

- Nguồn: Git archive của `{input_sha}` ({input_date}); chỉ file tracked, không có `.git`, venv,
  credential hay thư mục run private.
- Yêu cầu: Python 3.11 (>=3.11,<3.14). Entry point offline dưới đây không cần cài package,
  container hay cloud credential.
- Hai file `RUN.md` và `STRUCTURE.md` do generator tạo (không nằm trong Git archive).

## Entry point offline (đã được generator chạy trên đúng archive này)

```powershell
$env:PYTHONPATH = 'src'
python -c "from dataforge.cdc_reference import dedupe_cdc_events; e={{'order_id':'example','source_lsn':1,'transaction_order':1}}; assert len(dedupe_cdc_events([e,e])) == 1; print('Replay deduplicated: 2 events -> 1')"
```

Kỳ vọng: in ra `Replay deduplicated: 2 events -> 1` và exit 0. Kết quả chạy thật được ghi trong
`DRAFT_MANIFEST.json` (`offline_entrypoint_check`). Đây là kiểm tra hợp đồng replay thuần Python,
không phải chạy streaming stack.

## Bộ test đầy đủ (không chạy bởi generator; cần cài dependencies)

Từ thư mục `03_Code_DataForge`, tạo venv Python 3.11 ngoài gói và cài theo lock của repo:

```powershell
python -m venv .venv
.\\.venv\\Scripts\\python.exe -m pip install -e ".[dev,powerbi,gcp]"
$env:RUN_POSTGRES_TESTS = '0'
.\\.venv\\Scripts\\python.exe -m pytest -q tests dashboards/P5/tests
.\\\\.venv\\\\Scripts\\\\ruff.exe check src tests scripts dashboards/P5
```

Bản nháp này chỉ ghi lệnh tham chiếu từ repo; không tuyên bố bộ test đầy đủ đã chạy trong gói.

## Đọc thêm

- `README.md`: tổng quan, offline quickstart, giới hạn.
- `docs/EVIDENCE_INDEX.md`: phân loại nguồn local/CI/live lịch sử.
- `docs/SYLLABUS_COVERAGE.md`: nguồn trạng thái 57 ID đã ghim `{short}`.
- `docs/process/rubric_crosswalk.md`: đối chiếu rubric M/P.
"""


def render_structure_md(code: Path, input_sha: str, input_date: str) -> tuple[str, int]:
    top: dict[str, int] = {}
    total = 0
    for path in code.rglob("*"):
        if not path.is_file():
            continue
        relative = path.relative_to(code).as_posix()
        if relative in {"RUN.md", "STRUCTURE.md"}:
            continue
        total += 1
        key = relative.split("/")[0] if "/" in relative else "(root files)"
        top[key] = top.get(key, 0) + 1
    lines = [
        "# Cấu trúc 03_Code_DataForge — BẢN NHÁP v2",
        "",
        f"- Git archive của `{input_sha}` ({input_date}); {total} file tracked.",
        "- Không có `.git`, venv, credential, binary ngoài tài nguyên tracked của repo, hay run private.",
        "- `RUN.md` và `STRUCTURE.md` do generator tạo; mọi file khác lấy nguyên văn từ archive.",
        "",
        "## Số file theo thư mục gốc",
        "",
        "| Thư mục / nhóm | Số file |",
        "|---|---:|",
    ]
    for name in sorted(top):
        lines.append(f"| `{name}` | {top[name]} |")
    lines += [
        "",
        "## Điểm vào chính",
        "",
        "- `README.md`, `RUN.md`: quickstart và giới hạn.",
        "- `docs/SYLLABUS_COVERAGE.md`, `docs/EVIDENCE_INDEX.md`, "
        "`docs/process/rubric_crosswalk.md`.",
        "- `src/dataforge/`, `tests/`, `scripts/`, `dags/`, `dbt/`, `labs/`.",
        "- `docs/releases/v1.0-local.md`, `docs/releases/v1.0.0-platform.md`.",
        "",
    ]
    return "\n".join(lines), total


def render_readme(all_rows: list[Row], input_sha: str, generator_sha: str, draft_display: str,
                  draft_iso: str, pdf_pages: int, offline_check: dict[str, object]) -> str:
    short = input_sha[:7]
    draft_iso_str = draft_iso
    table = render_status_table(all_rows)
    return f"""# Hồ sơ nộp tổng hợp W1–W9 — BẢN NHÁP v2 (DRAFT, CHƯA GỬI MENTOR)

- Ngày lập bản nháp: {draft_display} · Nguồn code: `{input_sha}` (`{short}`, 14/12/2026).
- Generator commit: `{generator_sha}` · Gói v1 (21a0bef, 23/11/2026) chỉ giữ làm lịch sử.
- **Không gửi gói này**: kết quả soak 14 ngày cuối, drill, unit cost cuối, xác nhận của người/
  mentor và kiểm toán độc lập vẫn còn chờ (H-20).

## Bảng trạng thái (tính từ sheet 02; asserted bằng generator)

{table}

- GOAL-OBJ là một hàng riêng, trạng thái PARTIAL (`pending: H-18`); không cộng vào 57 ID.
- 12 deliverable/checkpoint đếm riêng; 4 hàng W10–W12/Capstone là OUT_OF_SCOPE trong DataForge.
- W6-05 và W7-07 giữ OUT_OF_SCOPE (F13).
- W10–W12/Capstone: trách nhiệm companion [Meterproof]({COMPANION_URL}); chỉ nêu trạng
  thái có bằng chứng của companion, không import làm MET của DataForge.
- Trạng thái từng ID lấy từ `docs/SYLLABUS_COVERAGE.md` @`{short}`; thanh ghi việc cần xác nhận
  ở `HUMAN_EVIDENCE_PENDING.md`.

## Đọc theo thứ tự

1. Báo cáo tổng hợp ({pdf_pages} trang): `00_BaoCao_TongHop_Syllabus_W1-W9.pdf`
   (bản Word `00_BaoCao_TongHop_Syllabus_W1-W9.docx`).
2. `01_BaoCao_TienDo_TongHop_W1-W9_DataForge.xlsx`: sheet 00/01/02/11 là dữ liệu v2; sheet 09
   cập nhật nguồn/hash ảnh lịch sử; các sheet 03–08 và 10 giữ nội dung lịch sử v1 (21a0bef).
3. `02_BangChung/`: 54 ảnh lịch sử v1 (18–21/11/2026), tên `_REAL` / `_RENDERED`, nguồn và hash
   ở `image_provenance.json`, sheet 09 và `DRAFT_MANIFEST.json`.
4. `03_Code_DataForge/`: Git archive track-file của `{short}`; `RUN.md` / `STRUCTURE.md` được
   làm mới. Entry point offline trong `RUN.md` đã được generator kiểm chứng trên archive:
   exit code {offline_check['exit_code']}, output `{offline_check['stdout']}`.
5. `04_TaiLieu/`: 24 tài liệu chọn lọc từ `docs/` @`{short}`; `EVIDENCE_INDEX_v2.md` là chỉ mục
   bằng chứng v2; `history_v1/` là bản sao lịch sử v1 (21a0bef, 23/11/2026), không đại diện trạng
   thái hiện tại.
6. `HUMAN_EVIDENCE_PENDING.md`, `ledger.json`, `image_provenance.json`,
   `DRAFT_MANIFEST.json` (hash nguồn/transform của mọi file trong gói).

## Thay đổi so với v1

- Thêm W8-05 (Confluent Kafka 101 / Schema Registry 101 / Flink 101): 57 ID, trạng thái NOT_RUN.
- Trạng thái và gap lấy từ `docs/SYLLABUS_COVERAGE.md` @`{short}`; v1 giữ trong
  `11_Changelog_v1_v2` khớp theo ID (W8-05 = MISSING ở v1), không khớp theo vị trí.
- Docx mục 5 mục W9-03 được đối chiếu với sheet 02: Catalog and lineage (DataHub/OpenMetadata).
- Counts ở docx bảng 1, sheet 00_TongQuan, README này và bảng summary của coverage được tính từ
  sheet-02/ledger và asserted bằng nhau; lệch nhau thì generation fail.
- Ảnh lịch sử v1 được đổi tên `_REAL` / `_RENDERED`; caption docx và sheet 09 trỏ tên mới.
- Trạng thái soak/human-dependent giữ nguyên kèm `pending: <action, ngày>`; không pre-write kết
  quả soak 14 ngày, drill, mentor, khóa học hay Desktop.
- Các template docx/xlsx giữ style; mọi file trong gói có source path/revision/ngày/transform/
  SHA-256 trong `DRAFT_MANIFEST.json`.

## Chạy lại generator (từ checkout sạch của repo)

```powershell
python -m scripts.mentor_package.smoke --work-dir <scratch-smoke>
python -m scripts.mentor_package.build --input-sha {input_sha} --v1 <v1-package-dir> --output <new-output-dir> --draft-date {draft_iso_str}
python -m pytest -q tests/reporting tests/test_m9_hygiene.py
```

- Generator từ chối input SHA không đầy đủ/không phải commit, checkout có thay đổi tracked, output
  đã tồn tại; không ghi vào thư mục v1.
- Backend PDF: Word COM ExportAsFixedFormat (17), đã chạy smoke một trang trước khi generate.

## Giới hạn

- Dữ liệu commerce là synthetic; fulfilled sales là proxy, không phải doanh thu kế toán.
- Ảnh/receipt/CI lịch sử chỉ chứng minh phạm vi ghi trong nguồn; không phải trạng thái production
  hay inventory hiện tại. Ảnh render từ file repo có nguồn trong tiêu đề/sheet 09.
- W9-04 vẫn PARTIAL (chưa quan sát expiry đúng từng đối tượng); W7-02/W7-06/W8-01 và các mục
  người/khóa học còn pending theo thanh ghi.
- Gói là bản nháp; chưa secret-scan/audit cuối trong manifest này và chưa được phép gửi.
"""


def render_human_register_checked(draft_display: str) -> str:
    text = render_human_register(draft_display)
    required = ("H-5", "W3-05", "W8-01", "6,144 MiB", "H-7", "H-9", "11 alert", "H-11",
                "H-13", "H-14", *COURSE_IDS, "H-17", "H-18", "GOAL-OBJ", "H-21", "H-20",
                "W6-05", "W7-07", "OUT_OF_SCOPE", "Meterproof")
    for token in required:
        if token not in text:
            raise ValueError(f"human register missing required item: {token}")
    if len(HUMAN_REGISTER) < 12:
        raise ValueError("human register unexpectedly short")
    return text


def classify_manifest_record(path: Path, relative: str, output: Path, code: Path, docs: Path,
                             images_by_rel: dict[str, dict[str, str]], input_sha: str,
                             input_date: str, generator_sha: str, draft_iso: str) -> dict[str, str]:
    digest_value = sha256_file(path)
    if relative in images_by_rel:
        image = images_by_rel[relative]
        return manifest_record(
            relative, digest_value, f"v1/02_BangChung/{image['original']}", V1_REVISION,
            image["date"], image["transform"],
        )
    if relative.startswith("03_Code_DataForge/"):
        inner = relative.removeprefix("03_Code_DataForge/")
        if inner in {"RUN.md", "STRUCTURE.md"}:
            return manifest_record(relative, digest_value, "generated", generator_sha, draft_iso,
                                   "generator output for frozen Git archive")
        return manifest_record(relative, digest_value, inner, input_sha, input_date,
                               f"git archive {input_sha}")
    if relative.startswith("04_TaiLieu/history_v1/"):
        inner = relative.removeprefix("04_TaiLieu/history_v1/")
        if inner == "README_HISTORY_V1.md":
            return manifest_record(relative, digest_value, "generated", generator_sha, draft_iso,
                                   "generator output describing historical v1 copies")
        return manifest_record(relative, digest_value, f"v1/04_TaiLieu/{inner}", V1_REVISION,
                               V1_DATE, "byte-for-byte copy; historical v1 (21a0bef, 23/11/2026)")
    if relative.startswith("04_TaiLieu/"):
        inner = relative.removeprefix("04_TaiLieu/")
        if inner == "EVIDENCE_INDEX_v2.md":
            return manifest_record(relative, digest_value, "generated", generator_sha, draft_iso,
                                   "generator output from selected docs and image provenance")
        return manifest_record(relative, digest_value, f"docs/{inner}", input_sha, input_date,
                               f"byte-for-byte copy from git archive {input_sha}")
    if relative == TEMPLATE_DOCX:
        return manifest_record(relative, digest_value, f"v1/{TEMPLATE_DOCX}", V1_REVISION,
                               V1_DATE, "v1 template edited to DRAFT v2; styles preserved")
    if relative == TEMPLATE_XLSX:
        return manifest_record(relative, digest_value, f"v1/{TEMPLATE_XLSX}", V1_REVISION,
                               V1_DATE, "v1 template edited: sheets 00/01/02/09 v2, sheet 11 added")
    if relative == TEMPLATE_DOCX.replace(".docx", ".pdf"):
        return manifest_record(relative, digest_value, "generated DOCX", generator_sha, draft_iso,
                               "Word COM ExportAsFixedFormat (17) from generated DOCX")
    if relative in {"ledger.json", "image_provenance.json", "00_README.md",
                    "HUMAN_EVIDENCE_PENDING.md"}:
        return manifest_record(relative, digest_value, "generated", generator_sha, draft_iso,
                               "generator output")
    raise ValueError(f"unclassified packaged file: {relative}")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--input-sha", required=True)
    parser.add_argument("--v1", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--draft-date", default=DRAFT_DATE)
    parser.add_argument("--render-dir", type=Path)
    args = parser.parse_args()
    revision = args.input_sha
    if not re.fullmatch(r"[0-9a-f]{40}", revision):
        raise ValueError("input must be a full immutable commit SHA")
    if git("rev-parse", f"{revision}^{{commit}}") != revision:
        raise ValueError("input commit does not exist")
    input_date = git("show", "-s", "--format=%cs", revision)
    generator = git("rev-parse", "HEAD")
    if not re.fullmatch(r"[0-9a-f]{40}", generator):
        raise ValueError("unable to pin generator commit")
    if git("status", "--porcelain", "--untracked-files=no"):
        raise ValueError("generator checkout has tracked changes")
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", args.draft_date):
        raise ValueError("draft date must be YYYY-MM-DD")
    draft_display = date.fromisoformat(args.draft_date).strftime("%d/%m/%Y")
    if sys.version_info[:2] != (3, 11):
        raise ValueError("Python 3.11 is required for the report generator")
    v1 = args.v1.resolve()
    output = args.output.resolve()
    if not (v1 / TEMPLATE_DOCX).is_file() or not (v1 / TEMPLATE_XLSX).is_file():
        raise FileNotFoundError("v1 template files are missing")
    if not (v1 / "04_TaiLieu").is_dir() or not (v1 / "02_BangChung").is_dir():
        raise FileNotFoundError("v1 package directories are missing")
    if output.exists():
        raise FileExistsError("output must be a new directory; never replace an existing package")
    if output == v1 or v1 in output.parents:
        raise ValueError("output must be outside the v1 package")
    template_docx_sha = sha256_file(v1 / TEMPLATE_DOCX)
    template_xlsx_sha = sha256_file(v1 / TEMPLATE_XLSX)

    coverage_bytes = git_file(revision, "docs/SYLLABUS_COVERAGE.md")
    coverage_text = coverage_bytes.decode("utf-8")
    rows = parse_coverage(coverage_text, revision)
    declared_summary = parse_coverage_summary(coverage_text)
    if declared_summary != counts(rows):
        raise ValueError("coverage summary table does not match parsed rows")
    requirements = read_milestone_requirements(v1 / TEMPLATE_XLSX)
    all_rows = [*with_goal(rows, revision), *milestone_rows(requirements, rows, revision)]
    schema = json.loads((SCRIPT_DIR / "row_schema.json").read_text(encoding="utf-8"))
    validate_rows(all_rows, schema)
    summary = scope_summary(all_rows)
    expected_table = summary_table_counts(all_rows)

    output.mkdir(parents=True)
    ledger_path = output / "ledger.json"
    ledger_path.write_text(
        json.dumps(serialise(all_rows), ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    images = copy_historical_images(v1, output)
    image_path = output / "image_provenance.json"
    image_path.write_text(
        json.dumps(images, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    images_by_rel = {item["path"]: item for item in images}

    code = output / "03_Code_DataForge"
    archived_files = archive_commit(revision, code)
    (code / "RUN.md").write_text(render_run_md(revision, input_date), encoding="utf-8")
    structure_text, structure_total = render_structure_md(code, revision, input_date)
    if structure_total != archived_files:
        raise ValueError("structure summary file count mismatch")
    (code / "STRUCTURE.md").write_text(structure_text, encoding="utf-8")
    smoke = run_offline_entrypoint(code)
    if smoke.returncode != 0:
        raise RuntimeError(f"archived offline quickstart failed: {smoke.stderr}")
    assert_no_bytecode(code)
    packaged_code_files = sum(1 for path in code.rglob("*") if path.is_file())
    if packaged_code_files != archived_files + 2:
        raise ValueError(
            f"packaged code file count {packaged_code_files} != archive {archived_files} + 2"
        )
    offline_check = {
        "command": "PYTHONPATH=src python -c <README.md offline quickstart>",
        "exit_code": smoke.returncode,
        "stdout": smoke.stdout.strip(),
    }

    docs = output / "04_TaiLieu"
    docs.mkdir()
    selected_records = []
    for name in SELECTED_DOCS:
        source = code / name
        if not source.is_file():
            raise FileNotFoundError(f"selected doc missing in archive: {name}")
        relative_doc = name.removeprefix("docs/")
        target = docs / relative_doc
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(source, target)
        selected_records.append(
            {
                "path": f"04_TaiLieu/{relative_doc}",
                "source": name,
                "sha256": sha256_file(target),
            }
        )
    history_source = v1 / "04_TaiLieu"
    history_target = docs / "history_v1"
    history_count = 0
    for source in sorted(history_source.rglob("*")):
        if not source.is_file():
            continue
        relative = source.relative_to(history_source)
        target = history_target / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(source, target)
        history_count += 1
    history_note = (
        "# Tài liệu lịch sử v1 (21a0bef, 23/11/2026)\n\n"
        f"- Bản sao nguyên văn của `04_TaiLieu/` trong gói v1 (revision `{V1_REVISION}`, "
        f"{V1_DATE}); {history_count} file.\n"
        "- Chỉ là lịch sử có ngày/revision gốc; không đại diện trạng thái hiện tại của "
        f"`{revision[:7]}`.\n"
        "- Tài liệu v2 cập nhật nằm ở thư mục cha `04_TaiLieu/` và `EVIDENCE_INDEX_v2.md`.\n"
    )
    (history_target / "README_HISTORY_V1.md").write_text(history_note, encoding="utf-8")
    (docs / "EVIDENCE_INDEX_v2.md").write_text(
        render_evidence_index(selected_records, images, revision[:7], input_date), encoding="utf-8"
    )

    xlsx_path = output / TEMPLATE_XLSX
    workbook_result = edit_workbook(
        v1 / TEMPLATE_XLSX, xlsx_path, all_rows, images, revision, generator, args.draft_date
    )
    if workbook_result["counts"] != declared_summary or workbook_result["counts"] != counts(rows):
        raise ValueError("sheet-02 counts differ from coverage summary")
    if workbook_result["groups"]["total"] != summary["syllabus"]["total"]:
        raise ValueError("sheet-02 grouped counts differ from ledger")

    docx_path = output / TEMPLATE_DOCX
    image_map = {item["original"]: item["path"] for item in images}
    docx_result = build_docx(
        v1 / TEMPLATE_DOCX, docx_path, all_rows, revision, generator, draft_display, image_map
    )
    docx_counts = extract_docx_summary_counts(docx_path)
    if docx_counts != expected_table:
        raise ValueError("docx summary counts differ from sheet 02")
    pdf_path = output / TEMPLATE_DOCX.replace(".docx", ".pdf")
    export_info = export_pdf(docx_path, pdf_path)
    pdf_pages = pdf_page_count(pdf_path)
    if args.render_dir:
        rendered = render_pdf_pages(pdf_path, args.render_dir)
        if len(rendered) != pdf_pages:
            raise ValueError("rendered page count mismatch")
    else:
        rendered = []

    readme_text = render_readme(
        all_rows, revision, generator, draft_display, args.draft_date, pdf_pages, offline_check
    )
    assert_status_table_matches(readme_text, expected_table, "README")
    (output / "00_README.md").write_text(readme_text, encoding="utf-8")
    human_text = render_human_register_checked(draft_display)
    (output / "HUMAN_EVIDENCE_PENDING.md").write_text(human_text, encoding="utf-8")

    if sha256_file(v1 / TEMPLATE_DOCX) != template_docx_sha or sha256_file(
        v1 / TEMPLATE_XLSX
    ) != template_xlsx_sha:
        raise ValueError("v1 template files changed during generation")

    assert_no_bytecode(output)
    assert_no_absolute_local_paths(
        [item["source_reference"] for item in images], "image_provenance.json"
    )
    records = []
    paths = [path for path in output.rglob("*") if path.is_file()]
    for path in sorted(paths, key=lambda item: item.relative_to(output).as_posix()):
        relative = path.relative_to(output).as_posix()
        records.append(
            classify_manifest_record(
                path, relative, output, code, docs, images_by_rel, revision, input_date,
                generator, args.draft_date,
            )
        )
    code_records = [
        record for record in records if record["path"].startswith("03_Code_DataForge/")
    ]
    if len(code_records) != archived_files + 2:
        raise ValueError(
            f"packaged code records {len(code_records)} != archive {archived_files} + 2"
        )
    validate_manifest_files(records)
    manifest = {
        "status": "DRAFT",
        "draft": True,
        "ready_to_send": False,
        "reason": (
            "Bản nháp trong thời gian soak: kết quả soak 14 ngày cuối, unit cost cuối, xác nhận "
            "người/mentor, secret scan độc lập và kiểm toán còn chờ; không gửi mentor (H-20)."
        ),
        "input_sha": revision,
        "input_short": revision[:7],
        "input_date": input_date,
        "generator_sha": generator,
        "generator_branch": git("branch", "--show-current"),
        "draft_date": args.draft_date,
        "template_docx_sha256": template_docx_sha,
        "template_xlsx_sha256": template_xlsx_sha,
        "coverage_source_sha256": sha256_bytes(coverage_bytes),
        "counts": {
            "syllabus": summary["syllabus"]["total"],
            "deliverable_checkpoint": summary["deliverable_checkpoint"],
            "later_scope": summary["later_scope"],
            "goal_status": workbook_result["goal_status"],
            "changelog_rows": workbook_result["changelog_rows"],
        },
        "packaged_file_count": len(records),
        "code_archive_files": archived_files,
        "historical_image_count": len(images),
        "selected_doc_count": len(selected_records),
        "history_v1_file_count": history_count,
        "offline_entrypoint_check": offline_check,
        "runtime": {
            "python": sys.version.split()[0],
            "pdf_backend": export_info["pdf_backend"],
            "word_version": export_info["word_version"],
            "word_build": export_info["word_build"],
            "pdf_pages": pdf_pages,
            "docx_tables": docx_result["tables"],
            "docx_paragraphs": docx_result["paragraphs"],
            "rendered_pages": len(rendered),
        },
        "files": records,
    }
    (output / "DRAFT_MANIFEST.json").write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    print(
        json.dumps(
            {
                "output": str(output),
                "input_sha": revision,
                "generator_sha": generator,
                "files": len(records),
                "pdf_pages": pdf_pages,
                "counts": manifest["counts"],
            },
            ensure_ascii=False,
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
