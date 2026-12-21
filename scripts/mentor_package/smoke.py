"""One-page DOCX -> PDF smoke check on the chosen backend (Word COM)."""

from __future__ import annotations

import argparse
import json
import platform
import sys
from pathlib import Path

from scripts.mentor_package.pdf_backend import export_pdf, pdf_page_count, render_pdf_pages


def run_smoke(work_dir: Path) -> dict[str, object]:
    import docx as docx_module
    import pymupdf
    from docx import Document
    from openpyxl import __version__ as openpyxl_version

    work_dir.mkdir(parents=True, exist_ok=True)
    docx_path = work_dir / "smoke_one_page.docx"
    pdf_path = work_dir / "smoke_one_page.pdf"
    document = Document()
    document.add_heading("Kiểm tra DOCX → PDF một trang", level=1)
    document.add_paragraph(
        "Bản nháp thử nghiệm tiếng Việt: Ă Â Đ Ê Ô Ơ Ư á à ả ã ạ ế ề ể ễ ệ "
        "ố ồ ổ ỗ ộ ớ ờ ở ỡ ợ ứ ừ ử ữ ự."
    )
    document.save(docx_path)
    export = export_pdf(docx_path, pdf_path)
    pages = pdf_page_count(pdf_path)
    rendered = render_pdf_pages(pdf_path, work_dir / "pages", dpi=72)
    if pages != 1:
        raise ValueError(f"one-page smoke expected 1 page, got {pages}")
    return {
        "backend": export,
        "python": sys.version.split()[0],
        "python_executable": sys.executable,
        "platform": platform.platform(),
        "pages": pages,
        "pdf_bytes": pdf_path.stat().st_size,
        "rendered": rendered,
        "python_docx": getattr(docx_module, "__version__", ""),
        "openpyxl": openpyxl_version,
        "pymupdf": pymupdf.__version__,
        "status": "PASS",
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--work-dir", required=True, type=Path)
    parser.add_argument("--result", type=Path)
    args = parser.parse_args()
    result = run_smoke(args.work_dir)
    text = json.dumps(result, ensure_ascii=False, indent=2)
    if args.result:
        args.result.parent.mkdir(parents=True, exist_ok=True)
        args.result.write_text(text + "\n", encoding="utf-8")
    print(text)


if __name__ == "__main__":
    main()
