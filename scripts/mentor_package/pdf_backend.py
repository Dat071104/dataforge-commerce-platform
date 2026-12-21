"""Word COM PDF export and PyMuPDF page rendering for the mentor package."""

from __future__ import annotations

import platform
import sys
from pathlib import Path


def export_pdf(docx_path: Path, pdf_path: Path) -> dict[str, str]:
    """Export DOCX to PDF with Word COM ExportAsFixedFormat (format 17)."""
    import win32com.client

    if not docx_path.is_file():
        raise FileNotFoundError(docx_path)
    if pdf_path.exists():
        pdf_path.unlink()
    app = win32com.client.DispatchEx("Word.Application")
    app.Visible = False
    app.DisplayAlerts = 0
    try:
        version = str(app.Version)
        build = str(getattr(app, "Build", ""))
        document = app.Documents.Open(str(docx_path.resolve()), ReadOnly=True)
        try:
            document.ExportAsFixedFormat(str(pdf_path.resolve()), 17)
        finally:
            document.Close(False)
    finally:
        app.Quit()
    if not pdf_path.exists() or pdf_path.stat().st_size == 0:
        raise ValueError("Word PDF export failed")
    return {
        "pdf_backend": "Word COM ExportAsFixedFormat (17)",
        "word_version": version,
        "word_build": build,
        "python": sys.version.split()[0],
        "platform": platform.system(),
    }


def pdf_page_count(pdf_path: Path) -> int:
    import pymupdf

    with pymupdf.open(pdf_path) as document:
        return int(document.page_count)


def render_pdf_pages(pdf_path: Path, render_dir: Path, dpi: int = 110) -> list[dict[str, object]]:
    import pymupdf

    render_dir.mkdir(parents=True, exist_ok=True)
    results = []
    with pymupdf.open(pdf_path) as document:
        for index, page in enumerate(document, start=1):
            output = render_dir / f"page-{index:02d}.png"
            pixmap = page.get_pixmap(dpi=dpi)
            pixmap.save(output)
            results.append(
                {
                    "page": index,
                    "png": output.name,
                    "width": int(pixmap.width),
                    "height": int(pixmap.height),
                    "text_chars": len(page.get_text()),
                }
            )
    return results
