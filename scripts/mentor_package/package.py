"""Pure helpers for the draft mentor package: ledger summaries, README and manifest."""

from __future__ import annotations

import hashlib
import re
from collections.abc import Iterable
from pathlib import Path
from urllib.parse import unquote

from scripts.mentor_package.ledger import (
    COMPANION_URL,
    COURSE_IDS,
    PLANNED_FINAL_DATE,
    STAT_ORDER,
    Row,
    scope_summary,
)

STATUS_LABELS = {
    "MET": "MET",
    "PARTIAL": "PARTIAL",
    "NOT_RUN": "NOT_RUN",
    "MENTOR_CONFIRMATION_PENDING": "Chờ mentor",
    "OUT_OF_SCOPE": "Out of scope",
}
SUMMARY_ROWS = (
    ("W1-W7", "W1–W7 ({count} ID)", "W1–W7"),
    ("W8", "W8 ({count} ID)", "W8"),
    ("W9", "W9 ({count} ID)", "W9"),
    ("TOTAL", "**Tổng {count} ID**", "total"),
    ("MILESTONE", "Deliverable / checkpoint ({count})", None),
)

HUMAN_REGISTER = (
    {
        "id": "H-5 / W3-05",
        "status": "MET",
        "action": (
            "H-5 hoàn tất 21/12/2026: Desktop refresh/DAX đã kiểm chứng 24/24 control "
            "(All + HCM RLS, delta 0) cùng 5 ảnh thật; không yêu cầu lại ảnh đã miễn."
        ),
        "planned": "24/12/2026",
    },
    {
        "id": "W8-01",
        "status": "PARTIAL",
        "action": "Receipt laptop của chủ sở hữu với preflight 6,144 MiB; không hạ ngưỡng.",
        "planned": "24/12/2026",
    },
    {
        "id": "H-7 / W7-08",
        "status": "MENTOR_CONFIRMATION_PENDING",
        "action": "Demo trực tiếp và xác nhận/feedback của mentor.",
        "planned": "24/12/2026",
    },
    {
        "id": "H-9 / W7-02",
        "status": "PARTIAL",
        "action": "Receipt drill và tìm 11 alert lịch sử còn chờ xác nhận.",
        "planned": "24/12/2026",
    },
    {
        "id": "W7-06",
        "status": "PARTIAL",
        "action": "Báo cáo soak 14 ngày cuối và drill sau M8.3; không pre-write kết quả.",
        "planned": "24/12/2026",
    },
    {
        "id": "H-11",
        "status": "PENDING",
        "action": "Chủ sở hữu review ADR; trạng thái kỹ thuật Accepted tách khỏi review.",
        "planned": "24/12/2026",
    },
    {
        "id": "H-13 / W3-07",
        "status": "MENTOR_CONFIRMATION_PENDING",
        "action": "Bài SQL 60 phút có chấm điểm và review checkpoint GĐ1.",
        "planned": "24/12/2026",
    },
    {
        "id": "H-14",
        "status": "NOT_RUN",
        "action": (
            "Xác nhận khóa học kèm bằng chứng cho " + ", ".join(COURSE_IDS) + "; các ID này "
            "giữ NOT_RUN cho tới khi được xác nhận."
        ),
        "planned": "24/12/2026",
    },
    {
        "id": "H-17 / W9-07",
        "status": "MENTOR_CONFIRMATION_PENDING",
        "action": "Mentor review RFC-001 và trả lời 5 câu hỏi §11.",
        "planned": "24/12/2026",
    },
    {
        "id": "H-18 / GOAL-OBJ",
        "status": "PARTIAL",
        "action": "Mentor quyết định domain HR hoặc chấp nhận phạm vi commerce synthetic.",
        "planned": "24/12/2026",
    },
    {
        "id": "H-21",
        "status": "PENDING",
        "action": (
            "Xác nhận bằng văn bản về GCP, dữ liệu synthetic và change-seq; các hàng liên quan "
            "giữ trạng thái hiện tại kèm pending."
        ),
        "planned": "24/12/2026",
    },
    {
        "id": "W9-04",
        "status": "PARTIAL",
        "action": (
            "Quan sát expiry đúng đối tượng lịch sử và bảng/partition có ngày; không suy diễn "
            "từ ngày trôi qua."
        ),
        "planned": "24/12/2026",
    },
    {
        "id": "H-20",
        "status": "PENDING",
        "action": "Chủ sở hữu phê duyệt gói cuối đã kiểm toán trước khi gửi mentor.",
        "planned": "sau 24/12/2026",
    },
    {
        "id": "W6-05 / W7-07",
        "status": "OUT_OF_SCOPE",
        "action": "Giữ OUT_OF_SCOPE theo F13; không suy diễn đã hoàn thành.",
        "planned": "không áp dụng",
    },
    {
        "id": "W10–W12 / Capstone",
        "status": "OUT_OF_SCOPE",
        "action": (
            "Ngoài phạm vi DataForge; trách nhiệm companion Meterproof "
            f"({COMPANION_URL}), chỉ nêu trạng thái có bằng chứng của companion."
        ),
        "planned": "không áp dụng",
    },
)


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def status_cells(values: dict[str, int]) -> list[str]:
    return [str(int(values.get(key, 0))) for key in STAT_ORDER]


def summary_table_counts(all_rows: list[Row]) -> dict[str, dict[str, int]]:
    summary = scope_summary(all_rows)
    result = {
        "W1-W7": summary["syllabus"]["W1–W7"],
        "W8": summary["syllabus"]["W8"],
        "W9": summary["syllabus"]["W9"],
        "TOTAL": summary["syllabus"]["total"],
        "MILESTONE": summary["deliverable_checkpoint"],
    }
    return result


def render_status_table(all_rows: list[Row]) -> str:
    table_counts = summary_table_counts(all_rows)
    lines = [
        "| Phạm vi | MET | PARTIAL | NOT_RUN | Chờ mentor | Out of scope | Tổng |",
        "|---|---:|---:|---:|---:|---:|---:|",
    ]
    for key, label, _ in SUMMARY_ROWS:
        values = table_counts[key]
        count = sum(values.values())
        cells = status_cells(values)
        lines.append(
            "| " + label.format(count=count) + " | " + " | ".join(cells) + f" | {count} |"
        )
    return "\n".join(lines)


def parse_status_table(markdown: str) -> dict[str, dict[str, int]]:
    """Parse the generated status table back from README or docx summary text."""
    parsed: dict[str, dict[str, int]] = {}
    for line in markdown.splitlines():
        if not line.startswith("|") or line.startswith("|---"):
            continue
        cells = [cell.strip().strip("*").strip() for cell in line.strip().strip("|").split("|")]
        if len(cells) != 7 or cells[0] in {"Phạm vi", ""}:
            continue
        label = cells[0]
        if label.startswith("W1–W7"):
            key = "W1-W7"
        elif label.startswith("W8 ("):
            key = "W8"
        elif label.startswith("W9 ("):
            key = "W9"
        elif label.startswith("Tổng"):
            key = "TOTAL"
        elif label.startswith("Deliverable / checkpoint"):
            key = "MILESTONE"
        else:
            raise ValueError(f"unknown summary row: {label}")
        if key in parsed:
            raise ValueError(f"duplicate summary row: {key}")
        try:
            values = {status: int(cells[index + 1]) for index, status in enumerate(STAT_ORDER)}
            total = int(cells[6])
        except ValueError as error:
            raise ValueError(f"non-numeric summary row: {label}") from error
        if sum(values.values()) != total:
            raise ValueError(f"summary row total mismatch: {label}")
        parsed[key] = {"statuses": values, "total": total}
    if set(parsed) != {key for key, _, _ in SUMMARY_ROWS}:
        raise ValueError("status table is missing required rows")
    return parsed


def assert_status_table_matches(markdown: str, expected: dict[str, dict[str, int]], name: str) -> None:
    parsed = parse_status_table(markdown)
    for key, values in expected.items():
        row = parsed[key]
        if row["statuses"] != values or row["total"] != sum(values.values()):
            raise ValueError(f"{name} status counts do not match sheet 02: {key}")


def render_human_register(draft_display: str = "21/12/2026") -> str:
    lines = [
        "# Thanh ghi việc cần xác nhận — BẢN NHÁP (DRAFT)",
        "",
        f"Ngày nháp: {draft_display}. Chủ sở hữu/người thực hiện không tự liên hệ mentor hoặc gửi "
        "gói; chỉ chủ sở hữu phê duyệt (H-20) sau khi gói cuối được kiểm toán.",
        "",
        "| ID | Trạng thái | Việc cần làm / pending | Dự kiến |",
        "|---|---|---|---|",
    ]
    for entry in HUMAN_REGISTER:
        lines.append(
            f"| {entry['id']} | {entry['status']} | {entry['action']} | {entry['planned']} |"
        )
    lines += [
        "",
        "- W6-05 và W7-07 giữ OUT_OF_SCOPE. W10–W12/Capstone là OUT_OF_SCOPE trong DataForge, "
        f"trách nhiệm companion [Meterproof]({COMPANION_URL}); chỉ nêu trạng thái companion "
        "có bằng chứng, không tính là MET của DataForge.",
        "- Trạng thái soak/human-dependent giữ nguyên và ghi pending với ngày dự kiến "
        f"{PLANNED_FINAL_DATE}; không pre-write kết quả soak 14 ngày, drill, mentor, khóa học "
        "hay Desktop.",
        "",
    ]
    return "\n".join(lines)


def render_evidence_index(selected_docs: list[dict[str, str]], images: list[dict[str, str]],
                          input_short: str, input_date: str) -> str:
    lines = [
        "# Evidence index v2 — BẢN NHÁP",
        "",
        f"- Nguồn code đã ghim: `{input_short}` ({input_date}); toàn bộ hash ở `DRAFT_MANIFEST.json`.",
        "- `04_TaiLieu/` (không gồm `history_v1/`) là bản sao nguyên văn từ `03_Code_DataForge/docs/` "
        "tại cùng revision.",
        "- `04_TaiLieu/history_v1/` là tài liệu lịch sử v1 (21a0bef, 23/11/2026), giữ nguyên "
        "revision gốc; không đại diện trạng thái hiện tại.",
        "- Ảnh trong `02_BangChung/` là bằng chứng lịch sử v1 (18–21/11/2026), tên `_REAL` / "
        "`_RENDERED`; nguồn và hash ở `image_provenance.json` và sheet 09.",
        "",
        "## Tài liệu v2 (từ nguồn đã ghim)",
        "",
        "| File | Nguồn | Revision | SHA-256 |",
        "|---|---|---|---|",
    ]
    for item in selected_docs:
        lines.append(
            f"| `{item['path']}` | `{item['source']}` | `{input_short}` | `{item['sha256']}` |"
        )
    lines += [
        "",
        "## Ảnh lịch sử v1",
        "",
        "| File | Nguồn v1 | Loại | Ngày | SHA-256 |",
        "|---|---|---|---|---|",
    ]
    for record in images:
        lines.append(
            f"| `{record['path']}` | `v1/02_BangChung/{record['original']}` | "
            f"{record['kind']} | {record['date']} | `{record['sha256']}` |"
        )
    lines.append("")
    return "\n".join(lines)


def extract_markdown_links(text: str) -> list[str]:
    return [target for _, target in re.findall(r"\[([^\]]+)\]\(([^)]+)\)", text)]


def missing_relative_links(text: str, source_dir: Path, repo_root: Path) -> list[str]:
    missing = []
    root = repo_root.resolve()
    for target in extract_markdown_links(text):
        if not target or target.startswith("#"):
            continue
        if re.match(r"^[a-zA-Z][a-zA-Z0-9+.-]*:", target):
            continue
        clean = unquote(target.split("#", 1)[0])
        if not clean:
            continue
        candidate = (source_dir / clean).resolve()
        if not candidate.is_relative_to(root) or not candidate.exists():
            missing.append(target)
    return missing


def manifest_record(path: str, digest_value: str, source: str, source_revision: str,
                    source_date: str, transform: str) -> dict[str, str]:
    return {
        "path": path,
        "sha256": digest_value,
        "source": source,
        "source_revision": source_revision,
        "source_date": source_date,
        "transform": transform,
    }


MANIFEST_FIELDS = ("path", "sha256", "source", "source_revision", "source_date", "transform")
FORBIDDEN_PACKAGE_PARTS = frozenset({".git", ".venv", "venv", "codex", ".env", "__pycache__"})
FORBIDDEN_PACKAGE_SUFFIXES = (".pyc", ".pyo")
ABSOLUTE_LOCAL_PATH = re.compile(r"(?<![A-Za-z0-9])[A-Za-z]:\\[^\s;|,)\x22']*")


def assert_packaged_path_allowed(path: str) -> None:
    """Fail closed on private directories or compiled bytecode in a package path."""
    parts = path.replace("\\", "/").split("/")
    if any(part in FORBIDDEN_PACKAGE_PARTS for part in parts):
        raise ValueError(f"forbidden path part in package manifest: {path}")
    if path.lower().endswith(FORBIDDEN_PACKAGE_SUFFIXES):
        raise ValueError(f"bytecode file in package manifest: {path}")


def assert_no_bytecode(root: Path) -> None:
    """Fail closed when a packaged tree contains __pycache__ or compiled bytecode."""
    offenders = []
    for path in root.rglob("*"):
        if path.is_dir() and path.name == "__pycache__":
            offenders.append(path.relative_to(root).as_posix() + "/")
        elif path.is_file() and path.suffix.lower() in FORBIDDEN_PACKAGE_SUFFIXES:
            offenders.append(path.relative_to(root).as_posix())
    if offenders:
        raise ValueError(f"bytecode found in packaged tree: {sorted(offenders)[:5]}")


def _sanitise_absolute_path(match: re.Match[str]) -> str:
    segments = [part for part in match.group(0).replace("\\", "/").split("/") if part]
    rest = segments[1:]
    lowered = [part.lower() for part in rest]
    if "data_engineer" in lowered:
        tail = rest[lowered.index("data_engineer") + 1:]
        if tail and tail[0].lower() == "dataforge":
            inner = "/".join(tail[1:])
            return f"<REPO_ROOT>/{inner}" if inner else "<REPO_ROOT>"
        inner = "/".join(tail)
        return f"<LOCAL_WORKDIR>/{inner}" if inner else "<LOCAL_WORKDIR>"
    inner = "/".join(rest)
    return f"<LOCAL_PATH>/{inner}" if inner else "<LOCAL_PATH>"


def sanitise_local_paths(text: str) -> str:
    """Replace absolute local machine paths with repo-relative or generic placeholders."""
    return ABSOLUTE_LOCAL_PATH.sub(_sanitise_absolute_path, text)


def find_absolute_local_paths(text: str) -> list[str]:
    return ABSOLUTE_LOCAL_PATH.findall(text)


def assert_no_absolute_local_paths(values: Iterable[str], context: str) -> None:
    for value in values:
        hits = find_absolute_local_paths(value)
        if hits:
            raise ValueError(f"absolute local path in {context}: {hits[:3]}")


def validate_manifest_files(files: list[dict[str, str]]) -> None:
    if not files:
        raise ValueError("manifest has no packaged files")
    seen: set[str] = set()
    for record in files:
        for field in MANIFEST_FIELDS:
            value = record.get(field)
            if not isinstance(value, str) or not value:
                raise ValueError(f"manifest record missing {field}: {record.get('path')}")
        if not re.fullmatch(r"[0-9a-f]{64}", record["sha256"]):
            raise ValueError(f"invalid sha256: {record['path']}")
        assert_packaged_path_allowed(record["path"])
        if record["path"] in seen:
            raise ValueError(f"duplicate manifest path: {record['path']}")
        seen.add(record["path"])
    if list(record["path"] for record in files) != sorted(seen):
        raise ValueError("manifest files are not sorted by path")
