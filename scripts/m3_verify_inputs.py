"""Verify M2 large-seed42 input manifest and compute M3 GCS partition paths."""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import sys
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT / "src") not in sys.path:
    sys.path.insert(0, str(ROOT / "src"))

from dataforge.generator_v2.manifest import MANIFEST_NAME, manifest_sha256  # noqa: E402
from dataforge.generator_v2.schema import COMMERCE_TABLES, STATIC_TABLES  # noqa: E402

EXPECTED_CANONICAL_MANIFEST_SHA256 = (
    "3912c87f93595bd775eaa6728260962ef375e898c59c08441a7962f451074ae1"
)
STATIC_DT = "2024-01-01"
_MONTHLY_PART_RE = re.compile(r"^part-(\d{4})-(\d{2})\.csv$")
_STATIC_PART_RE = re.compile(r"^part-\d{4}\.csv$")


class InputVerificationError(ValueError):
    """Raised when an input manifest or data file fails integrity verification."""


@dataclass(frozen=True)
class VerifiedInputFile:
    table: str
    relative_path: str
    dt_partition: str
    gcs_object_path: str
    bytes: int
    physical_rows: int
    sha256: str


@dataclass(frozen=True)
class VerifiedInputPlan:
    manifest_sha256: str
    manifest_file_bytes: int
    manifest_file_sha256: str
    total_files: int
    total_data_bytes: int
    total_physical_rows: int
    total_logical_rows: int
    tables: dict[str, dict[str, int]]
    files: tuple[VerifiedInputFile, ...]


def partition_date_for_part(table: str, filename: str) -> str:
    """Map a manifested CSV filename to its deterministic ingestion dt= partition."""
    monthly = _MONTHLY_PART_RE.fullmatch(filename)
    if monthly:
        year, month = monthly.group(1), monthly.group(2)
        if not (1 <= int(month) <= 12):
            raise InputVerificationError(f"invalid month in partition filename: {filename}")
        return f"{year}-{month}-01"
    if table in STATIC_TABLES and _STATIC_PART_RE.fullmatch(filename):
        return STATIC_DT
    raise InputVerificationError(f"cannot determine dt partition for {table}/{filename}")


def _stream_file_stats(path: Path) -> tuple[int, int, str]:
    """Stream-compute (bytes, data_rows, sha256) without loading the file into memory."""
    digest = hashlib.sha256()
    size_bytes = 0
    line_count = 0
    last_byte = b""
    with path.open("rb") as handle:
        while chunk := handle.read(1024 * 1024):
            digest.update(chunk)
            size_bytes += len(chunk)
            line_count += chunk.count(b"\n")
            last_byte = chunk[-1:]
    if size_bytes > 0 and last_byte != b"\n":
        line_count += 1
    if line_count < 1:
        raise InputVerificationError(f"CSV file is missing header row: {path.name}")
    return size_bytes, line_count - 1, digest.hexdigest()


def verify_input_directory(
    source_dir: Path,
    *,
    expected_manifest_sha256: str | None = EXPECTED_CANONICAL_MANIFEST_SHA256,
    gcs_prefix_root: str = "m3/large-seed42",
) -> VerifiedInputPlan:
    """Validate canonical manifest hash and stream-verify every listed CSV file."""
    root = source_dir.resolve()
    manifest_path = root / MANIFEST_NAME
    if not manifest_path.is_file():
        raise InputVerificationError(f"manifest not found: {manifest_path}")

    manifest_raw = manifest_path.read_bytes()
    manifest_file_sha = hashlib.sha256(manifest_raw).hexdigest()
    try:
        manifest = json.loads(manifest_raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise InputVerificationError("manifest is not valid UTF-8 JSON") from exc
    if not isinstance(manifest, dict):
        raise InputVerificationError("manifest root must be a JSON object")

    computed_sha = manifest_sha256(manifest)
    recorded_sha = manifest.get("manifest_sha256")
    if not isinstance(recorded_sha, str) or recorded_sha != computed_sha:
        raise InputVerificationError("canonical manifest_sha256 mismatch")
    if expected_manifest_sha256 and computed_sha != expected_manifest_sha256:
        raise InputVerificationError(
            f"manifest_sha256 {computed_sha} != expected {expected_manifest_sha256}"
        )
    if manifest.get("dataset_class") != "synthetic" or manifest.get("domain") != "commerce":
        raise InputVerificationError("input manifest must be synthetic commerce")

    files_raw = manifest.get("files")
    tables_raw = manifest.get("tables")
    if not isinstance(files_raw, list) or not isinstance(tables_raw, dict):
        raise InputVerificationError("manifest missing files or tables metadata")

    verified_files: list[VerifiedInputFile] = []
    seen_paths: set[str] = set()
    table_observed_rows: dict[str, int] = {}

    for entry in files_raw:
        if not isinstance(entry, dict) or not isinstance(entry.get("path"), str):
            raise InputVerificationError("invalid file entry in manifest")
        rel_str = entry["path"]
        rel_path = Path(rel_str)
        if rel_path.is_absolute() or len(rel_path.parts) != 2:
            raise InputVerificationError(f"unexpected relative path layout: {rel_str}")
        table, filename = rel_path.parts
        if table not in COMMERCE_TABLES:
            raise InputVerificationError(f"unexpected commerce table: {table}")
        if rel_str in seen_paths:
            raise InputVerificationError(f"duplicate manifest file path: {rel_str}")
        seen_paths.add(rel_str)

        target = (root / rel_path).resolve()
        try:
            target.relative_to(root)
        except ValueError as exc:
            raise InputVerificationError(f"path escapes source root: {rel_str}") from exc
        if not target.is_file():
            raise InputVerificationError(f"manifest file missing on disk: {rel_str}")

        expected_bytes = entry.get("bytes")
        expected_rows = entry.get("rows")
        expected_sha = entry.get("sha256")
        if (
            not isinstance(expected_bytes, int)
            or not isinstance(expected_rows, int)
            or not isinstance(expected_sha, str)
        ):
            raise InputVerificationError(f"invalid metadata for {rel_str}")

        actual_bytes, actual_rows, actual_sha = _stream_file_stats(target)
        if actual_bytes != expected_bytes:
            raise InputVerificationError(
                f"byte mismatch for {rel_str}: {actual_bytes} != {expected_bytes}"
            )
        if actual_rows != expected_rows:
            raise InputVerificationError(
                f"row count mismatch for {rel_str}: {actual_rows} != {expected_rows}"
            )
        if actual_sha != expected_sha:
            raise InputVerificationError(
                f"sha256 mismatch for {rel_str}: {actual_sha} != {expected_sha}"
            )

        dt_part = partition_date_for_part(table, filename)
        gcs_path = (
            f"{gcs_prefix_root.rstrip('/')}/{computed_sha}/table={table}/dt={dt_part}/{filename}"
        )
        verified_files.append(
            VerifiedInputFile(
                table=table,
                relative_path=rel_str,
                dt_partition=dt_part,
                gcs_object_path=gcs_path,
                bytes=actual_bytes,
                physical_rows=actual_rows,
                sha256=actual_sha,
            )
        )
        table_observed_rows[table] = table_observed_rows.get(table, 0) + actual_rows

    missing_tables = set(COMMERCE_TABLES) - set(table_observed_rows)
    if missing_tables:
        raise InputVerificationError(f"missing tables: {sorted(missing_tables)}")

    normalized_tables: dict[str, dict[str, int]] = {}
    for table in COMMERCE_TABLES:
        t_meta = tables_raw.get(table)
        if not isinstance(t_meta, dict):
            raise InputVerificationError(f"missing table stats for {table}")
        logical = int(t_meta["rows"])
        dups = int(t_meta.get("duplicate_rows", 0))
        physical = int(t_meta["physical_rows"])
        if logical + dups != physical:
            raise InputVerificationError(f"table count arithmetic mismatch for {table}")
        if table_observed_rows[table] != physical:
            raise InputVerificationError(
                f"observed physical rows for {table} ({table_observed_rows[table]}) != {physical}"
            )
        normalized_tables[table] = {
            "logical_rows": logical,
            "duplicate_rows": dups,
            "physical_rows": physical,
        }

    total_logical = int(manifest.get("total_lines", -1))
    if total_logical != sum(v["logical_rows"] for v in normalized_tables.values()):
        raise InputVerificationError("total_lines mismatch with table logical sums")

    return VerifiedInputPlan(
        manifest_sha256=computed_sha,
        manifest_file_bytes=len(manifest_raw),
        manifest_file_sha256=manifest_file_sha,
        total_files=len(verified_files),
        total_data_bytes=sum(f.bytes for f in verified_files),
        total_physical_rows=sum(f.physical_rows for f in verified_files),
        total_logical_rows=total_logical,
        tables=normalized_tables,
        files=tuple(verified_files),
    )


def plan_to_dict(plan: VerifiedInputPlan) -> dict[str, Any]:
    """Serialize VerifiedInputPlan to plain JSON-compatible dictionary."""
    return {
        "manifest_sha256": plan.manifest_sha256,
        "manifest_file_bytes": plan.manifest_file_bytes,
        "manifest_file_sha256": plan.manifest_file_sha256,
        "total_files": plan.total_files,
        "total_data_bytes": plan.total_data_bytes,
        "total_physical_rows": plan.total_physical_rows,
        "total_logical_rows": plan.total_logical_rows,
        "tables": plan.tables,
        "files": [asdict(item) for item in plan.files],
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--source",
        type=Path,
        default=ROOT / ".local" / "m2" / "data" / "large-seed42",
    )
    parser.add_argument(
        "--expected-manifest-sha256",
        default=EXPECTED_CANONICAL_MANIFEST_SHA256,
    )
    parser.add_argument("--output", type=Path)
    args = parser.parse_args(argv)

    try:
        plan = verify_input_directory(
            args.source,
            expected_manifest_sha256=args.expected_manifest_sha256 or None,
        )
    except InputVerificationError as exc:
        print(f"INPUT_VERIFY_STATUS=FAIL reason={exc}", file=sys.stderr)
        return 1

    payload = plan_to_dict(plan)
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")

    summary = {
        "status": "PASS",
        "manifest_sha256": plan.manifest_sha256,
        "total_files": plan.total_files,
        "total_data_bytes": plan.total_data_bytes,
        "total_physical_rows": plan.total_physical_rows,
        "total_logical_rows": plan.total_logical_rows,
    }
    print("INPUT_VERIFY_STATUS=" + json.dumps(summary, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
