"""Reproducible manifest construction and create-only output checks."""

from __future__ import annotations

import hashlib
import json
import platform
from datetime import datetime, timezone
from pathlib import Path

MANIFEST_NAME = "_MANIFEST.json"


def canonical_json(value: object) -> bytes:
    return json.dumps(
        value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False
    ).encode("utf-8")


def spec_sha256(spec: dict[str, object]) -> str:
    return hashlib.sha256(canonical_json(spec)).hexdigest()


def manifest_sha256(manifest: dict[str, object]) -> str:
    stable = {
        key: value
        for key, value in manifest.items()
        if key not in {"manifest_sha256", "versions", "timestamps"}
    }
    return hashlib.sha256(canonical_json(stable)).hexdigest()


def file_record(root: Path, path: Path, rows: int) -> dict[str, object]:
    return {
        "path": path.relative_to(root).as_posix(),
        "rows": rows,
        "bytes": path.stat().st_size,
        "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
    }


def build_manifest(
    *,
    root: Path,
    profile: str,
    domain: str,
    seed: int,
    spec: dict[str, object],
    files: list[dict[str, object]],
    table_rows: dict[str, int],
    duplicate_rows: dict[str, int],
    anomaly_counts: dict[str, int],
    metrics: dict[str, object] | None = None,
) -> dict[str, object]:
    import numpy
    import polars

    table_stats = {
        name: {
            "rows": rows,
            "duplicate_rows": duplicate_rows.get(name, 0),
            "physical_rows": rows + duplicate_rows.get(name, 0),
        }
        for name, rows in sorted(table_rows.items())
    }
    manifest: dict[str, object] = {
        "dataset_class": "synthetic",
        "generator_version": "2.0.0",
        "profile": profile,
        "domain": domain,
        "seed": seed,
        "spec": spec,
        "spec_sha256": spec_sha256(spec),
        "files": sorted(files, key=lambda item: str(item["path"])),
        "tables": table_stats,
        "total_lines": sum(table_rows.values()),
        "anomaly_counts": dict(sorted(anomaly_counts.items())),
        "metrics": metrics or {},
        "versions": {
            "python": platform.python_version(),
            "polars": polars.__version__,
            "numpy": numpy.__version__,
        },
        "timestamps": {"generated_at_utc": datetime.now(timezone.utc).isoformat()},
    }
    manifest["manifest_sha256"] = manifest_sha256(manifest)
    return manifest


def write_manifest(root: Path, manifest: dict[str, object]) -> None:
    (root / MANIFEST_NAME).write_text(
        json.dumps(manifest, indent=2, ensure_ascii=False, sort_keys=True) + "\n",
        encoding="utf-8",
    )


def verify_existing_output(
    root: Path, *, profile: str, domain: str, seed: int, spec: dict[str, object]
) -> bool:
    """Return True only for an identical manifested output; otherwise fail closed."""
    if not root.exists():
        return False
    if not root.is_dir():
        raise FileExistsError(f"output path is not a directory: {root}")
    entries = list(root.iterdir())
    if not entries:
        return False
    manifest_path = root / MANIFEST_NAME
    if not manifest_path.is_file():
        raise FileExistsError("non-empty output directory has no matching _MANIFEST.json")
    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise FileExistsError("output manifest is unreadable; refusing to overwrite") from exc
    if not isinstance(manifest, dict) or manifest.get("manifest_sha256") != manifest_sha256(manifest):
        raise FileExistsError("output manifest hash is invalid; refusing to trust it")
    if (
        manifest.get("profile") != profile
        or manifest.get("domain") != domain
        or manifest.get("seed") != seed
        or manifest.get("spec_sha256") != spec_sha256(spec)
    ):
        raise FileExistsError("output directory belongs to a different profile, seed, or spec")
    expected_paths: set[str] = set()
    files = manifest.get("files")
    if not isinstance(files, list):
        raise FileExistsError("output manifest has no file list")
    for record in files:
        if not isinstance(record, dict) or not isinstance(record.get("path"), str):
            raise FileExistsError("output manifest contains an invalid file record")
        relative = record["path"]
        target = (root / relative).resolve()
        try:
            target.relative_to(root.resolve())
        except ValueError as exc:
            raise FileExistsError("output manifest contains a path outside its directory") from exc
        expected_paths.add(relative)
        if not target.is_file() or hashlib.sha256(target.read_bytes()).hexdigest() != record.get("sha256"):
            raise FileExistsError(f"output file hash differs from manifest: {relative}")
    actual_paths = {
        path.relative_to(root).as_posix()
        for path in root.rglob("*")
        if path.is_file() and path.name != MANIFEST_NAME
    }
    if actual_paths != expected_paths:
        raise FileExistsError("output directory contains missing or unmanifested files")
    return True
