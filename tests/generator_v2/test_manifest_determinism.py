from __future__ import annotations

import os
import subprocess
import sys
from datetime import date
from pathlib import Path

import pytest

from dataforge.generator_v2 import ProfileSpec, generate_dataset


def _spec() -> ProfileSpec:
    return ProfileSpec(
        name="test-scale",
        orders=800,
        customers=250,
        products=50,
        sellers=8,
        start_date=date(2024, 10, 1),
        end_date=date(2024, 12, 31),
    )


def test_seed_reproducibility_and_seed_sensitivity(tmp_path: Path) -> None:
    spec = _spec()
    first = generate_dataset("test-scale", seed=42, output=tmp_path / "first", spec=spec)
    second = generate_dataset("test-scale", seed=42, output=tmp_path / "second", spec=spec)
    other = generate_dataset("test-scale", seed=43, output=tmp_path / "other", spec=spec)

    assert first["manifest_sha256"] == second["manifest_sha256"]
    assert first["manifest_sha256"] != other["manifest_sha256"]


def test_create_only_noop_and_tamper_refusal(tmp_path: Path) -> None:
    spec = _spec()
    output = tmp_path / "create-only"
    generated = generate_dataset("test-scale", seed=42, output=output, spec=spec)
    repeated = generate_dataset("test-scale", seed=42, output=output, spec=spec)

    assert repeated["noop"] is True
    assert repeated["manifest_sha256"] == generated["manifest_sha256"]
    csv_path = next(output.rglob("*.csv"))
    csv_path.write_bytes(csv_path.read_bytes() + b"\n")
    with pytest.raises(FileExistsError, match="file hash differs"):
        generate_dataset("test-scale", seed=42, output=output, spec=spec)


def _manifest_sha_in_subprocess(output: Path, *, threads: str | None) -> str:
    script = """
import json
import sys
from datetime import date
from pathlib import Path
from dataforge.generator_v2 import ProfileSpec, generate_dataset
spec = ProfileSpec(name='test-scale', orders=500, customers=250, products=50, sellers=8,
                   start_date=date(2024, 10, 1), end_date=date(2024, 12, 31))
result = generate_dataset('test-scale', seed=44, output=Path(sys.argv[1]), spec=spec)
print(result['manifest_sha256'])
"""
    environment = os.environ.copy()
    environment.pop("POLARS_MAX_THREADS", None)
    if threads is not None:
        environment["POLARS_MAX_THREADS"] = threads
    result = subprocess.run(
        [sys.executable, "-c", script, str(output)],
        cwd=Path(__file__).resolve().parents[2],
        env=environment,
        capture_output=True,
        text=True,
        check=False,
        timeout=120,
    )
    assert result.returncode == 0, result.stderr
    return result.stdout.strip().splitlines()[-1]


def test_polars_single_thread_keeps_manifest_sha(tmp_path: Path) -> None:
    default_sha = _manifest_sha_in_subprocess(tmp_path / "default", threads=None)
    one_thread_sha = _manifest_sha_in_subprocess(tmp_path / "one-thread", threads="1")
    assert default_sha == one_thread_sha
