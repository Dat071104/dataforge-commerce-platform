from __future__ import annotations

import hashlib
import json
import os
import subprocess
import sys
from pathlib import Path

from dataforge.generator import generate

FIXTURE = Path(__file__).parents[1] / "fixtures" / "generator_small_golden.json"


def _hash_files(directory: Path) -> dict[str, str]:
    return {
        path.name: hashlib.sha256(path.read_bytes()).hexdigest()
        for path in sorted(directory.iterdir())
        if path.is_file() and (path.suffix == ".csv" or path.name == "_DATAFORGE_SOURCE.json")
    }


def test_small_profile_matches_frozen_legacy_hashes(tmp_path: Path) -> None:
    fixture = json.loads(FIXTURE.read_text(encoding="utf-8"))
    output = tmp_path / "small"

    counts = generate(count=fixture["count"], seed=fixture["seed"], dest=output)

    assert len(counts) == 11
    expected = dict(fixture["file_sha256"])
    expected["_DATAFORGE_SOURCE.json"] = fixture["marker_sha256_by_os"][os.name]
    assert _hash_files(output) == expected


def test_generate_without_profile_keeps_legacy_path(
    monkeypatch, tmp_path: Path, capsys
) -> None:
    from dataforge import generator
    from dataforge.cli import main

    fixture = json.loads(FIXTURE.read_text(encoding="utf-8"))
    output = tmp_path / "legacy-cli"
    original_generate = generator.generate
    calls: list[tuple[int, int]] = []

    def capture_legacy_generate(*, count: int = 3000, seed: int = 42) -> dict[str, int]:
        calls.append((count, seed))
        return original_generate(count=count, seed=seed, dest=output)

    monkeypatch.setattr(generator, "generate", capture_legacy_generate)
    main(["generate", "--orders", "3000", "--seed", "42"])
    capsys.readouterr()

    assert calls == [(3000, 42)]
    expected = dict(fixture["file_sha256"])
    expected["_DATAFORGE_SOURCE.json"] = fixture["marker_sha256_by_os"][os.name]
    assert _hash_files(output) == expected


def test_small_cli_does_not_import_numpy_or_polars() -> None:
    script = """
import sys
import dataforge.generator as legacy
from dataforge.cli import main
legacy.generate = lambda **kwargs: {"legacy": 1}
main(["generate", "--orders", "3000", "--seed", "42"])
assert "numpy" not in sys.modules
assert "polars" not in sys.modules
"""
    environment = os.environ.copy()
    result = subprocess.run(
        [sys.executable, "-c", script],
        cwd=Path(__file__).resolve().parents[2],
        env=environment,
        capture_output=True,
        text=True,
        check=False,
        timeout=30,
    )
    assert result.returncode == 0, result.stderr
