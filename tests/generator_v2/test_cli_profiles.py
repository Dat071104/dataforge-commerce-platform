from __future__ import annotations

import json
from pathlib import Path

import pytest

from dataforge import generator_v2
from dataforge.cli import main


def test_medium_cli_uses_named_profile_and_local_default_path(monkeypatch, capsys) -> None:
    calls: list[dict[str, object]] = []
    result = {
        "dataset_class": "synthetic",
        "profile": "medium",
        "domain": "commerce",
        "seed": 7,
        "manifest_sha256": "a" * 64,
        "total_lines": 123,
        "tables": {},
        "anomaly_counts": {},
        "metrics": {},
        "noop": False,
    }

    def fake_generate(profile: str, **kwargs: object) -> dict[str, object]:
        calls.append({"profile": profile, **kwargs})
        return result

    monkeypatch.setattr(generator_v2, "generate_dataset", fake_generate)
    main(["generate", "--profile", "medium", "--seed", "7"])

    assert calls == [{
        "profile": "medium",
        "seed": 7,
        "output": Path(".local/m2/data/medium-seed7"),
        "domain": "commerce",
        "business_date": None,
    }]
    assert json.loads(capsys.readouterr().out)["manifest_sha256"] == "a" * 64


def test_daily_cli_requires_a_date_and_non_daily_rejects_it(capsys) -> None:
    with pytest.raises(SystemExit) as missing:
        main(["generate", "--profile", "daily"])
    assert missing.value.code == 2
    assert "--date is required" in capsys.readouterr().err

    with pytest.raises(SystemExit) as unexpected:
        main(["generate", "--profile", "medium", "--date", "2026-01-02"])
    assert unexpected.value.code == 2
    assert "only for the daily" in capsys.readouterr().err
