"""Checks for the computed coverage summary and ADR compatibility."""

import re
from pathlib import Path

from scripts.coverage_summary import PATH, summary

ROOT = Path(__file__).resolve().parents[1]


def test_coverage_summary_matches_rows():
    text = PATH.read_text(encoding="utf-8")
    assert summary(text) in text


def test_active_adr_numbers_unique_and_legacy_fragments_exist():
    adrs = ROOT / "docs" / "adr"
    active = [p for p in adrs.glob("[0-9][0-9][0-9][0-9]-*.md")
              if not p.read_text(encoding="utf-8").startswith("# Deprecated:")]
    numbers = [p.name[:4] for p in active]
    assert len(numbers) == len(set(numbers))
    old = adrs / "0021-m8-erasure-residency-legal-controls.md"
    text = old.read_text(encoding="utf-8")
    target = re.search(r"\]\(([^)]+)\)", text)
    assert target and (adrs / target.group(1)).is_file()
    for fragment in ("adr-0021-m8-erasure-residency-and-breach-notice-controls", "context",
                     "decision", "alternatives-considered", "consequences-and-limitations"):
        assert f'id="{fragment}"' in text


def test_connector_cache_key_matches_docker_pin():
    dockerfile = (ROOT / "labs/streaming_cdc/connect/Dockerfile").read_text(encoding="utf-8")
    workflow = (ROOT / ".github/workflows/week8-ci.yml").read_text(encoding="utf-8")
    version = re.search(r"^ARG DEBEZIUM_VERSION=(.+)$", dockerfile, re.M)
    digest = re.search(r"^ARG DEBEZIUM_PLUGIN_SHA256=(.+)$", dockerfile, re.M)
    assert version and digest
    assert "key: debezium-${{ hashFiles('labs/streaming_cdc/connect/Dockerfile') }}" in workflow
