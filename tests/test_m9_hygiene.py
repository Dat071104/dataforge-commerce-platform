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
    workflow = (ROOT / ".github/workflows/ci-streaming-cdc.yml").read_text(encoding="utf-8")
    version = re.search(r"^ARG DEBEZIUM_VERSION=(.+)$", dockerfile, re.M)
    digest = re.search(r"^ARG DEBEZIUM_PLUGIN_SHA256=(.+)$", dockerfile, re.M)
    assert version and digest
    assert "key: debezium-${{ hashFiles('labs/streaming_cdc/connect/Dockerfile') }}" in workflow


def test_rubric_crosswalk_has_all_ids_evidence_scope_and_action():
    path = ROOT / "docs/process/rubric_crosswalk.md"
    rows = re.findall(r"^\| ((?:M|P)-\d+) \| ([^|]+) \| ([^|]+) \| ([^|]+) \| ([^|]+) \|$",
                      path.read_text(encoding="utf-8"), re.M)
    expected = {f"M-{i}" for i in range(1, 12)} | {f"P-{i}" for i in range(1, 26)}
    assert len(rows) == 36 and {row[0] for row in rows} == expected
    for ident, requirement, source, outcome, action in rows:
        assert requirement.strip() and action.strip(), ident
        assert any(outcome.startswith(status) for status in ("VERIFIED", "PARTIAL", "PENDING_EXTERNAL", "UNVERIFIED")), ident
        link = re.search(r"\]\(([^)]+)\)", source)
        assert link and (path.parent / link.group(1)).is_file(), ident
    assert "this PR" in next(row[3] for row in rows if row[0] == "M-11")


def test_old_decision_fragments_have_pinned_compatibility_links():
    expected = (
        "1-i-keep-the-four-workloads-separate",
        "2-i-preserve-the-local-commerce-model-as-a-reference-point",
        "3-i-make-file-identity-explicit-before-loading-data",
        "4-i-use-sequence-order-for-the-week-5-journal",
        "5-i-preserve-source-grains-and-aggregate-before-joining",
        "6-i-publish-gold-through-a-tested-boundary",
        "7-i-keep-finite-cloud-jobs-separate-from-scheduler-ownership",
        "8-i-fail-terminal-work-fast-and-bound-each-wait",
        "9-i-describe-retry-as-at-least-once-submission-with-idempotent-effects",
        "10-i-use-keyless-identities-and-keep-live-permissions-explicit",
        "11-i-keep-measured-negative-results",
        "12-i-require-a-complete-cost-bound-before-starting-paid-cloud-work",
    )
    text = (ROOT / "docs/ENGINEERING_DECISIONS.md").read_text(encoding="utf-8")
    for fragment in expected:
        assert f'id="{fragment}"' in text
        assert f"d2eb90ac2655d6640974dc394521388949951379/docs/ENGINEERING_DECISIONS.md#{fragment}" in text
