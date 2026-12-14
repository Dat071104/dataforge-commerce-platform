"""Compute and check the W1-W9 syllabus summary from the actual rows."""

from __future__ import annotations

import argparse
import re
from collections import Counter
from pathlib import Path

PATH = Path(__file__).resolve().parents[1] / "docs" / "SYLLABUS_COVERAGE.md"
STATUSES = ("MET", "PARTIAL", "NOT_RUN", "MENTOR_CONFIRMATION_PENDING", "OUT_OF_SCOPE")


def summary(text: str) -> str:
    rows = re.findall(r"^\| (W[1-9]-\d{2}) \|.*\| \*\*([A-Z_]+)\*\* \|$", text, re.M)
    ids = [row[0] for row in rows]
    if len(ids) != 57 or len(set(ids)) != 57 or "W8-05" not in ids:
        raise ValueError("expected 57 unique W1-W9 rows including W8-05")
    counts = Counter(status for _, status in rows)
    if set(counts) - set(STATUSES):
        raise ValueError("unknown status")
    return "\n".join(
        ["| Status | Rows |", "|---|---:|"]
        + [f"| {status} | {counts[status]} |" for status in STATUSES]
        + [f"| **Total** | **{len(rows)}** |"]
    )


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--write", action="store_true")
    args = parser.parse_args()
    text = PATH.read_text(encoding="utf-8")
    expected = summary(text)
    pattern = r"\| Status \| Rows \|\n\|---\|---:\|\n(?:\|.*\|\n){5}\| \*\*Total\*\* \| \*\*\d+\*\* \|"
    updated, count = re.subn(pattern, lambda _: expected, text, count=1)
    if count != 1:
        raise ValueError("summary table missing")
    if args.write:
        PATH.write_text(updated, encoding="utf-8")
    elif updated != text:
        raise SystemExit("coverage summary is stale; run script with --write")
    print(expected)


if __name__ == "__main__":
    main()
