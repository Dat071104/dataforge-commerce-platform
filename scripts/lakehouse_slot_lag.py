#!/usr/bin/env python3
"""CLI wrapper for Postgres logical replication slot lag monitoring."""

from __future__ import annotations

import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT / "src") not in sys.path:
    sys.path.insert(0, str(REPO_ROOT / "src"))

from dataforge.lakehouse.slot_lag import main as slot_lag_main  # noqa: E402


def main(argv: list[str] | None = None) -> int:
    return slot_lag_main(argv)


if __name__ == "__main__":
    raise SystemExit(main())
