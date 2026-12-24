"""Manual single-shot Airflow wrapper for the streaming CDC lakehouse runner.

Streaming batches are offset-driven (availableNow=True) rather than date-driven,
so Airflow's logical date (`ds`) is intentionally unused by this DAG.
"""

from __future__ import annotations

import json
import logging
import subprocess
import sys
from datetime import datetime, timedelta
from typing import Any
from zoneinfo import ZoneInfo

from airflow.sdk import Param, dag, task

LOGGER = logging.getLogger("dataforge.lakehouse.dag")
DAG_ID = "dataforge_lakehouse_cdc"
TIMEZONE = "Asia/Ho_Chi_Minh"


@dag(
    dag_id=DAG_ID,
    description=(
        "Manual single-shot availableNow streaming CDC batch runner for the lakehouse extension."
    ),
    schedule=None,
    start_date=datetime(2026, 1, 1, tzinfo=ZoneInfo(TIMEZONE)),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    params={
        "max_offsets_per_trigger": Param(1000, type="integer", minimum=1),
        "dry_run": Param(True, type="boolean"),
    },
    default_args={
        "owner": "dataforge-platform",
        "depends_on_past": False,
        "retries": 0,
        "execution_timeout": timedelta(minutes=30),
    },
    tags=["dataforge", "lakehouse", "cdc", "streaming"],
)
def dataforge_lakehouse_cdc() -> None:
    @task(task_id="run_lakehouse_cdc")
    def run_lakehouse_cdc(params: dict[str, Any] | None = None) -> dict[str, Any]:
        resolved = params or {}
        max_offsets = int(resolved.get("max_offsets_per_trigger", 1000))
        if max_offsets <= 0:
            raise ValueError("max_offsets_per_trigger must be a positive integer")
        dry_run = bool(resolved.get("dry_run", True))

        command = [
            sys.executable,
            "scripts/lakehouse_cdc_run.py",
            "--once",
            "--max-offsets-per-trigger",
            str(max_offsets),
        ]
        if dry_run:
            LOGGER.info("Dry run enabled; skipping execution of %s", command)
            return {
                "dry_run": True,
                "command": command,
                "max_offsets_per_trigger": max_offsets,
                "status": "skipped",
            }

        completed = subprocess.run(
            command,
            check=True,
            capture_output=True,
            text=True,
        )
        lines = [line.strip() for line in completed.stdout.splitlines() if line.strip()]
        if lines:
            try:
                parsed = json.loads(lines[-1])
                if isinstance(parsed, dict):
                    return parsed
            except json.JSONDecodeError:
                pass
        return {
            "dry_run": False,
            "command": command,
            "returncode": completed.returncode,
            "stdout": completed.stdout[-2000:],
        }

    run_lakehouse_cdc()


dataforge_lakehouse_cdc()
