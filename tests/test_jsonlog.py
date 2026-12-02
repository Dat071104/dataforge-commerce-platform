from __future__ import annotations

import json
import logging
import os
import subprocess
import sys
from datetime import datetime
from pathlib import Path

from dataforge.jsonlog import JsonFormatter

REPO_ROOT = Path(__file__).resolve().parents[1]


def test_json_formatter_includes_context_and_redacts_sensitive_extra_keys() -> None:
    record = logging.LogRecord(
        name="dataforge.http_source",
        level=logging.INFO,
        pathname=__file__,
        lineno=25,
        msg="page fetched",
        args=(),
        exc_info=None,
    )
    record.request_id = "request-7"
    record.authorization = "Bearer test-redaction-value"
    record.details = {"row_count": 2, "nested": {"Password": "hidden"}}

    formatted = JsonFormatter(run_id="run-123", phase="extract", dataset="orders").format(record)
    event = json.loads(formatted)

    assert event["level"] == "INFO"
    assert event["logger"] == "dataforge.http_source"
    assert event["msg"] == "page fetched"
    assert event["run_id"] == "run-123"
    assert event["phase"] == "extract"
    assert event["dataset"] == "orders"
    assert event["request_id"] == "request-7"
    assert event["authorization"] == "[REDACTED]"
    assert event["details"]["nested"]["Password"] == "[REDACTED]"
    assert datetime.fromisoformat(event["ts"].replace("Z", "+00:00")).utcoffset().total_seconds() == 0


def test_json_formatter_includes_redacted_exception_details() -> None:
    try:
        raise ValueError("token=exception-private-marker")
    except ValueError as error:
        exc_info = (type(error), error, error.__traceback__)

    record = logging.LogRecord(
        name="dataforge.http_source",
        level=logging.ERROR,
        pathname=__file__,
        lineno=50,
        msg="request failed",
        args=(),
        exc_info=exc_info,
    )
    record.authorization = "Bearer extra-private-marker"

    event = json.loads(JsonFormatter("run-123", "extract", "orders").format(record))

    assert event["exc_type"] == "ValueError"
    assert "token=[REDACTED]" in event["exc"]
    assert "exception-private-marker" not in event["exc"]
    assert event["authorization"] == "[REDACTED]"
    assert "extra-private-marker" not in json.dumps(event)


def test_cli_json_logs_go_to_stderr_and_text_default_is_unchanged(tmp_path: Path) -> None:
    source_dir = tmp_path / "sources"
    source_dir.mkdir()
    (source_dir / "sample.csv").write_text("id,value\n1,2\n", encoding="utf-8")
    output_path = tmp_path / "profile.json"
    command = [
        sys.executable,
        "-m",
        "dataforge.cli",
        "profile-external",
        "--dir",
        str(source_dir),
        "--output",
        str(output_path),
    ]
    environment = os.environ.copy()
    environment["DATAFORGE_RUN_ID"] = "test-run-42"
    environment["DATAFORGE_DATASET"] = "sample-data"

    text_result = subprocess.run(
        command,
        cwd=REPO_ROOT,
        env=environment,
        text=True,
        capture_output=True,
        check=False,
        timeout=30,
    )
    json_result = subprocess.run(
        [sys.executable, "-m", "dataforge.cli", "--log-format", "json", *command[3:]],
        cwd=REPO_ROOT,
        env=environment,
        text=True,
        capture_output=True,
        check=False,
        timeout=30,
    )

    assert text_result.returncode == 0, text_result.stderr
    assert json_result.returncode == 0, json_result.stderr
    assert text_result.stderr == ""
    assert json_result.stdout == text_result.stdout
    log_lines = [line for line in json_result.stderr.splitlines() if line]
    assert len(log_lines) == 1
    event = json.loads(log_lines[0])
    assert event["run_id"] == "test-run-42"
    assert event["phase"] == "profile-external"
    assert event["dataset"] == "sample-data"
    assert event["msg"] == "command started"
    assert output_path.is_file()
