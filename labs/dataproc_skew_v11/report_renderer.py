"""Render v1.1 Dataproc benchmark JSON receipts into Markdown.

Final reports are fail-closed: any missing, incomplete or placeholder field
raises :class:`ReportValidationError` instead of fabricating numbers.
"""

from __future__ import annotations

import argparse
import json
import math
import re
import sys
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

SCHEMA_VERSION = "v11.dataproc_skew.receipt.v1"
REQUIRED_STRATEGIES = ("baseline_default", "aqe_skew_join", "broadcast_join")
_PLACEHOLDER_RE = re.compile(
    r"^(?:tbd|todo|placeholder|pending|pending_live_run|missing|n/a|na|none|null|"
    r"ready_for_post_d14_live_run|<[^>]+>)$",
    re.IGNORECASE,
)
_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_SENTINEL = object()


class ReportValidationError(ValueError):
    """Raised when a final Markdown report is requested from incomplete data."""


def _is_number(value: Any) -> bool:
    return (
        not isinstance(value, bool)
        and isinstance(value, (int, float))
        and math.isfinite(float(value))
    )


def _is_int(value: Any) -> bool:
    return not isinstance(value, bool) and isinstance(value, int)


def _find_placeholders(value: Any, path: str = "$") -> list[str]:
    found: list[str] = []
    if isinstance(value, str):
        stripped = value.strip()
        if not stripped or _PLACEHOLDER_RE.fullmatch(stripped):
            found.append(f"{path} contains placeholder/empty value {value!r}")
    elif isinstance(value, Mapping):
        for key, item in value.items():
            found.extend(_find_placeholders(item, f"{path}.{key}"))
    elif isinstance(value, Sequence) and not isinstance(value, (str, bytes, bytearray)):
        for index, item in enumerate(value):
            found.extend(_find_placeholders(item, f"{path}[{index}]"))
    elif isinstance(value, float) and not math.isfinite(value):
        found.append(f"{path} contains non-finite number {value!r}")
    return found


def _get(mapping: Any, key: str, path: str, errors: list[str]) -> Any:
    if not isinstance(mapping, Mapping):
        errors.append(f"{path} must be a mapping")
        return _SENTINEL
    value = mapping.get(key, _SENTINEL)
    if value is _SENTINEL or value is None:
        errors.append(f"{path}.{key} is missing")
        return _SENTINEL
    return value


def _require_str(mapping: Any, key: str, path: str, errors: list[str]) -> str | None:
    value = _get(mapping, key, path, errors)
    if value is _SENTINEL:
        return None
    if not isinstance(value, str):
        errors.append(f"{path}.{key} must be a string")
        return None
    return value


def _require_number(
    mapping: Any,
    key: str,
    path: str,
    errors: list[str],
    *,
    minimum: float | None = None,
    strictly_positive: bool = False,
) -> float | None:
    value = _get(mapping, key, path, errors)
    if value is _SENTINEL:
        return None
    if not _is_number(value):
        errors.append(f"{path}.{key} must be a finite number")
        return None
    numeric = float(value)
    if strictly_positive and numeric <= 0:
        errors.append(f"{path}.{key} must be > 0")
        return None
    if minimum is not None and numeric < minimum:
        errors.append(f"{path}.{key} must be >= {minimum}")
        return None
    return numeric


def _require_int(
    mapping: Any,
    key: str,
    path: str,
    errors: list[str],
    *,
    minimum: int | None = None,
) -> int | None:
    value = _get(mapping, key, path, errors)
    if value is _SENTINEL:
        return None
    if not _is_int(value):
        errors.append(f"{path}.{key} must be an integer")
        return None
    if minimum is not None and value < minimum:
        errors.append(f"{path}.{key} must be >= {minimum}")
        return None
    return value


_METRIC_MINIMUMS: dict[str, tuple[float | None, bool]] = {
    "stage_count": (0, False),
    "shuffle_read_bytes": (0, False),
    "shuffle_remote_bytes_read": (0, False),
    "shuffle_local_bytes_read": (0, False),
    "shuffle_write_bytes": (0, False),
    "memory_bytes_spilled": (0, False),
    "disk_bytes_spilled": (0, False),
    "executor_run_time_ms": (0, False),
    "jvm_gc_time_ms": (0, False),
    "gc_time_ratio_pct": (0, False),
    "task_duration_p50_ms": (0, False),
    "task_duration_p95_ms": (0, False),
    "task_duration_max_ms": (0, False),
    "task_max_to_median_ratio": (0, False),
}

_SUMMARY_METRICS: tuple[str, ...] = (
    "elapsed_seconds_median",
    "elapsed_seconds_p95",
    "shuffle_read_bytes_median",
    "shuffle_remote_bytes_read_median",
    "shuffle_local_bytes_read_median",
    "shuffle_write_bytes_median",
    "memory_bytes_spilled_median",
    "disk_bytes_spilled_median",
    "jvm_gc_time_ms_median",
    "gc_time_ratio_pct_median",
    "task_duration_p50_ms_median",
    "task_duration_p95_ms_median",
    "task_duration_max_ms_median",
    "task_max_to_median_ratio_median",
)


def _validate_iteration(run: Any, path: str, errors: list[str]) -> dict[str, Any] | None:
    if not isinstance(run, Mapping):
        errors.append(f"{path} must be a mapping")
        return None
    iteration = _require_int(run, "iteration", path, errors, minimum=0)
    wall = _require_number(run, "wall_clock_seconds", path, errors, strictly_positive=True)
    metrics = run.get("metrics")
    result = run.get("result")
    metrics_path = f"{path}.metrics"
    result_path = f"{path}.result"
    for key, (minimum, strictly_positive) in _METRIC_MINIMUMS.items():
        _require_number(
            metrics,
            key,
            metrics_path,
            errors,
            minimum=minimum,
            strictly_positive=strictly_positive,
        )
    _require_int(metrics, "stage_count", metrics_path, errors, minimum=1)
    _require_int(result, "result_row_count", result_path, errors, minimum=1)
    _require_int(result, "group_row_count", result_path, errors, minimum=1)
    for key in ("total_gross_revenue", "total_net_revenue", "total_margin"):
        _require_str(result, key, result_path, errors)
    for key in (
        "total_revenue_checksum_sha256",
        "row_checksum_sha256",
    ):
        checksum = _require_str(result, key, result_path, errors)
        if checksum is not None and _SHA256_RE.fullmatch(checksum) is None:
            errors.append(f"{result_path}.{key} must be a 64-char lowercase sha256 hex digest")
    if iteration is None or wall is None:
        return None
    result_map = result if isinstance(result, Mapping) else {}
    return {
        "result_row_count": result_map.get("result_row_count"),
        "total_revenue_checksum_sha256": result_map.get(
            "total_revenue_checksum_sha256"
        ),
        "row_checksum_sha256": result_map.get("row_checksum_sha256"),
    }


def validate_receipt(receipt: Any) -> list[str]:
    """Return validation errors for a structured benchmark receipt."""
    errors: list[str] = []
    if not isinstance(receipt, Mapping):
        return ["receipt must be a JSON object"]
    schema = _get(receipt, "schema_version", "receipt", errors)
    if schema is not _SENTINEL and schema != SCHEMA_VERSION:
        errors.append(f"receipt.schema_version must be {SCHEMA_VERSION!r}")
    status = _get(receipt, "status", "receipt", errors)
    if status is not _SENTINEL and status != "COMPLETE":
        errors.append(f"receipt.status must be 'COMPLETE' (got {status!r})")
    _require_str(receipt, "generated_at_utc", "receipt", errors)

    environment = _get(receipt, "environment", "receipt", errors)
    if environment is not _SENTINEL:
        for key in (
            "cluster_name",
            "project_id",
            "region",
            "image_version",
            "spark_version",
            "application_id",
            "master",
        ):
            _require_str(environment, key, "environment", errors)
        if isinstance(environment, Mapping) and environment.get("image_version") not in (
            None,
            "2.2-debian12",
        ):
            errors.append("environment.image_version must be '2.2-debian12'")

    dataset = _get(receipt, "dataset", "receipt", errors)
    if dataset is not _SENTINEL:
        rows = _require_int(dataset, "rows", "dataset", errors, minimum=1)
        if rows is not None and rows > 50_000_000:
            errors.append("dataset.rows must not exceed 50,000,000")
        _require_int(dataset, "products", "dataset", errors, minimum=1)
        _require_int(dataset, "seed", "dataset", errors)
        _require_str(dataset, "top1_product_id", "dataset", errors)
        _require_number(dataset, "expected_top1_share", "dataset", errors, minimum=0)
        _require_number(dataset, "expected_top10_share", "dataset", errors, minimum=0)
        _require_str(dataset, "staging_uri", "dataset", errors)

    protocol = _get(receipt, "protocol", "receipt", errors)
    iterations_expected: int | None = None
    if protocol is not _SENTINEL:
        iterations_expected = _require_int(protocol, "iterations", "protocol", errors, minimum=1)
        _require_int(protocol, "warmups", "protocol", errors, minimum=0)
        strategies_protocol = _get(protocol, "strategies", "protocol", errors)
        if strategies_protocol is not _SENTINEL:
            if not isinstance(strategies_protocol, Sequence) or isinstance(
                strategies_protocol, (str, bytes)
            ):
                errors.append("protocol.strategies must be a list")
            else:
                for required in REQUIRED_STRATEGIES:
                    if required not in strategies_protocol:
                        errors.append(f"protocol.strategies missing {required!r}")
        if isinstance(protocol, Mapping) and protocol.get("cache_cleared_between_runs") is not True:
            errors.append("protocol.cache_cleared_between_runs must be true")
        parity = _get(protocol, "parity", "protocol", errors)
        if parity is not _SENTINEL and parity != "PASS":
            errors.append(f"protocol.parity must be 'PASS' (got {parity!r})")
        parity_checks = _get(protocol, "parity_checks", "protocol", errors)
        if parity_checks is not _SENTINEL:
            _require_int(parity_checks, "result_row_count", "protocol.parity_checks", errors, minimum=1)
            checksum = _require_str(
                parity_checks, "total_revenue_checksum_sha256", "protocol.parity_checks", errors
            )
            if checksum is not None and _SHA256_RE.fullmatch(checksum) is None:
                errors.append(
                    "protocol.parity_checks.total_revenue_checksum_sha256 must be a "
                    "64-char lowercase sha256 hex digest"
                )
            row_checksum = _require_str(
                parity_checks, "row_checksum_sha256", "protocol.parity_checks", errors
            )
            if row_checksum is not None and _SHA256_RE.fullmatch(row_checksum) is None:
                errors.append(
                    "protocol.parity_checks.row_checksum_sha256 must be a "
                    "64-char lowercase sha256 hex digest"
                )

    strategies = _get(receipt, "strategies", "receipt", errors)
    observed_results: list[tuple[str, Any, Any, Any]] = []
    if strategies is not _SENTINEL:
        if not isinstance(strategies, Mapping):
            errors.append("receipt.strategies must be a mapping")
        else:
            for name in REQUIRED_STRATEGIES:
                if name not in strategies:
                    errors.append(f"receipt.strategies missing required strategy {name!r}")
            for name, strategy_receipt in strategies.items():
                path = f"strategies.{name}"
                if not isinstance(strategy_receipt, Mapping):
                    errors.append(f"{path} must be a mapping")
                    continue
                config = _get(strategy_receipt, "config", path, errors)
                if config is not _SENTINEL and (not isinstance(config, Mapping) or not config):
                    errors.append(f"{path}.config must be a non-empty mapping")
                runs = _get(strategy_receipt, "iterations", path, errors)
                runs_observed: list[tuple[Any, Any, Any]] = []
                if runs is not _SENTINEL:
                    if not isinstance(runs, list) or not runs:
                        errors.append(f"{path}.iterations must be a non-empty list")
                    else:
                        if iterations_expected is not None and len(runs) != iterations_expected:
                            errors.append(
                                f"{path}.iterations length {len(runs)} != protocol.iterations "
                                f"{iterations_expected}"
                            )
                        for index, run in enumerate(runs):
                            result = _validate_iteration(run, f"{path}.iterations[{index}]", errors)
                            if result is not None:
                                observation = (
                                    result.get("result_row_count"),
                                    result.get("total_revenue_checksum_sha256"),
                                    result.get("row_checksum_sha256"),
                                )
                                runs_observed.append(observation)
                                observed_results.append((name, *observation))
                summary = _get(strategy_receipt, "summary", path, errors)
                if summary is not _SENTINEL:
                    summary_iterations = _require_int(
                        summary, "iterations", f"{path}.summary", errors, minimum=1
                    )
                    if (
                        summary_iterations is not None
                        and iterations_expected is not None
                        and summary_iterations != iterations_expected
                    ):
                        errors.append(
                            f"{path}.summary.iterations must equal protocol.iterations"
                        )
                    for key in _SUMMARY_METRICS:
                        _require_number(
                            summary,
                            key,
                            f"{path}.summary",
                            errors,
                            minimum=0,
                            strictly_positive=key.startswith("elapsed_seconds"),
                        )
                    _require_int(
                        summary, "result_row_count", f"{path}.summary", errors, minimum=1
                    )
                    checksum = _require_str(
                        summary, "total_revenue_checksum_sha256", f"{path}.summary", errors
                    )
                    if checksum is not None and _SHA256_RE.fullmatch(checksum) is None:
                        errors.append(
                            f"{path}.summary.total_revenue_checksum_sha256 must be a "
                            "64-char lowercase sha256 hex digest"
                        )
                    row_checksum = _require_str(
                        summary, "row_checksum_sha256", f"{path}.summary", errors
                    )
                    if row_checksum is not None and _SHA256_RE.fullmatch(row_checksum) is None:
                        errors.append(
                            f"{path}.summary.row_checksum_sha256 must be a "
                            "64-char lowercase sha256 hex digest"
                        )
                    if isinstance(summary, Mapping) and runs_observed:
                        for field_name, index in (
                            ("result_row_count", 0),
                            ("total_revenue_checksum_sha256", 1),
                            ("row_checksum_sha256", 2),
                        ):
                            summary_value = summary.get(field_name)
                            for observation in runs_observed:
                                if observation[index] != summary_value:
                                    errors.append(
                                        f"{path}.summary.{field_name} disagrees with "
                                        f"strategy iterations"
                                    )
                                    break

    if observed_results:
        row_counts = {item[1] for item in observed_results}
        checksums = {item[2] for item in observed_results}
        row_checksums = {item[3] for item in observed_results}
        if len(row_counts) > 1:
            errors.append(f"strategy result_row_count mismatch across runs: {sorted(row_counts)}")
        if len(checksums) > 1:
            errors.append("strategy total_revenue_checksum_sha256 mismatch across runs")
        if len(row_checksums) > 1:
            errors.append("strategy row_checksum_sha256 mismatch across runs")
        if isinstance(protocol, Mapping) and isinstance(protocol.get("parity_checks"), Mapping):
            parity_checks = protocol["parity_checks"]
            if parity_checks.get("result_row_count") not in (None, *row_counts):
                errors.append("protocol.parity_checks.result_row_count disagrees with strategies")
            if parity_checks.get("total_revenue_checksum_sha256") not in (
                None,
                *checksums,
            ):
                errors.append(
                    "protocol.parity_checks.total_revenue_checksum_sha256 disagrees with strategies"
                )
            if parity_checks.get("row_checksum_sha256") not in (None, *row_checksums):
                errors.append(
                    "protocol.parity_checks.row_checksum_sha256 disagrees with strategies"
                )

    finops = _get(receipt, "finops", "receipt", errors)
    if finops is not _SENTINEL:
        currency = _require_str(finops, "currency", "finops", errors)
        if currency is not None and currency != "USD":
            errors.append("finops.currency must be 'USD'")
        for key in (
            "runtime_minutes",
            "usd_per_minute",
            "usd_per_run",
            "usd_per_10m_rows",
        ):
            _require_number(finops, key, "finops", errors, strictly_positive=True)

    errors.extend(_find_placeholders(receipt))
    return list(dict.fromkeys(errors))


def _cell(value: Any) -> str:
    if value is None:
        return "PENDING_LIVE_RUN"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int):
        return f"{value:,}"
    if isinstance(value, float):
        return f"{value:,.3f}".rstrip("0").rstrip(".")
    return str(value).replace("|", "\\|").replace("\n", " ")


def _safe_path(mapping: Any, *keys: str, default: Any = None) -> Any:
    current = mapping
    for key in keys:
        if not isinstance(current, Mapping) or key not in current:
            return default
        current = current[key]
    return current


def render_markdown(receipt: Any, *, final: bool = False) -> str:
    """Render a receipt into Markdown; fail closed when ``final=True``."""
    errors = validate_receipt(receipt)
    if final and errors:
        raise ReportValidationError(
            "refusing to render final report from incomplete/placeholder receipt:\n - "
            + "\n - ".join(errors)
        )
    data: Mapping[str, Any] = receipt if isinstance(receipt, Mapping) else {}
    lines: list[str] = []
    lines.append("# DataForge v1.1 Distributed Dataproc Spark Skew Benchmark")
    lines.append("")
    if errors:
        lines.append(
            "**STATUS: DRAFT / INCOMPLETE — FINAL REPORT BLOCKED (missing or placeholder data)**"
        )
        lines.append("")
        lines.append("Validation findings:")
        for error in errors:
            lines.append(f"- {error}")
    else:
        lines.append(f"**STATUS:** {_cell(data.get('status'))}")
    lines.append("")
    lines.append(f"- Schema: `{_cell(data.get('schema_version'))}`")
    lines.append(f"- Generated (UTC): {_cell(data.get('generated_at_utc'))}")
    lines.append("")

    env = data.get("environment") if isinstance(data.get("environment"), Mapping) else {}
    lines.append("## Environment")
    lines.append("")
    lines.append("| Field | Value |")
    lines.append("|---|---|")
    for key in (
        "cluster_name",
        "project_id",
        "region",
        "image_version",
        "spark_version",
        "application_id",
        "master",
    ):
        lines.append(f"| {key} | {_cell(env.get(key))} |")
    lines.append("")

    dataset = data.get("dataset") if isinstance(data.get("dataset"), Mapping) else {}
    lines.append("## Dataset")
    lines.append("")
    lines.append("| Field | Value |")
    lines.append("|---|---|")
    for key in (
        "rows",
        "products",
        "seed",
        "top1_product_id",
        "expected_top1_share",
        "expected_top10_share",
        "staging_uri",
    ):
        lines.append(f"| {key} | {_cell(dataset.get(key))} |")
    lines.append("")

    protocol = data.get("protocol") if isinstance(data.get("protocol"), Mapping) else {}
    parity_checks = (
        protocol.get("parity_checks")
        if isinstance(protocol.get("parity_checks"), Mapping)
        else {}
    )
    lines.append("## Protocol and semantic parity")
    lines.append("")
    lines.append(f"- Iterations: {_cell(protocol.get('iterations'))}")
    lines.append(f"- Warmups: {_cell(protocol.get('warmups'))}")
    lines.append(
        f"- Cache cleared between runs: {_cell(protocol.get('cache_cleared_between_runs'))}"
    )
    lines.append(f"- Parity: {_cell(protocol.get('parity'))}")
    lines.append(
        f"- Result row count: {_cell(parity_checks.get('result_row_count'))}"
    )
    lines.append(
        "- Total revenue checksum (SHA256): "
        f"`{_cell(parity_checks.get('total_revenue_checksum_sha256'))}`"
    )
    lines.append("")

    lines.append("## Strategy results (median over timed iterations)")
    lines.append("")
    lines.append(
        "| Strategy | Iter | Wall median (s) | Wall p95 (s) | Shuffle read (B) | "
        "Remote read (B) | Local read (B) | Shuffle write (B) | Mem spill (B) | "
        "Disk spill (B) | GC (ms) | GC ratio (%) | Task p50 / p95 / max (ms) | "
        "Max/median task ratio | Result rows | Revenue checksum |"
    )
    lines.append("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|")
    strategies = data.get("strategies") if isinstance(data.get("strategies"), Mapping) else {}
    strategy_names = list(REQUIRED_STRATEGIES)
    for extra in strategies:
        if extra not in strategy_names:
            strategy_names.append(extra)
    for name in strategy_names:
        strategy = strategies.get(name)
        if not isinstance(strategy, Mapping):
            lines.append(f"| {name} | " + " | ".join(["PENDING_LIVE_RUN"] * 14) + " |")
            continue
        summary = strategy.get("summary") if isinstance(strategy.get("summary"), Mapping) else {}
        task_combo = (
            f"{_cell(summary.get('task_duration_p50_ms_median'))} / "
            f"{_cell(summary.get('task_duration_p95_ms_median'))} / "
            f"{_cell(summary.get('task_duration_max_ms_median'))}"
        )
        checksum = summary.get("total_revenue_checksum_sha256")
        checksum_cell = _cell(checksum)[:16] + "..." if isinstance(checksum, str) else _cell(checksum)
        lines.append(
            "| "
            + " | ".join(
                [
                    name,
                    _cell(summary.get("iterations")),
                    _cell(summary.get("elapsed_seconds_median")),
                    _cell(summary.get("elapsed_seconds_p95")),
                    _cell(summary.get("shuffle_read_bytes_median")),
                    _cell(summary.get("shuffle_remote_bytes_read_median")),
                    _cell(summary.get("shuffle_local_bytes_read_median")),
                    _cell(summary.get("shuffle_write_bytes_median")),
                    _cell(summary.get("memory_bytes_spilled_median")),
                    _cell(summary.get("disk_bytes_spilled_median")),
                    _cell(summary.get("jvm_gc_time_ms_median")),
                    _cell(summary.get("gc_time_ratio_pct_median")),
                    task_combo,
                    _cell(summary.get("task_max_to_median_ratio_median")),
                    _cell(summary.get("result_row_count")),
                    checksum_cell,
                ]
            )
            + " |"
        )
    lines.append("")

    lines.append("## Per-iteration receipts")
    lines.append("")
    for name in strategy_names:
        strategy = strategies.get(name)
        if not isinstance(strategy, Mapping):
            continue
        runs = strategy.get("iterations")
        if not isinstance(runs, list):
            continue
        lines.append(f"### {name}")
        lines.append("")
        lines.append(
            "| Iter | Wall (s) | Shuffle read (B) | Remote (B) | Local (B) | "
            "Shuffle write (B) | Mem spill (B) | Disk spill (B) | GC (ms) | GC ratio (%) | "
            "Task p50 (ms) | Task p95 (ms) | Task max (ms) | Max/median ratio | Result rows |"
        )
        lines.append("|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
        for index, run in enumerate(runs):
            metrics = run.get("metrics") if isinstance(run, Mapping) else {}
            result = run.get("result") if isinstance(run, Mapping) else {}
            if not isinstance(metrics, Mapping):
                metrics = {}
            if not isinstance(result, Mapping):
                result = {}
            lines.append(
                "| "
                + " | ".join(
                    [
                        _cell(run.get("iteration") if isinstance(run, Mapping) else index),
                        _cell(run.get("wall_clock_seconds") if isinstance(run, Mapping) else None),
                        _cell(metrics.get("shuffle_read_bytes")),
                        _cell(metrics.get("shuffle_remote_bytes_read")),
                        _cell(metrics.get("shuffle_local_bytes_read")),
                        _cell(metrics.get("shuffle_write_bytes")),
                        _cell(metrics.get("memory_bytes_spilled")),
                        _cell(metrics.get("disk_bytes_spilled")),
                        _cell(metrics.get("jvm_gc_time_ms")),
                        _cell(metrics.get("gc_time_ratio_pct")),
                        _cell(metrics.get("task_duration_p50_ms")),
                        _cell(metrics.get("task_duration_p95_ms")),
                        _cell(metrics.get("task_duration_max_ms")),
                        _cell(metrics.get("task_max_to_median_ratio")),
                        _cell(result.get("result_row_count")),
                    ]
                )
                + " |"
            )
        lines.append("")

    finops = data.get("finops") if isinstance(data.get("finops"), Mapping) else {}
    lines.append("## FinOps cost estimate")
    lines.append("")
    lines.append("| Metric | Value |")
    lines.append("|---|---|")
    lines.append(f"| Currency | {_cell(finops.get('currency'))} |")
    lines.append(f"| Runtime minutes | {_cell(finops.get('runtime_minutes'))} |")
    lines.append(f"| USD per minute | {_cell(finops.get('usd_per_minute'))} |")
    lines.append(f"| USD per run | {_cell(finops.get('usd_per_run'))} |")
    lines.append(f"| USD per 10M rows | {_cell(finops.get('usd_per_10m_rows'))} |")
    components = (
        finops.get("components_usd_per_hour")
        if isinstance(finops.get("components_usd_per_hour"), Mapping)
        else {}
    )
    for key in (
        "compute_total",
        "dataproc_surcharge",
        "pd_standard_disk",
        "gcs_standard_staging",
        "total",
    ):
        lines.append(f"| Hourly component: {key} | {_cell(components.get(key))} |")
    lines.append("")
    lines.append("## Provenance and limits")
    lines.append("")
    lines.append(
        "- Generated only from the structured JSON receipt produced by the live "
        "Dataproc PySpark job; no benchmark numbers are synthesized by this renderer."
    )
    lines.append(
        "- Byte, spool, GC and task-skew metrics come from the Spark REST API "
        "stage/task JSON parser (`metrics_collector.py`)."
    )
    lines.append(
        "- Costs are transparent FinOps estimates from the embedded rate card; "
        "settled GCP invoice and network egress remain external."
    )
    lines.append("")
    return "\n".join(lines)


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Render v1.1 Dataproc benchmark receipt")
    parser.add_argument("--receipt", required=True, help="Path to benchmark receipt JSON")
    parser.add_argument("--out", help="Optional Markdown output path (default stdout)")
    parser.add_argument(
        "--final",
        action="store_true",
        help="Fail closed unless the receipt is complete and placeholder-free",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    try:
        receipt = json.loads(Path(args.receipt).read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError, UnicodeDecodeError) as exc:
        print(f"FAIL: unable to read receipt JSON: {exc}", file=sys.stderr)
        return 1
    try:
        markdown = render_markdown(receipt, final=args.final)
    except ReportValidationError as exc:
        print(f"FAIL: {exc}", file=sys.stderr)
        return 1
    if args.out:
        Path(args.out).write_text(markdown, encoding="utf-8")
    else:
        print(markdown)
    if args.final:
        print(f"PASS: final Markdown report rendered to {args.out or 'stdout'}")
    elif validate_receipt(receipt):
        print(
            "WARN: incomplete receipt rendered as DRAFT only; --final will fail closed",
            file=sys.stderr,
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
