#!/usr/bin/env python3
"""State-aware dbt Slim CI runner (`state:modified+` with `--defer --state`)."""

from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import sys
import tempfile
from collections.abc import Mapping
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_PROJECT_DIR = REPO_ROOT / "dbt" / "dataforge"
DEFAULT_SELECTOR = "state:modified+"
DEFAULT_MAX_BYTES_BILLED = 1073741824
MAX_BYTES_BILLED_CAP = 10 * 1024**3
DEFAULT_TIMEOUT_SECONDS = 900
OFFLINE_TARGETS = frozenset({"offline", "soak_offline", "lakehouse_offline", "prod_state"})


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _default_dbt_bin() -> str:
    return os.environ.get("DBT_BIN") or shutil.which("dbt") or "dbt"


def validate_max_bytes_billed(value: int) -> int:
    """Enforce a positive FinOps ceiling on BigQuery bytes billed."""
    if value <= 0 or value > MAX_BYTES_BILLED_CAP:
        raise ValueError(
            f"--max-bytes-billed must be within 1..{MAX_BYTES_BILLED_CAP} bytes (10 GiB cap)"
        )
    return value


def validate_state_dir(state_dir: Path) -> Path:
    """Ensure the baseline dbt state directory exists and contains manifest.json."""
    resolved = state_dir.resolve()
    manifest = resolved / "manifest.json"
    if not manifest.is_file():
        raise ValueError(f"Baseline dbt manifest not found at {manifest}")
    return resolved


def build_dbt_command(
    *,
    dbt_bin: str,
    mode: str,
    project_dir: Path,
    target: str,
    state_dir: Path,
    selector: str = DEFAULT_SELECTOR,
    profiles_dir: Path | None = None,
    favor_state: bool = False,
    defer: bool | None = None,
    dbt_vars: str | None = None,
) -> list[str]:
    """Construct the deterministic dbt ls or dbt build Slim CI command."""
    if mode not in {"list", "build"}:
        raise ValueError(f"Unsupported mode: {mode!r}")

    subcommand = "ls" if mode == "list" else "build"
    use_defer = (mode == "build") if defer is None else defer

    cmd: list[str] = [
        dbt_bin,
        subcommand,
        "--project-dir",
        str(project_dir),
        "--target",
        target,
        "--select",
        selector,
        "--state",
        str(state_dir),
    ]
    if profiles_dir is not None:
        cmd.extend(["--profiles-dir", str(profiles_dir)])
    if use_defer:
        cmd.append("--defer")
    if favor_state and use_defer:
        cmd.append("--favor-state")
    if dbt_vars:
        cmd.extend(["--vars", dbt_vars])
    if mode == "list":
        cmd.extend(
            [
                "--output",
                "json",
                "--output-keys",
                "unique_id",
                "name",
                "resource_type",
                "--quiet",
            ]
        )
    cmd.extend(
        [
            "--no-partial-parse",
            "--no-send-anonymous-usage-stats",
            "--no-version-check",
        ]
    )
    return cmd


def build_dbt_env(
    *,
    max_bytes_billed: int,
    project_id: str | None = None,
    base_env: Mapping[str, str] | None = None,
) -> dict[str, str]:
    """Build subprocess environment variables carrying the FinOps bytes-billed guard."""
    validate_max_bytes_billed(max_bytes_billed)
    env = dict(os.environ if base_env is None else base_env)
    env["DBT_DATAFORGE_MAX_BYTES_BILLED"] = str(max_bytes_billed)
    if project_id:
        env["DBT_DATAFORGE_PROJECT_ID"] = project_id
    return env


def parse_selected_nodes(stdout: str) -> list[dict[str, str]]:
    """Extract selected dbt nodes from `dbt ls --output json` stdout, ignoring log lines."""
    nodes: list[dict[str, str]] = []
    for raw_line in stdout.splitlines():
        line = raw_line.strip()
        if not line or not line.startswith("{"):
            continue
        try:
            item = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(item, dict) and "unique_id" in item:
            nodes.append(
                {
                    "unique_id": str(item["unique_id"]),
                    "name": str(item.get("name", "")),
                    "resource_type": str(item.get("resource_type", "")),
                }
            )
    return nodes


def _resolve_live_project_id(explicit: str | None, env: Mapping[str, str]) -> str:
    return (
        (explicit or "").strip()
        or env.get("DBT_DATAFORGE_PROJECT_ID", "").strip()
        or env.get("GCP_PROJECT_ID", "").strip()
        or env.get("DATAFORGE_LAKEHOUSE_PROJECT_ID", "").strip()
    )


def run_slim_ci(
    *,
    mode: str,
    target: str,
    state_dir: Path,
    project_dir: Path = DEFAULT_PROJECT_DIR,
    profiles_dir: Path | None = None,
    dbt_bin: str | None = None,
    selector: str = DEFAULT_SELECTOR,
    max_bytes_billed: int = DEFAULT_MAX_BYTES_BILLED,
    favor_state: bool = False,
    defer: bool | None = None,
    dbt_vars: str | None = None,
    project_id: str | None = None,
    dry_run: bool = False,
    timeout_seconds: int = DEFAULT_TIMEOUT_SECONDS,
    runner: Any = None,
    base_env: Mapping[str, str] | None = None,
) -> tuple[dict[str, Any], int]:
    """Validate inputs and plan or execute state-aware dbt Slim CI."""
    validate_max_bytes_billed(max_bytes_billed)
    resolved_state = validate_state_dir(state_dir)
    resolved_project = project_dir.resolve()
    resolved_dbt_bin = dbt_bin or _default_dbt_bin()
    env_source = os.environ if base_env is None else base_env
    resolved_project_id = _resolve_live_project_id(project_id, env_source)

    if mode == "build" and not dry_run:
        if target in OFFLINE_TARGETS:
            raise ValueError(
                f"--mode build requires a live BigQuery target, got offline target {target!r}"
            )
        if not resolved_project_id:
            raise ValueError(
                "Live --mode build requires --project-id or DBT_DATAFORGE_PROJECT_ID / GCP_PROJECT_ID"
            )

    temp_profiles_cm: tempfile.TemporaryDirectory[str] | None = None
    effective_profiles = profiles_dir
    if effective_profiles is None and target in OFFLINE_TARGETS and not dry_run:
        example_profile = resolved_project / "profiles.example.yml"
        if example_profile.is_file():
            temp_profiles_cm = tempfile.TemporaryDirectory(prefix="dbt_slim_profiles_")
            effective_profiles = Path(temp_profiles_cm.name)
            shutil.copy2(example_profile, effective_profiles / "profiles.yml")

    try:
        cmd = build_dbt_command(
            dbt_bin=resolved_dbt_bin,
            mode=mode,
            project_dir=resolved_project,
            target=target,
            state_dir=resolved_state,
            selector=selector,
            profiles_dir=effective_profiles,
            favor_state=favor_state,
            defer=defer,
            dbt_vars=dbt_vars,
        )
        env = build_dbt_env(
            max_bytes_billed=max_bytes_billed,
            project_id=resolved_project_id or None,
            base_env=env_source,
        )

        receipt: dict[str, Any] = {
            "tool": "dbt_slim_ci",
            "generated_at_utc": _utc_now_iso(),
            "mode": mode,
            "dry_run": dry_run,
            "target": target,
            "selector": selector,
            "state_dir": str(resolved_state),
            "maximum_bytes_billed": max_bytes_billed,
            "command": cmd,
        }

        if dry_run:
            receipt["selected_nodes"] = []
            receipt["selected_count"] = 0
            receipt["returncode"] = 0
            receipt["passed"] = True
            return receipt, 0

        run_fn = runner or subprocess.run
        proc = run_fn(
            cmd,
            cwd=REPO_ROOT,
            env=env,
            capture_output=True,
            text=True,
            check=False,
            timeout=timeout_seconds,
        )
        rc = int(getattr(proc, "returncode", 1))
        stdout = str(getattr(proc, "stdout", "") or "")
        stderr = str(getattr(proc, "stderr", "") or "")
        receipt["returncode"] = rc

        if mode == "list":
            nodes = parse_selected_nodes(stdout)
            receipt["selected_nodes"] = nodes
            receipt["selected_unique_ids"] = [node["unique_id"] for node in nodes]
            receipt["selected_count"] = len(nodes)
        else:
            receipt["stdout_tail"] = stdout.strip()[-1000:]

        if rc != 0:
            detail = (stderr or stdout).strip()[-1000:]
            if detail:
                receipt["error_detail"] = detail
            receipt["passed"] = False
            return receipt, rc

        receipt["passed"] = True
        return receipt, 0
    finally:
        if temp_profiles_cm is not None:
            temp_profiles_cm.cleanup()


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", choices=("list", "build"), default="list")
    parser.add_argument("--target", default="lakehouse_offline")
    parser.add_argument("--state-dir", type=Path, required=True)
    parser.add_argument("--project-dir", type=Path, default=DEFAULT_PROJECT_DIR)
    parser.add_argument("--profiles-dir", type=Path, default=None)
    parser.add_argument("--dbt-bin", default=None)
    parser.add_argument("--selector", default=DEFAULT_SELECTOR)
    parser.add_argument(
        "--max-bytes-billed",
        type=int,
        default=int(os.environ.get("MAX_BYTES_BILLED", str(DEFAULT_MAX_BYTES_BILLED))),
    )
    parser.add_argument("--project-id", default=None)
    parser.add_argument("--vars", dest="dbt_vars", default=None)
    parser.add_argument("--favor-state", action="store_true")
    parser.add_argument("--defer", dest="defer", action="store_true", default=None)
    parser.add_argument("--no-defer", dest="defer", action="store_false")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--timeout-seconds", type=int, default=DEFAULT_TIMEOUT_SECONDS)
    parser.add_argument("--receipt", type=Path, default=None)
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    try:
        receipt, rc = run_slim_ci(
            mode=args.mode,
            target=args.target,
            state_dir=args.state_dir,
            project_dir=args.project_dir,
            profiles_dir=args.profiles_dir,
            dbt_bin=args.dbt_bin,
            selector=args.selector,
            max_bytes_billed=args.max_bytes_billed,
            favor_state=args.favor_state,
            defer=args.defer,
            dbt_vars=args.dbt_vars,
            project_id=args.project_id,
            dry_run=args.dry_run,
            timeout_seconds=args.timeout_seconds,
        )
    except ValueError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2

    if args.receipt is not None:
        args.receipt.parent.mkdir(parents=True, exist_ok=True)
        args.receipt.write_text(
            json.dumps(receipt, sort_keys=True, indent=2) + "\n",
            encoding="utf-8",
        )
    print(json.dumps(receipt, sort_keys=True))
    return rc


if __name__ == "__main__":
    raise SystemExit(main())
