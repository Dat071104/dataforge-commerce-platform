"""Run one M2 generator profile and emit a reproducible local receipt."""

from __future__ import annotations

import argparse
import ctypes
import importlib
import json
import os
import subprocess
import sys
import time
from datetime import date, datetime
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))


class _ProcessMemoryCounters(ctypes.Structure):
    _fields_ = [
        ("cb", ctypes.c_uint32),
        ("PageFaultCount", ctypes.c_uint32),
        ("PeakWorkingSetSize", ctypes.c_size_t),
        ("WorkingSetSize", ctypes.c_size_t),
        ("QuotaPeakPagedPoolUsage", ctypes.c_size_t),
        ("QuotaPagedPoolUsage", ctypes.c_size_t),
        ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t),
        ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
        ("PagefileUsage", ctypes.c_size_t),
        ("PeakPagefileUsage", ctypes.c_size_t),
    ]


def _peak_working_set_bytes() -> tuple[int, str]:
    if os.name == "nt":
        from ctypes import wintypes

        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        psapi = ctypes.WinDLL("psapi", use_last_error=True)
        kernel32.GetCurrentProcess.restype = wintypes.HANDLE
        psapi.GetProcessMemoryInfo.argtypes = (
            wintypes.HANDLE,
            ctypes.POINTER(_ProcessMemoryCounters),
            wintypes.DWORD,
        )
        psapi.GetProcessMemoryInfo.restype = wintypes.BOOL
        counters = _ProcessMemoryCounters()
        counters.cb = ctypes.sizeof(counters)
        if not psapi.GetProcessMemoryInfo(
            kernel32.GetCurrentProcess(), ctypes.byref(counters), counters.cb
        ):
            raise ctypes.WinError(ctypes.get_last_error())
        return int(counters.PeakWorkingSetSize), "GetProcessMemoryInfo.PeakWorkingSetSize"
    resource = importlib.import_module("resource")
    usage = int(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)
    scale = 1 if sys.platform == "darwin" else 1024
    method = "resource.getrusage.ru_maxrss_bytes" if scale == 1 else "resource.getrusage.ru_maxrss_kib"
    return usage * scale, method


def _default_output(profile: str, seed: int, run_date: date | None) -> Path:
    path = Path(".local") / "m2" / "data" / f"{profile}-seed{seed}"
    if profile == "daily" and run_date is not None:
        path = path.with_name(f"daily-seed{seed}-{run_date.isoformat()}")
    return path


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile", choices=("medium", "large", "daily"), required=True)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--date", type=date.fromisoformat)
    parser.add_argument("--out", type=Path)
    args = parser.parse_args()
    if args.profile == "daily" and args.date is None:
        parser.error("--date is required for daily")
    if args.profile != "daily" and args.date is not None:
        parser.error("--date applies only to daily")

    from dataforge.generator_v2 import generate_dataset

    output = args.out or _default_output(args.profile, args.seed, args.date)
    started = time.perf_counter()
    manifest: dict[str, Any] = generate_dataset(
        args.profile,
        seed=args.seed,
        output=output,
        business_date=args.date,
    )
    wall_seconds = time.perf_counter() - started
    if manifest.get("noop") is True:
        print("NOOP")
        return 0
    data_files = manifest["files"]
    total_bytes = sum(int(item["bytes"]) for item in data_files)
    manifest_bytes = (output / "_MANIFEST.json").stat().st_size
    git_sha = subprocess.run(
        ["git", "rev-parse", "HEAD"],
        cwd=ROOT,
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()
    peak_working_set_bytes, peak_memory_method = _peak_working_set_bytes()
    receipt = {
        "command": f".venv/Scripts/python.exe scripts/m2_generate_profile.py --profile {args.profile} --seed {args.seed}"
        + (f" --date {args.date.isoformat()}" if args.date is not None else ""),
        "recorded_at_ict": datetime.now().astimezone().isoformat(timespec="seconds"),
        "exit_code": 0,
        "profile": args.profile,
        "seed": args.seed,
        "date": args.date.isoformat() if args.date is not None else None,
        "wall_seconds": round(wall_seconds, 3),
        "peak_working_set_bytes": peak_working_set_bytes,
        "peak_memory_method": peak_memory_method,
        "tables": manifest["tables"],
        "total_lines": manifest["total_lines"],
        "total_bytes": total_bytes + manifest_bytes,
        "data_file_bytes": total_bytes,
        "manifest_bytes": manifest_bytes,
        "manifest_sha256": manifest["manifest_sha256"],
        "git_sha": git_sha,
        "metrics": manifest.get("metrics", {}),
        "anomaly_counts": manifest.get("anomaly_counts", {}),
    }
    print(json.dumps(receipt, ensure_ascii=False, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
