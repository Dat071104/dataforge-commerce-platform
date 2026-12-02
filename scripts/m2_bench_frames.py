"""Benchmark fresh-process pandas and Polars work on the medium profile."""

from __future__ import annotations

import argparse
import ctypes
import hashlib
import importlib
import json
import os
import platform
import subprocess
import sys
import tempfile
import time
from collections.abc import Sequence
from pathlib import Path
from typing import Any, cast

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "src"))

OPERATIONS = ("read", "filter", "join", "groupby", "write")


class _ProcessMemoryCounters(ctypes.Structure):
    _fields_ = [
        ("cb", ctypes.c_uint32),
        ("PageFaultCount", ctypes.c_uint32),
        ("PeakWorkingSetSize", ctypes.c_size_t),
        ("WorkingSetSize", ctypes.c_size_t),
        ("QuotaPeakPagedPoolUsage", ctypes.c_size_t),
        ("PagedPoolUsage", ctypes.c_size_t),
        ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t),
        ("NonPagedPoolUsage", ctypes.c_size_t),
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


def _part_paths(source: Path, table: str) -> list[str]:
    return [str(path) for path in sorted((source / table).glob("part-*.csv"))]


def _warm_file_cache(source: Path) -> None:
    """Read the medium inputs once before timed subprocesses; do not flush caches."""
    for table in ("orders", "order_items"):
        for filename in _part_paths(source, table):
            with Path(filename).open("rb") as stream:
                while stream.read(8 * 1024 * 1024):
                    pass


def _pandas_frames(source: Path) -> tuple[Any, Any]:
    return _pandas_orders(source), _pandas_items(source)


def _pandas_orders(source: Path) -> Any:
    import pandas as pd

    return pd.concat([pd.read_csv(path) for path in _part_paths(source, "orders")], ignore_index=True)


def _pandas_items(source: Path) -> Any:
    import pandas as pd

    return pd.concat(
        [pd.read_csv(path) for path in _part_paths(source, "order_items")], ignore_index=True
    )


def _polars_frames(source: Path) -> tuple[Any, Any]:
    return _polars_orders(source), _polars_items(source)


def _polars_orders(source: Path) -> Any:
    import polars as pl

    return pl.concat([pl.read_csv(path) for path in _part_paths(source, "orders")])


def _polars_items(source: Path) -> Any:
    import polars as pl

    return pl.concat([pl.read_csv(path) for path in _part_paths(source, "order_items")])


def _pandas_joined(source: Path) -> Any:
    orders, items = _pandas_frames(source)
    orders = orders.drop_duplicates(subset=["order_id"], keep="first")
    items = items.drop_duplicates(subset=["order_item_id"], keep="first")
    return items.merge(
        orders[["order_id", "order_date", "province_id", "status"]],
        on="order_id",
        how="inner",
        validate="many_to_one",
    )


def _pandas_group(source: Path) -> list[dict[str, object]]:

    joined = _pandas_joined(source)
    basis_points = (joined["discount_pct"] * 10_000).round().astype("int64")
    joined["net_amount"] = (
        joined["quantity"].astype("int64")
        * joined["unit_price"].astype("int64")
        * (10_000 - basis_points)
        // 10_000
    )
    joined["month"] = joined["order_date"].astype("string").str.slice(0, 7)
    grouped = (
        joined.groupby(["province_id", "month"], as_index=False, dropna=False)
        .agg(net_amount=("net_amount", "sum"), order_count=("order_id", "nunique"))
        .sort_values(["province_id", "month"])
    )
    return [
        {
            "province_id": str(row.province_id),
            "month": str(row.month),
            "net_amount": int(row.net_amount),
            "order_count": int(row.order_count),
        }
        for row in grouped.itertuples(index=False)
    ]


def _polars_joined(source: Path) -> Any:
    orders, items = _polars_frames(source)
    return items.join(
        orders.unique(subset=["order_id"], keep="first", maintain_order=True)
        .select("order_id", "order_date", "province_id", "status"),
        on="order_id",
        how="inner",
    ).unique(subset=["order_item_id"], keep="first", maintain_order=True)


def _polars_group(source: Path) -> list[dict[str, object]]:
    import polars as pl

    joined = _polars_joined(source).with_columns(
        (
            pl.col("quantity").cast(pl.Int64)
            * pl.col("unit_price").cast(pl.Int64)
            * (10_000 - (pl.col("discount_pct") * 10_000).round(0).cast(pl.Int64))
            // 10_000
        ).alias("net_amount"),
        pl.col("order_date").cast(pl.String).str.slice(0, 7).alias("month"),
    )
    grouped = (
        joined.group_by("province_id", "month")
        .agg(
            pl.col("net_amount").sum().alias("net_amount"),
            pl.col("order_id").n_unique().alias("order_count"),
        )
        .sort(["province_id", "month"])
    )
    return [
        {
            "province_id": str(row["province_id"]),
            "month": str(row["month"]),
            "net_amount": int(row["net_amount"]),
            "order_count": int(row["order_count"]),
        }
        for row in grouped.iter_rows(named=True)
    ]


def _lazy_polars_group(source: Path) -> list[dict[str, object]]:
    import polars as pl

    orders = pl.scan_csv(str(source / "orders" / "part-*.csv"))
    items = pl.scan_csv(str(source / "order_items" / "part-*.csv"))
    joined = items.join(
        orders.unique(subset=["order_id"], keep="first", maintain_order=True)
        .select("order_id", "order_date", "province_id", "status"),
        on="order_id",
        how="inner",
    ).unique(subset=["order_item_id"], keep="first", maintain_order=True).with_columns(
        (
            pl.col("quantity").cast(pl.Int64)
            * pl.col("unit_price").cast(pl.Int64)
            * (10_000 - (pl.col("discount_pct") * 10_000).round(0).cast(pl.Int64))
            // 10_000
        ).alias("net_amount"),
        pl.col("order_date").cast(pl.String).str.slice(0, 7).alias("month"),
    )
    grouped = (
        joined.group_by("province_id", "month")
        .agg(
            pl.col("net_amount").sum().alias("net_amount"),
            pl.col("order_id").n_unique().alias("order_count"),
        )
        .sort(["province_id", "month"])
        .collect()
    )
    return [
        {
            "province_id": str(row["province_id"]),
            "month": str(row["month"]),
            "net_amount": int(row["net_amount"]),
            "order_count": int(row["order_count"]),
        }
        for row in grouped.iter_rows(named=True)
    ]


def _worker(library: str, operation: str, source: Path, output: Path) -> dict[str, Any]:
    started = time.perf_counter()
    group_rows: list[dict[str, object]] | None = None
    output_bytes = 0
    if library == "pandas":
        import pandas as pd
        import pyarrow

        if operation == "read":
            orders, items = _pandas_frames(source)
            rows = len(orders) + len(items)
        elif operation == "filter":
            orders = _pandas_orders(source).drop_duplicates(subset=["order_id"], keep="first")
            filtered = orders.loc[
                orders["status"].eq("delivered")
                & orders["order_date"].between("2024-01-01", "2024-03-31")
            ]
            rows = len(filtered)
        elif operation == "join":
            joined = _pandas_joined(source)
            rows = len(joined)
        elif operation == "groupby":
            group_rows = _pandas_group(source)
            rows = len(group_rows)
        elif operation == "write":
            joined = _pandas_joined(source)
            output.mkdir(parents=True, exist_ok=True)
            path = output / "joined.parquet"
            joined.to_parquet(path, engine="pyarrow", compression="zstd", index=False)
            output_bytes = path.stat().st_size
            rows = len(joined)
        else:
            raise ValueError(f"unsupported pandas operation: {operation}")
        versions = {
            "python": platform.python_version(),
            "pandas": pd.__version__,
            "pyarrow": pyarrow.__version__,
        }
    elif library == "polars":
        import polars as pl
        import pyarrow

        if operation == "read":
            orders, items = _polars_frames(source)
            rows = orders.height + items.height
        elif operation == "filter":
            orders = _polars_orders(source).unique(
                subset=["order_id"], keep="first", maintain_order=True
            )
            filtered = orders.filter(
                (pl.col("status") == "delivered")
                & (pl.col("order_date") >= "2024-01-01")
                & (pl.col("order_date") <= "2024-03-31")
            )
            rows = filtered.height
        elif operation == "join":
            joined = _polars_joined(source)
            rows = joined.height
        elif operation == "groupby":
            group_rows = _polars_group(source)
            rows = len(group_rows)
        elif operation == "write":
            joined = _polars_joined(source)
            output.mkdir(parents=True, exist_ok=True)
            path = output / "joined.parquet"
            joined.write_parquet(path, compression="zstd")
            output_bytes = path.stat().st_size
            rows = joined.height
        elif operation == "lazy_pipeline":
            group_rows = _lazy_polars_group(source)
            rows = len(group_rows)
        else:
            raise ValueError(f"unsupported Polars operation: {operation}")
        versions = {
            "python": platform.python_version(),
            "polars": pl.__version__,
            "pyarrow": pyarrow.__version__,
        }
    else:
        raise ValueError(f"unsupported frame library: {library}")
    peak_memory_bytes, peak_memory_method = _peak_working_set_bytes()
    return {
        "library": library,
        "operation": operation,
        "wall_seconds": time.perf_counter() - started,
        "peak_working_set_bytes": peak_memory_bytes,
        "peak_memory_method": peak_memory_method,
        "rows": int(rows),
        "output_bytes": output_bytes,
        "group_rows": group_rows,
        "versions": versions,
    }


def _run_worker(library: str, operation: str, source: Path) -> dict[str, Any]:
    with tempfile.TemporaryDirectory(prefix="dataforge-frames-") as temp:
        output = Path(temp) / "write"
        result = subprocess.run(
            [
                sys.executable, str(Path(__file__).resolve()),
                "--worker", library, operation,
                "--source", str(source.resolve()), "--out", str(output),
            ],
            cwd=ROOT,
            capture_output=True,
            text=True,
            check=False,
            timeout=900,
        )
        if result.returncode != 0:
            raise RuntimeError(f"{library}/{operation} worker failed: {result.stderr}")
        return cast(dict[str, Any], json.loads(result.stdout))


def _summarize(values: Sequence[float]) -> dict[str, float]:
    if not values:
        raise ValueError("at least one measurement is required")
    ordered = sorted(float(value) for value in values)
    middle = len(ordered) // 2
    median = (
        ordered[middle]
        if len(ordered) % 2
        else (ordered[middle - 1] + ordered[middle]) / 2.0
    )
    return {"median": median, "min": ordered[0], "max": ordered[-1]}


def run_benchmark(source: Path, *, runs: int = 5) -> dict[str, Any]:
    if runs != 5:
        raise ValueError("M2 acceptance requires exactly five fresh-process runs")
    if not (source / "_MANIFEST.json").is_file():
        raise FileNotFoundError(f"medium profile manifest missing under {source}")
    _warm_file_cache(source)
    raw_runs: dict[str, list[dict[str, Any]]] = {}
    library_operations = {
        "pandas": OPERATIONS,
        "polars": (*OPERATIONS, "lazy_pipeline"),
    }
    for library, operations in library_operations.items():
        for operation in operations:
            key = f"{library}.{operation}"
            raw_runs[key] = [_run_worker(library, operation, source) for _ in range(runs)]

    pandas_groups = [run["group_rows"] for run in raw_runs["pandas.groupby"]]
    polars_groups = [run["group_rows"] for run in raw_runs["polars.groupby"]]
    expected = pandas_groups[0]
    equality = all(rows == expected for rows in pandas_groups + polars_groups)
    if not equality:
        raise ValueError("pandas and Polars group-by results differ")

    summaries: dict[str, dict[str, Any]] = {}
    versions: dict[str, str] = {}
    for key, runs_for_operation in raw_runs.items():
        first = runs_for_operation[0]
        versions.update(first["versions"])
        summaries[key] = {
            "wall_seconds": _summarize([float(run["wall_seconds"]) for run in runs_for_operation]),
            "peak_working_set_bytes_max": max(
                int(run["peak_working_set_bytes"]) for run in runs_for_operation
            ),
            "peak_memory_method": first["peak_memory_method"],
            "rows": int(first["rows"]),
            "output_bytes": max(int(run["output_bytes"]) for run in runs_for_operation),
        }
    return {
        "method": {
            "runs_per_operation": runs,
            "process_isolation": "one fresh subprocess per measured run",
            "file_cache": "warmed by one sequential read of all order and item parts; no cache flush",
            "group_by_results_equal": equality,
        },
        "versions": versions,
        "operations": summaries,
        "group_result_sha256": hashlib.sha256(
            json.dumps(expected, sort_keys=True, separators=(",", ":")).encode("utf-8")
        ).hexdigest(),
        "runs": raw_runs,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, default=Path(".local/m2/data/medium-seed42"))
    parser.add_argument("--runs", type=int, default=5)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--worker", nargs=2, metavar=("LIBRARY", "OPERATION"))
    parser.add_argument("--out", type=Path, default=Path("."))
    args = parser.parse_args()
    if args.worker:
        print(json.dumps(_worker(args.worker[0], args.worker[1], args.source, args.out), sort_keys=True))
        return 0
    result = run_benchmark(args.source, runs=args.runs)
    encoded = json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True) + "\n"
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(encoded, encoding="utf-8")
    print(encoded, end="")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
