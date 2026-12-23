"""Transparent pure-Python GCP Dataproc FinOps cost calculator for v1.1."""

from __future__ import annotations

import argparse
import json
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

CURRENCY = "USD"
HOURS_PER_MONTH = 730.0
DATAPROC_SURCHARGE_PER_VCPU_HOUR = 0.01
PD_STANDARD_USD_PER_GB_MONTH = 0.04
GCS_STANDARD_USD_PER_GB_MONTH = 0.02
DEFAULT_SPOT_DISCOUNT = 0.60


@dataclass(frozen=True)
class MachineRate:
    """us-central1 Compute Engine on-demand rate card for one machine type."""

    name: str
    vcpu: int
    memory_gb: float
    usd_per_vcpu_hour: float
    usd_per_gb_hour: float

    @property
    def usd_per_hour(self) -> float:
        return self.vcpu * self.usd_per_vcpu_hour + self.memory_gb * self.usd_per_gb_hour


# Published us-central1 N2/E2 on-demand list-rate components (USD).
MACHINE_RATES: dict[str, MachineRate] = {
    "n2-standard-4": MachineRate(
        name="n2-standard-4",
        vcpu=4,
        memory_gb=16.0,
        usd_per_vcpu_hour=0.031611,
        usd_per_gb_hour=0.004237,
    ),
    "e2-standard-4": MachineRate(
        name="e2-standard-4",
        vcpu=4,
        memory_gb=16.0,
        usd_per_vcpu_hour=0.021811,
        usd_per_gb_hour=0.002923,
    ),
}


def _positive(name: str, value: float) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{name} must be a positive number")
    if value <= 0:
        raise ValueError(f"{name} must be positive")
    return float(value)


def _non_negative(name: str, value: float) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{name} must be a non-negative number")
    if value < 0:
        raise ValueError(f"{name} must be non-negative")
    return float(value)


def calculate_run_cost(
    *,
    runtime_minutes: float,
    rows: int,
    master_machine_type: str = "n2-standard-4",
    worker_machine_type: str = "n2-standard-4",
    secondary_worker_machine_type: str | None = None,
    worker_count: int = 2,
    spot_worker_count: int = 0,
    spot_discount: float = DEFAULT_SPOT_DISCOUNT,
    master_disk_gb: int = 50,
    worker_disk_gb: int = 50,
    staging_gb: float = 0.0,
    dataproc_surcharge_per_vcpu_hour: float = DATAPROC_SURCHARGE_PER_VCPU_HOUR,
    pd_standard_usd_per_gb_month: float = PD_STANDARD_USD_PER_GB_MONTH,
    gcs_standard_usd_per_gb_month: float = GCS_STANDARD_USD_PER_GB_MONTH,
    hours_per_month: float = HOURS_PER_MONTH,
) -> dict[str, Any]:
    """Return exact USD-per-minute, USD-per-run and USD-per-10M-row FinOps math."""
    minutes = _positive("runtime_minutes", runtime_minutes)
    if isinstance(rows, bool) or not isinstance(rows, int) or rows <= 0:
        raise ValueError("rows must be a positive integer")
    if isinstance(worker_count, bool) or not isinstance(worker_count, int) or worker_count < 0:
        raise ValueError("worker_count must be a non-negative integer")
    if isinstance(spot_worker_count, bool) or not isinstance(spot_worker_count, int) or spot_worker_count < 0:
        raise ValueError("spot_worker_count must be a non-negative integer")
    if worker_count + spot_worker_count < 1:
        raise ValueError("at least one worker is required")
    if worker_count + spot_worker_count > 6:
        raise ValueError("worker_count + spot_worker_count exceeds hard cap of 6")
    if isinstance(master_disk_gb, bool) or not isinstance(master_disk_gb, int) or master_disk_gb < 0:
        raise ValueError("master_disk_gb must be a non-negative integer")
    if isinstance(worker_disk_gb, bool) or not isinstance(worker_disk_gb, int) or worker_disk_gb < 0:
        raise ValueError("worker_disk_gb must be a non-negative integer")
    if not (0.0 <= float(spot_discount) < 1.0):
        raise ValueError("spot_discount must be in [0, 1)")
    _positive("hours_per_month", hours_per_month)
    _non_negative("staging_gb", staging_gb)
    _non_negative("dataproc_surcharge_per_vcpu_hour", dataproc_surcharge_per_vcpu_hour)
    _non_negative("pd_standard_usd_per_gb_month", pd_standard_usd_per_gb_month)
    _non_negative("gcs_standard_usd_per_gb_month", gcs_standard_usd_per_gb_month)

    if master_machine_type not in MACHINE_RATES:
        raise ValueError(f"unsupported master_machine_type {master_machine_type!r}")
    if worker_machine_type not in MACHINE_RATES:
        raise ValueError(f"unsupported worker_machine_type {worker_machine_type!r}")
    secondary_type = secondary_worker_machine_type or worker_machine_type
    if secondary_type not in MACHINE_RATES:
        raise ValueError(f"unsupported secondary_worker_machine_type {secondary_type!r}")

    master_rate = MACHINE_RATES[master_machine_type]
    worker_rate = MACHINE_RATES[worker_machine_type]
    secondary_rate = MACHINE_RATES[secondary_type]
    spot_multiplier = 1.0 - float(spot_discount)

    master_compute_hour = master_rate.usd_per_hour
    primary_workers_compute_hour = worker_rate.usd_per_hour * worker_count
    spot_workers_on_demand_hour = secondary_rate.usd_per_hour * spot_worker_count
    spot_workers_compute_hour = spot_workers_on_demand_hour * spot_multiplier
    spot_savings_hour = spot_workers_on_demand_hour - spot_workers_compute_hour
    compute_hour = master_compute_hour + primary_workers_compute_hour + spot_workers_compute_hour

    total_vcpus = (
        master_rate.vcpu
        + worker_rate.vcpu * worker_count
        + secondary_rate.vcpu * spot_worker_count
    )
    dataproc_surcharge_hour = total_vcpus * float(dataproc_surcharge_per_vcpu_hour)

    total_disk_gb = master_disk_gb + (worker_count + spot_worker_count) * worker_disk_gb
    disk_hour = total_disk_gb * float(pd_standard_usd_per_gb_month) / float(hours_per_month)
    storage_hour = float(staging_gb) * float(gcs_standard_usd_per_gb_month) / float(
        hours_per_month
    )

    total_hour = compute_hour + dataproc_surcharge_hour + disk_hour + storage_hour
    runtime_hours = minutes / 60.0
    usd_per_minute = total_hour / 60.0
    usd_per_run = total_hour * runtime_hours
    usd_per_10m_rows = usd_per_run * (10_000_000.0 / rows)

    return {
        "currency": CURRENCY,
        "runtime_minutes": round(minutes, 6),
        "runtime_hours": round(runtime_hours, 6),
        "rows": rows,
        "cluster_shape": {
            "master_machine_type": master_machine_type,
            "master_count": 1,
            "worker_machine_type": worker_machine_type,
            "worker_count": worker_count,
            "spot_worker_machine_type": secondary_type,
            "spot_worker_count": spot_worker_count,
            "spot_discount": round(float(spot_discount), 6),
            "total_vcpus": total_vcpus,
            "total_disk_gb": total_disk_gb,
            "staging_gb": round(float(staging_gb), 6),
        },
        "components_usd_per_hour": {
            "master_compute": round(master_compute_hour, 8),
            "primary_workers_compute": round(primary_workers_compute_hour, 8),
            "spot_workers_compute": round(spot_workers_compute_hour, 8),
            "spot_workers_on_demand_compute": round(spot_workers_on_demand_hour, 8),
            "spot_savings_vs_on_demand": round(spot_savings_hour, 8),
            "compute_total": round(compute_hour, 8),
            "dataproc_surcharge": round(dataproc_surcharge_hour, 8),
            "pd_standard_disk": round(disk_hour, 8),
            "gcs_standard_staging": round(storage_hour, 8),
            "total": round(total_hour, 8),
        },
        "spot_savings": {
            "spot_compute_usd_per_hour": round(spot_workers_compute_hour, 8),
            "equivalent_on_demand_usd_per_hour": round(spot_workers_on_demand_hour, 8),
            "savings_usd_per_hour": round(spot_savings_hour, 8),
            "savings_pct_vs_on_demand_spot_workers": round(
                (spot_savings_hour / spot_workers_on_demand_hour * 100.0)
                if spot_workers_on_demand_hour > 0
                else 0.0,
                3,
            ),
            "savings_pct_vs_all_on_demand_compute": round(
                (spot_savings_hour / (master_compute_hour + primary_workers_compute_hour + spot_workers_on_demand_hour) * 100.0),
                3,
            ),
        },
        "dataproc_surcharge": {
            "usd_per_vcpu_hour": round(float(dataproc_surcharge_per_vcpu_hour), 6),
            "total_vcpus": total_vcpus,
            "usd_per_hour": round(dataproc_surcharge_hour, 8),
            "usd_per_run": round(dataproc_surcharge_hour * runtime_hours, 8),
        },
        "hourly_rate_usd": round(total_hour, 8),
        "usd_per_minute": round(usd_per_minute, 8),
        "usd_per_run": round(usd_per_run, 8),
        "usd_per_10m_rows": round(usd_per_10m_rows, 8),
        "rate_card": {
            "region": "us-central1",
            "dataproc_surcharge_per_vcpu_hour": float(dataproc_surcharge_per_vcpu_hour),
            "pd_standard_usd_per_gb_month": float(pd_standard_usd_per_gb_month),
            "gcs_standard_usd_per_gb_month": float(gcs_standard_usd_per_gb_month),
            "hours_per_month": float(hours_per_month),
            "machines": {
                name: {
                    "vcpu": rate.vcpu,
                    "memory_gb": rate.memory_gb,
                    "usd_per_vcpu_hour": rate.usd_per_vcpu_hour,
                    "usd_per_gb_hour": rate.usd_per_gb_hour,
                    "usd_per_hour": round(rate.usd_per_hour, 8),
                }
                for name, rate in MACHINE_RATES.items()
            },
        },
    }


def estimate_from_terraform_shape(
    terraform_outputs: Mapping[str, Any], *, runtime_minutes: float, rows: int, staging_gb: float = 0.0
) -> dict[str, Any]:
    """Convenience wrapper for future live runbook wiring of Terraform outputs."""
    return calculate_run_cost(
        runtime_minutes=runtime_minutes,
        rows=rows,
        worker_count=int(terraform_outputs.get("worker_count", 2)),
        spot_worker_count=int(terraform_outputs.get("spot_worker_count", 0)),
        staging_gb=staging_gb,
    )


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="GCP Dataproc v1.1 FinOps calculator")
    parser.add_argument("--runtime-minutes", type=float, default=15.0)
    parser.add_argument("--rows", type=int, default=20_000_000)
    parser.add_argument("--worker-count", type=int, default=2)
    parser.add_argument("--spot-worker-count", type=int, default=0)
    parser.add_argument("--staging-gb", type=float, default=0.0)
    parser.add_argument("--spot-discount", type=float, default=DEFAULT_SPOT_DISCOUNT)
    parser.add_argument("--json", action="store_true", help="Emit JSON breakdown")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    result = calculate_run_cost(
        runtime_minutes=args.runtime_minutes,
        rows=args.rows,
        worker_count=args.worker_count,
        spot_worker_count=args.spot_worker_count,
        staging_gb=args.staging_gb,
        spot_discount=args.spot_discount,
    )
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
