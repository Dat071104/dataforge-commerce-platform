"""Pure domain orchestration contracts and no-cloud dry-run for M5 daily soak."""

from __future__ import annotations

import argparse
import hashlib
import json
import re
from collections.abc import Sequence
from dataclasses import asdict, dataclass
from datetime import date, datetime, timedelta, timezone
from typing import Any
from zoneinfo import ZoneInfo

from dataforge.generator_v2.hr import raise_not_implemented

DOMAINS: tuple[str, ...] = ("commerce", "weather")
HR_EXTENSION_HOOK = "hr"
SOAK_TIMEZONE = "Asia/Ho_Chi_Minh"
SOAK_WINDOW_DAYS = 14
CANONICAL_SCHEDULE_HOUR_ICT = 9
CANONICAL_SCHEDULE_MINUTE_ICT = 0
SOAK_SLO_HOUR_ICT = 10
SOAK_SLO_MINUTE_ICT = 0

ALLOWED_SOAK_DATASETS = frozenset(
    {"m_soak_raw", "m_soak_core", "m_soak_marts", "m_soak_dq"}
)
PROTECTED_DATASETS = frozenset(
    {
        "dataforge_dq",
        "dbt_scd2_proof_history",
        "dbt_scd2_proof_input",
        "dbt_weather_mini3",
        "dbt_weather_mini3_full",
        "dbt_week7",
        "dbt_week7_full",
        "gold",
        "gold_weather_mini3",
        "gold_week7",
        "m3_dev",
        "ops",
        "pii_safe",
        "restricted_pii",
        "silver",
        "staging",
        "weather_mini3",
    }
)

ORDERED_STAGES: tuple[str, ...] = (
    "generator_daily",
    "pg16_load",
    "incremental_extract_bronze",
    "weather_cloud_run",
    "dbt_candidate_build",
    "dq_gates_enforce",
    "wap_publish",
    "write_run_metadata",
    "notify_soak_status",
)


@dataclass(frozen=True)
class DailyRunSpec:
    """Frozen business/schedule coordinates for one M5 daily soak DagRun."""

    run_id: str
    dag_run_id: str
    logical_date: date
    business_date: date
    as_of: datetime
    lookback_days: int
    dq_mode: str = "enforce"
    dry_run: bool = True
    domains: tuple[str, ...] = DOMAINS
    slo_deadline_ict: datetime | None = None
    slo_deadline_utc: datetime | None = None


def compute_slo_deadline(logical_date: date | datetime) -> tuple[datetime, datetime]:
    """Return absolute (10:00 ICT, UTC) publication SLO deadline on the run's logical date."""
    ict_tz = ZoneInfo(SOAK_TIMEZONE)
    if isinstance(logical_date, datetime):
        localized = (
            logical_date.astimezone(ict_tz)
            if logical_date.tzinfo is not None
            else logical_date.replace(tzinfo=ict_tz)
        )
        run_day = localized.date()
    else:
        run_day = logical_date
    deadline_ict = datetime(
        run_day.year,
        run_day.month,
        run_day.day,
        SOAK_SLO_HOUR_ICT,
        SOAK_SLO_MINUTE_ICT,
        0,
        tzinfo=ict_tz,
    )
    return deadline_ict, deadline_ict.astimezone(timezone.utc)


@dataclass(frozen=True)
class RunClockDecision:
    """Canonical schedule & SLO eligibility outcome for one DAGRun clock evaluation."""

    canonical_logical_date: bool
    run_classification: str
    slo_qualifying: bool
    is_late_recovery: bool
    slo_deadline_ict: datetime | None
    slo_deadline_utc: datetime | None


def is_canonical_logical_date(logical_date: datetime | None) -> bool:
    """Return True iff logical_date is tz-aware and hits exact 09:00:00 Asia/Ho_Chi_Minh."""
    if logical_date is None or logical_date.tzinfo is None:
        return False
    localized = logical_date.astimezone(ZoneInfo(SOAK_TIMEZONE))
    return (
        localized.hour == CANONICAL_SCHEDULE_HOUR_ICT
        and localized.minute == CANONICAL_SCHEDULE_MINUTE_ICT
        and localized.second == 0
        and localized.microsecond == 0
    )


def normalize_enum_text(raw: Any, default: str = "") -> str:
    """Return lowercase trimmed `.value` for `(str, Enum)` SDK values, or normalized default."""
    fallback = str(default or "").strip().lower()
    if raw is None:
        return fallback
    extracted = getattr(raw, "value", raw)
    if extracted is None:
        return fallback
    cleaned = str(extracted).strip().lower()
    return cleaned or fallback


def parse_validated_recovery_business_date(
    raw_value: Any,
    *,
    run_type: str,
    is_recovery: bool,
    soak_start_date: date,
    soak_end_date: date | None = None,
    today_ict: date | None = None,
) -> date | None:
    """Validate optional manual recovery_business_date inside [T0-1, E-1) and strictly in the past."""
    if raw_value is None:
        return None
    normalized_type = normalize_enum_text(run_type, default="manual")
    if normalized_type != "manual":
        raise ValueError("recovery_business_date applies only to manual DagRuns")
    if not is_recovery:
        raise ValueError("recovery_business_date requires is_recovery=true")
    if not isinstance(raw_value, str):
        raise ValueError("recovery_business_date must be a YYYY-MM-DD string")
    cleaned = raw_value.strip()
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", cleaned):
        raise ValueError(f"recovery_business_date must match YYYY-MM-DD (got {raw_value!r})")
    try:
        parsed = date.fromisoformat(cleaned)
    except ValueError as exc:
        raise ValueError(f"recovery_business_date is not a valid calendar date: {raw_value!r}") from exc

    resolved_end = (
        soak_end_date
        if soak_end_date is not None
        else soak_start_date + timedelta(days=SOAK_WINDOW_DAYS)
    )
    # Scheduled day D_k in [T0, E) processes business_date = D_k - 1, so valid business dates span [T0-1, E-1).
    window_start = soak_start_date - timedelta(days=1)
    window_end = resolved_end - timedelta(days=1)
    if parsed < window_start or parsed >= window_end:
        raise ValueError(
            f"recovery_business_date {parsed.isoformat()} is outside soak business-date window "
            f"[{window_start.isoformat()}, {window_end.isoformat()})"
        )
    current_ict = today_ict or datetime.now(ZoneInfo(SOAK_TIMEZONE)).date()
    if parsed >= current_ict:
        raise ValueError(
            f"recovery_business_date {parsed.isoformat()} must be a past date before {current_ict.isoformat()}"
        )
    return parsed


def classify_soak_run(
    *,
    logical_date: datetime | None,
    run_type: str = "scheduled",
    is_recovery: bool = False,
    allow_off_slo_diagnostic: bool = False,
    recovery_business_date: date | None = None,
    published_at: datetime | None = None,
) -> RunClockDecision:
    """Enforce canonical 09:00 ICT logical_date for SLO runs; reject or quarantine off-SLO manual runs."""
    normalized_type = normalize_enum_text(run_type, default="manual")
    canonical = is_canonical_logical_date(logical_date)
    if recovery_business_date is not None:
        if normalized_type != "manual" or not is_recovery:
            raise ValueError(
                "recovery_business_date applies only to manual recovery DagRuns with is_recovery=true"
            )
        dl_ict: datetime | None = None
        dl_utc: datetime | None = None
        if canonical and logical_date is not None:
            dl_ict, dl_utc = compute_slo_deadline(logical_date)
        return RunClockDecision(
            canonical_logical_date=canonical,
            run_classification="RECOVERY",
            slo_qualifying=False,
            is_late_recovery=True,
            slo_deadline_ict=dl_ict,
            slo_deadline_utc=dl_utc,
        )
    if logical_date is None or not canonical:
        if not allow_off_slo_diagnostic:
            raise ValueError(
                "Soak DAG requires canonical 09:00:00 Asia/Ho_Chi_Minh logical_date "
                f"(got logical_date={logical_date!r}, run_type={normalized_type!r}); "
                "set allow_off_slo_diagnostic=True for non-SLO diagnostic runs"
            )
        return RunClockDecision(
            canonical_logical_date=False,
            run_classification="OFF_SLO_DIAGNOSTIC",
            slo_qualifying=False,
            is_late_recovery=False,
            slo_deadline_ict=None,
            slo_deadline_utc=None,
        )

    assert logical_date is not None
    deadline_ict, deadline_utc = compute_slo_deadline(logical_date)
    late_recovery = bool(
        is_recovery
        or (published_at is not None and published_at.astimezone(timezone.utc) > deadline_utc)
    )
    if normalized_type != "scheduled" and is_recovery:
        classification = "RECOVERY"
        qualifying = False
    elif normalized_type != "scheduled":
        classification = "MANUAL_CANONICAL"
        qualifying = False
    else:
        classification = "SCHEDULED"
        qualifying = True

    return RunClockDecision(
        canonical_logical_date=True,
        run_classification=classification,
        slo_qualifying=qualifying and not late_recovery,
        is_late_recovery=late_recovery,
        slo_deadline_ict=deadline_ict,
        slo_deadline_utc=deadline_utc,
    )


@dataclass(frozen=True)
class RunMetadataRecord:
    """Durable metadata row contract for m_soak_dq.run_metadata."""

    run_id: str
    dag_run_id: str
    logical_date: str
    business_date: str
    started_at: str
    ended_at: str
    layer_counts: dict[str, int]
    expected_controls: dict[str, int]
    actual_controls: dict[str, int]
    gate_verdicts: dict[str, str]
    job_ids: list[str]
    billed_bytes: int
    slot_ms: int
    publication_version: str
    status: str
    error: str | None
    head_sha: str
    image_digest: str
    contract_version: str
    estimated_cost_usd: float


def validate_soak_dataset(dataset: str) -> str:
    """Fail closed if a soak path attempts to write outside m_soak_*."""
    cleaned = dataset.strip()
    if cleaned in PROTECTED_DATASETS:
        raise ValueError(f"refusing write to protected dataset: {cleaned}")
    if cleaned not in ALLOWED_SOAK_DATASETS:
        raise ValueError(f"dataset {cleaned!r} is outside allowed M5 soak destinations")
    return cleaned


def resolve_domain_stage_tasks(domains: tuple[str, ...] = DOMAINS) -> dict[str, tuple[str, ...]]:
    """Build domain-scoped ingestion/extract task IDs from DOMAINS; HR stays unimplemented."""
    if not domains:
        raise ValueError("at least one soak domain must be configured")
    mapping: dict[str, tuple[str, ...]] = {}
    for domain in domains:
        if domain == HR_EXTENSION_HOOK:
            raise_not_implemented()
        if domain == "commerce":
            mapping[domain] = (
                "commerce_generator_daily",
                "commerce_pg16_load",
                "commerce_incremental_extract_bronze",
            )
        elif domain == "weather":
            mapping[domain] = ("weather_cloud_run",)
        else:
            raise ValueError(f"unsupported soak domain: {domain}")
    return mapping


def derive_run_id(dag_run_id: str, logical_date: date) -> str:
    """Derive deterministic M5 run_id consistently across resolver and fallback builders."""
    return hashlib.sha256(f"m5:{dag_run_id}:{logical_date.isoformat()}".encode()).hexdigest()[:24]


def build_run_spec(
    *,
    logical_date: date,
    dag_run_id: str,
    business_date: date | None = None,
    lookback_days: int = 1,
    dq_mode: str = "enforce",
    dry_run: bool = True,
    domains: tuple[str, ...] = DOMAINS,
) -> DailyRunSpec:
    """Validate and freeze daily soak execution inputs without reading cloud state."""
    if dq_mode not in {"enforce", "warn", "block"}:
        raise ValueError("dq_mode must be 'enforce', 'warn', or 'block'")
    if isinstance(lookback_days, bool) or lookback_days < 0 or lookback_days > 30:
        raise ValueError("lookback_days must be between 0 and 30")
    resolved_business = (
        business_date if business_date is not None else logical_date - timedelta(days=1)
    )
    if resolved_business > logical_date:
        raise ValueError("business_date cannot exceed logical_date")
    resolve_domain_stage_tasks(domains)
    run_id = derive_run_id(dag_run_id, logical_date)
    as_of = datetime(
        logical_date.year, logical_date.month, logical_date.day, 2, 0, 0, tzinfo=timezone.utc
    )
    deadline_ict, deadline_utc = compute_slo_deadline(logical_date)
    return DailyRunSpec(
        run_id=run_id,
        dag_run_id=dag_run_id,
        logical_date=logical_date,
        business_date=resolved_business,
        as_of=as_of,
        lookback_days=lookback_days,
        dq_mode=dq_mode,
        dry_run=dry_run,
        domains=domains,
        slo_deadline_ict=deadline_ict,
        slo_deadline_utc=deadline_utc,
    )


def run_local_dry_run(
    logical_date: date,
    *,
    dag_run_id: str = "manual__local_dry_run",
    domains: tuple[str, ...] = DOMAINS,
    dq_mode: str = "enforce",
) -> dict[str, Any]:
    """Execute a complete no-cloud local dry run of the M5 soak task sequence."""
    spec = build_run_spec(
        logical_date=logical_date,
        dag_run_id=dag_run_id,
        dq_mode=dq_mode,
        dry_run=True,
        domains=domains,
    )
    domain_tasks = resolve_domain_stage_tasks(spec.domains)
    for target in ("m_soak_raw", "m_soak_core", "m_soak_marts", "m_soak_dq"):
        validate_soak_dataset(target)

    executed_stages: list[str] = list(ORDERED_STAGES)
    started = spec.as_of.isoformat().replace("+00:00", "Z")
    ended = (spec.as_of + timedelta(seconds=42)).isoformat().replace("+00:00", "Z")
    metadata = RunMetadataRecord(
        run_id=spec.run_id,
        dag_run_id=spec.dag_run_id,
        logical_date=spec.logical_date.isoformat(),
        business_date=spec.business_date.isoformat(),
        started_at=started,
        ended_at=ended,
        layer_counts={"raw": 0, "core": 0, "marts": 0, "dq": 0},
        expected_controls={"commerce_orders": 0, "weather_rows": 0},
        actual_controls={"commerce_orders": 0, "weather_rows": 0},
        gate_verdicts={"G0": "DRY_RUN", "G1": "DRY_RUN", "G2": "DRY_RUN"},
        job_ids=[],
        billed_bytes=0,
        slot_ms=0,
        publication_version=f"dryrun-skeleton-{spec.run_id[:12]}",
        status="DRY_RUN_SKELETON",
        error=None,
        head_sha="local-dry-run",
        image_digest="local-dry-run",
        contract_version="1.0.0",
        estimated_cost_usd=0.0,
    )
    heartbeat = {
        "event_type": "SOAK_HEARTBEAT",
        "phase": "m5",
        "run_id": spec.run_id,
        "logical_date": spec.logical_date.isoformat(),
        "slo_deadline_ict": spec.slo_deadline_ict.isoformat() if spec.slo_deadline_ict else None,
        "slo_deadline_utc": spec.slo_deadline_utc.isoformat().replace("+00:00", "Z")
        if spec.slo_deadline_utc
        else None,
        "status": metadata.status,
        "skeleton": True,
        "severity": "INFO",
    }
    return {
        "dry_run": True,
        "cloud_writes": 0,
        "domains": list(spec.domains),
        "domain_tasks": {k: list(v) for k, v in domain_tasks.items()},
        "ordered_stages": executed_stages,
        "run_metadata": asdict(metadata),
        "heartbeat_event": heartbeat,
        "receipt_digest": hashlib.sha256(
            json.dumps(asdict(metadata), sort_keys=True).encode("utf-8")
        ).hexdigest(),
    }


def main(argv: Sequence[str] | None = None) -> int:
    """Small offline M5.2 dry-run CLI exercising task boundaries without cloud or PG."""
    parser = argparse.ArgumentParser(description="Run offline M5.2 soak dry-run simulation.")
    parser.add_argument("--logical-date", type=date.fromisoformat, default=date(2026, 12, 5))
    parser.add_argument("--dq-mode", choices=("enforce", "warn", "block"), default="enforce")
    parser.add_argument("--dry-run", action="store_true", default=True)
    args = parser.parse_args(list(argv) if argv is not None else None)
    receipt = run_local_dry_run(args.logical_date, dq_mode=args.dq_mode)
    print(json.dumps(receipt, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
