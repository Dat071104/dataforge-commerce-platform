"""M5 soak orchestration contracts, domain helpers, and local dry-run runner."""

from .platform import (
    ALLOWED_SOAK_DATASETS,
    DOMAINS,
    HR_EXTENSION_HOOK,
    ORDERED_STAGES,
    PROTECTED_DATASETS,
    DailyRunSpec,
    RunClockDecision,
    RunMetadataRecord,
    build_run_spec,
    classify_soak_run,
    compute_slo_deadline,
    is_canonical_logical_date,
    resolve_domain_stage_tasks,
    run_local_dry_run,
    validate_soak_dataset,
)

__all__ = [
    "ALLOWED_SOAK_DATASETS",
    "DOMAINS",
    "HR_EXTENSION_HOOK",
    "ORDERED_STAGES",
    "PROTECTED_DATASETS",
    "DailyRunSpec",
    "RunClockDecision",
    "RunMetadataRecord",
    "build_run_spec",
    "classify_soak_run",
    "compute_slo_deadline",
    "is_canonical_logical_date",
    "resolve_domain_stage_tasks",
    "run_local_dry_run",
    "validate_soak_dataset",
]
