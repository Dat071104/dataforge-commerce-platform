"""Per-check reviewed override validation and audit recording (RFC-001 A2)."""
from __future__ import annotations

import argparse
import json
import re
import sys
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import yaml

from .results import DQResult

REPO_ROOT = Path(__file__).resolve().parents[3]
DEFAULT_OVERRIDES_PATH = REPO_ROOT / "quality" / "gx" / "check_overrides.yml"
MAX_OVERRIDE_DURATION = timedelta(days=7)
ALLOWED_ACTIONS = frozenset({"downgrade_p2"})
_CHECK_ID_PATTERN = re.compile(r"^[A-Z0-9]+(?:\.[A-Z0-9_]+)+$")


class OverrideValidationError(ValueError):
    """Raised when a per-check override violates A2 review or expiry policy."""


@dataclass(frozen=True)
class CheckOverride:
    """Single reviewed, time-bounded per-check severity downgrade."""

    check_id: str
    action: str
    reason: str
    owner: str
    issue: str
    reviewed_at: datetime
    expires_at: datetime
    original_severity: str = "P1"
    target_severity: str = "P2"

    def audit_fields(self) -> dict[str, Any]:
        """Return structured non-sensitive fields recorded in ``dq_results.observed``."""
        return {
            "override_applied": True,
            "override_action": self.action,
            "original_severity": self.original_severity,
            "effective_severity": self.target_severity,
            "override_reason": self.reason,
            "override_owner": self.owner,
            "override_issue": self.issue,
            "override_reviewed_at": self.reviewed_at.astimezone(timezone.utc)
            .isoformat(timespec="seconds")
            .replace("+00:00", "Z"),
            "override_expires_at": self.expires_at.astimezone(timezone.utc)
            .isoformat(timespec="seconds")
            .replace("+00:00", "Z"),
        }


def _parse_utc_timestamp(raw: object, field_name: str) -> datetime:
    if isinstance(raw, datetime):
        dt = raw
    elif isinstance(raw, str) and raw.strip():
        normalized = raw.strip().replace("Z", "+00:00")
        try:
            dt = datetime.fromisoformat(normalized)
        except ValueError as exc:
            raise OverrideValidationError(f"{field_name} must be valid ISO-8601 UTC") from exc
    else:
        raise OverrideValidationError(f"{field_name} is required as ISO-8601 UTC")
    if dt.tzinfo is None:
        raise OverrideValidationError(f"{field_name} must include timezone offset or Z")
    return dt.astimezone(timezone.utc)


def _require_non_empty_text(raw: object, field_name: str) -> str:
    if not isinstance(raw, str) or not raw.strip():
        raise OverrideValidationError(f"override {field_name} must be a non-empty string")
    return raw.strip()


def reject_global_rollback(target: str) -> None:
    """Reject global or wildcard rollbacks such as '*' or 'DQ_ENFORCE=warn'."""
    normalized = target.strip().upper()
    if normalized in {"*", "ALL", "GLOBAL", "DQ_ENFORCE", "DQ_ENFORCE=WARN"} or "*" in normalized or "?" in normalized:
        raise OverrideValidationError(
            "global switches or wildcard targets cannot be used as an incident rollback; use a reviewed per-check override"
        )


def parse_override_entry(
    raw: Mapping[str, Any],
    *,
    now: datetime | None = None,
) -> CheckOverride:
    """Validate one reviewed per-check override entry."""
    reference_now = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    check_id = _require_non_empty_text(raw.get("check_id"), "check_id")
    reject_global_rollback(check_id)
    if not _CHECK_ID_PATTERN.fullmatch(check_id):
        raise OverrideValidationError(
            f"override check_id must name one specific catalog check, got {check_id!r}"
        )

    action = _require_non_empty_text(raw.get("action"), "action").lower()
    if action not in ALLOWED_ACTIONS:
        raise OverrideValidationError(
            f"unsupported override action {action!r}; allowed: {sorted(ALLOWED_ACTIONS)}"
        )

    target_severity = str(raw.get("severity", raw.get("target_severity", "P2"))).strip().upper()
    if target_severity != "P2":
        raise OverrideValidationError("per-check overrides may only downgrade a check to P2")

    reason = _require_non_empty_text(raw.get("reason"), "reason")
    owner = _require_non_empty_text(raw.get("owner"), "owner")
    issue = _require_non_empty_text(raw.get("issue"), "issue")
    reviewed_at = _parse_utc_timestamp(raw.get("reviewed_at"), "reviewed_at")
    expires_at = _parse_utc_timestamp(raw.get("expires_at"), "expires_at")

    if expires_at <= reviewed_at:
        raise OverrideValidationError(f"override for {check_id} must expire after reviewed_at")
    if expires_at - reviewed_at > MAX_OVERRIDE_DURATION:
        raise OverrideValidationError(
            f"override for {check_id} exceeds maximum 7-day duration from reviewed_at"
        )
    if expires_at <= reference_now:
        raise OverrideValidationError(f"override for {check_id} has expired")
    if expires_at - reference_now > MAX_OVERRIDE_DURATION:
        raise OverrideValidationError(
            f"override for {check_id} exceeds maximum 7-day remaining window"
        )

    return CheckOverride(
        check_id=check_id,
        action=action,
        reason=reason,
        owner=owner,
        issue=issue,
        reviewed_at=reviewed_at,
        expires_at=expires_at,
        target_severity=target_severity,
    )


def build_override_map(
    entries: Sequence[CheckOverride | Mapping[str, Any]],
    *,
    now: datetime | None = None,
) -> dict[str, CheckOverride]:
    """Validate a sequence of overrides and return an unambiguous check_id mapping."""
    resolved: dict[str, CheckOverride] = {}
    reference_now = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    for entry in entries:
        override = (
            entry
            if isinstance(entry, CheckOverride)
            else parse_override_entry(entry, now=reference_now)
        )
        # Re-validate preconstructed CheckOverride instances so expiry/global guards cannot be bypassed.
        if isinstance(entry, CheckOverride):
            override = parse_override_entry(
                {
                    "check_id": entry.check_id,
                    "action": entry.action,
                    "severity": entry.target_severity,
                    "reason": entry.reason,
                    "owner": entry.owner,
                    "issue": entry.issue,
                    "reviewed_at": entry.reviewed_at,
                    "expires_at": entry.expires_at,
                },
                now=reference_now,
            )
        if override.check_id in resolved:
            raise OverrideValidationError(
                f"duplicate per-check override for {override.check_id}"
            )
        resolved[override.check_id] = override
    return resolved


def load_check_overrides(
    path: Path = DEFAULT_OVERRIDES_PATH,
    *,
    now: datetime | None = None,
) -> dict[str, CheckOverride]:
    """Load and fail-closed validate reviewed per-check overrides from YAML."""
    document = yaml.safe_load(path.read_text(encoding="utf-8"))
    if not isinstance(document, Mapping):
        raise OverrideValidationError("override file must contain a YAML mapping")
    entries = document.get("overrides", [])
    if not isinstance(entries, list):
        raise OverrideValidationError("override file 'overrides' field must be a list")
    return build_override_map(entries, now=now)


def apply_check_override(
    result: DQResult,
    overrides: Mapping[str, CheckOverride],
    *,
    now: datetime | None = None,
) -> DQResult:
    """Apply a matching reviewed P1->P2 override and embed full audit fields in ``observed``."""
    override = overrides.get(result.check_id)
    if override is None:
        return result
    reference_now = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    if override.expires_at <= reference_now or override.expires_at - override.reviewed_at > MAX_OVERRIDE_DURATION:
        raise OverrideValidationError(f"override for {result.check_id} is expired or exceeds 7 days")

    try:
        observed = json.loads(result.observed)
    except json.JSONDecodeError:
        observed = {"summary": result.observed}
    if not isinstance(observed, dict):
        observed = {"summary": observed}

    if result.severity != "P1":
        # Non-P1 checks keep their status, but still record that an override entry exists.
        observed["override_configured"] = override.audit_fields()
        return replace(result, observed=json.dumps(observed, sort_keys=True, default=str))

    audit = {
        **override.audit_fields(),
        "original_status": result.status,
    }
    observed.update(audit)
    new_status = "WARN" if result.status == "FAIL" else result.status
    return replace(
        result,
        severity=override.target_severity,
        status=new_status,
        observed=json.dumps(observed, sort_keys=True, default=str),
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--path", type=Path, default=DEFAULT_OVERRIDES_PATH)
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args(argv)
    try:
        overrides = load_check_overrides(args.path)
    except (OSError, yaml.YAMLError, OverrideValidationError) as exc:
        print(json.dumps({"status": "FAIL", "error": str(exc)}, sort_keys=True), file=sys.stderr)
        return 1
    if args.check:
        print(
            json.dumps(
                {
                    "status": "PASS",
                    "count": len(overrides),
                    "check_ids": sorted(overrides),
                },
                sort_keys=True,
            )
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
