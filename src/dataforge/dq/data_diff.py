"""Tolerant FLOAT64 + NULL-parity CI data diff (RFC-001 A3)."""
from __future__ import annotations

import argparse
import json
import math
import re
import sys
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import date
from typing import Any

CHECK_ID = "CI.DATA_DIFF_REVIEW"
DEFAULT_FLOAT_TOLERANCE = 1e-6
FLOAT_COLUMNS: tuple[str, ...] = (
    "precipitation_mm",
    "temp_max_c",
    "precipitation_7d_mm",
    "temp_max_30d_mean_c",
    "temp_max_30d_anomaly_c",
)
EXACT_COLUMNS: tuple[str, ...] = (
    "rain_day",
    "precipitation_observed_days_7d",
    "temp_max_observed_days_30d",
)
_IDENTIFIER_RE = re.compile(r"^[A-Za-z0-9_-]{1,128}$")


@dataclass(frozen=True)
class DataDiffSummary:
    check_id: str
    status: str  # PASS | FAIL | REVIEWED_PASS
    prod_rows: int
    ci_rows: int
    prod_only: int
    ci_only: int
    value_mismatches: int
    tolerance: float
    reviewed_ack: bool
    mismatched_keys: tuple[tuple[str, str], ...]

    @property
    def has_diff(self) -> bool:
        return (
            self.prod_rows != self.ci_rows
            or self.prod_only > 0
            or self.ci_only > 0
            or self.value_mismatches > 0
        )

    @property
    def passed(self) -> bool:
        return not self.has_diff or self.reviewed_ack

    def as_dict(self) -> dict[str, Any]:
        return {
            "check_id": self.check_id,
            "status": self.status,
            "prod_rows": self.prod_rows,
            "ci_rows": self.ci_rows,
            "prod_only": self.prod_only,
            "ci_only": self.ci_only,
            "value_mismatches": self.value_mismatches,
            "tolerance": self.tolerance,
            "reviewed_ack": self.reviewed_ack,
            "passed": self.passed,
            "mismatched_keys": [list(item) for item in self.mismatched_keys],
        }


def _is_missing_number(value: object) -> bool:
    if value is None:
        return True
    if isinstance(value, bool):
        return False
    if isinstance(value, float):
        return math.isnan(value)
    if type(value).__name__ == "NAType":
        return True
    try:
        return math.isnan(float(value))  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return False


def float_equal_with_null_parity(
    left: object,
    right: object,
    *,
    tolerance: float = DEFAULT_FLOAT_TOLERANCE,
) -> bool:
    """Compare two numeric values with pandas NaN/SQL NULL parity and tolerance."""
    left_missing = _is_missing_number(left)
    right_missing = _is_missing_number(right)
    if left_missing and right_missing:
        return True
    if left_missing or right_missing:
        return False
    if isinstance(left, bool) or isinstance(right, bool):
        return False
    return abs(float(left) - float(right)) <= tolerance  # type: ignore[arg-type]


def _row_key(row: Mapping[str, Any]) -> tuple[str, str]:
    province = str(row["province_id"])
    obs = row["observation_date"]
    obs_str = obs.isoformat() if isinstance(obs, date) else str(obs)
    return province, obs_str


def compare_weather_mart_rows(
    prod_rows: Iterable[Mapping[str, Any]],
    ci_rows: Iterable[Mapping[str, Any]],
    *,
    tolerance: float = DEFAULT_FLOAT_TOLERANCE,
    reviewed_ack: bool = False,
) -> DataDiffSummary:
    """Evaluate prod vs CI mart rows using FLOAT64 tolerance and strict NULL parity."""
    if tolerance < 0:
        raise ValueError("tolerance must be non-negative")
    prod_list = list(prod_rows)
    ci_list = list(ci_rows)
    prod_map = {_row_key(row): row for row in prod_list}
    ci_map = {_row_key(row): row for row in ci_list}
    prod_keys = set(prod_map)
    ci_keys = set(ci_map)

    prod_only_keys = sorted(prod_keys - ci_keys)
    ci_only_keys = sorted(ci_keys - prod_keys)
    mismatch_keys: list[tuple[str, str]] = []

    for key in sorted(prod_keys & ci_keys):
        p_row = prod_map[key]
        c_row = ci_map[key]
        row_matches = True
        for col in FLOAT_COLUMNS:
            if not float_equal_with_null_parity(
                p_row.get(col),
                c_row.get(col),
                tolerance=tolerance,
            ):
                row_matches = False
                break
        if row_matches:
            for col in EXACT_COLUMNS:
                if p_row.get(col) != c_row.get(col):
                    row_matches = False
                    break
        if not row_matches:
            mismatch_keys.append(key)

    row_count_mismatch = len(prod_list) != len(ci_list)
    has_diff = bool(row_count_mismatch or prod_only_keys or ci_only_keys or mismatch_keys)
    status = "PASS" if not has_diff else ("REVIEWED_PASS" if reviewed_ack else "FAIL")
    return DataDiffSummary(
        check_id=CHECK_ID,
        status=status,
        prod_rows=len(prod_list),
        ci_rows=len(ci_list),
        prod_only=len(prod_only_keys) + len(mismatch_keys),
        ci_only=len(ci_only_keys) + len(mismatch_keys),
        value_mismatches=len(mismatch_keys),
        tolerance=tolerance,
        reviewed_ack=reviewed_ack,
        mismatched_keys=tuple(mismatch_keys),
    )


def _float_parity_sql(col: str, tolerance: float) -> str:
    return (
        f"((prod.{col} IS NULL AND ci.{col} IS NULL) OR "
        f"(prod.{col} IS NOT NULL AND ci.{col} IS NOT NULL AND "
        f"NOT IS_NAN(CAST(prod.{col} AS FLOAT64)) AND "
        f"NOT IS_NAN(CAST(ci.{col} AS FLOAT64)) AND "
        f"ABS(CAST(prod.{col} AS FLOAT64) - CAST(ci.{col} AS FLOAT64)) <= {tolerance}))"
    )


def build_tolerant_mart_diff_sql(
    *,
    project_id: str,
    prod_dataset: str,
    ci_dataset: str,
    as_of_date: str,
    tolerance: float = DEFAULT_FLOAT_TOLERANCE,
) -> str:
    """Render BigQuery SQL matching ``dq_float_equal`` tolerance and strict NULL parity."""
    for label, value in (
        ("project_id", project_id),
        ("prod_dataset", prod_dataset),
        ("ci_dataset", ci_dataset),
    ):
        if not _IDENTIFIER_RE.fullmatch(value):
            raise ValueError(f"invalid {label}: {value!r}")
    parsed_date = date.fromisoformat(as_of_date)
    if parsed_date.isoformat() != as_of_date:
        raise ValueError("as_of_date must use canonical YYYY-MM-DD")
    if tolerance < 0:
        raise ValueError("tolerance must be non-negative")

    predicates = [
        f"(prod.{col} IS NOT DISTINCT FROM ci.{col})" for col in EXACT_COLUMNS
    ] + [_float_parity_sql(col, tolerance) for col in FLOAT_COLUMNS]
    all_match_expr = " AND\n      ".join(predicates)

    return f"""
WITH prod AS (
  SELECT *
  FROM `{project_id}.{prod_dataset}.mart_weather_province_daily`
  WHERE observation_date BETWEEN DATE_SUB(DATE "{as_of_date}", INTERVAL 6 DAY)
    AND DATE "{as_of_date}"
), ci AS (
  SELECT *
  FROM `{project_id}.{ci_dataset}.mart_weather_province_daily`
  WHERE observation_date BETWEEN DATE_SUB(DATE "{as_of_date}", INTERVAL 6 DAY)
    AND DATE "{as_of_date}"
), paired AS (
  SELECT
    prod.province_id IS NULL AS missing_in_prod,
    ci.province_id IS NULL AS missing_in_ci,
    CASE
      WHEN prod.province_id IS NULL OR ci.province_id IS NULL THEN FALSE
      ELSE (
      {all_match_expr}
      )
    END AS rows_equal
  FROM prod
  FULL OUTER JOIN ci
    ON prod.province_id = ci.province_id
   AND prod.observation_date = ci.observation_date
)
SELECT
  (SELECT COUNT(*) FROM prod) AS prod_rows,
  (SELECT COUNT(*) FROM ci) AS ci_rows,
  COUNTIF(missing_in_ci OR (NOT missing_in_prod AND NOT missing_in_ci AND NOT rows_equal)) AS prod_only,
  COUNTIF(missing_in_prod OR (NOT missing_in_prod AND NOT missing_in_ci AND NOT rows_equal)) AS ci_only,
  COUNTIF(NOT missing_in_prod AND NOT missing_in_ci AND NOT rows_equal) AS value_mismatches
FROM paired
""".strip()


def evaluate_counts(
    *,
    prod_rows: int,
    ci_rows: int,
    prod_only: int,
    ci_only: int,
    value_mismatches: int = 0,
    tolerance: float = DEFAULT_FLOAT_TOLERANCE,
    reviewed_ack: bool = False,
) -> DataDiffSummary:
    """Enforce CI.DATA_DIFF_REVIEW verdict on SQL query counts."""
    has_diff = prod_rows != ci_rows or prod_only > 0 or ci_only > 0 or value_mismatches > 0
    status = "PASS" if not has_diff else ("REVIEWED_PASS" if reviewed_ack else "FAIL")
    return DataDiffSummary(
        check_id=CHECK_ID,
        status=status,
        prod_rows=prod_rows,
        ci_rows=ci_rows,
        prod_only=prod_only,
        ci_only=ci_only,
        value_mismatches=value_mismatches,
        tolerance=tolerance,
        reviewed_ack=reviewed_ack,
        mismatched_keys=(),
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="command", required=True)

    render = subparsers.add_parser("sql", help="emit BigQuery tolerant data-diff SQL")
    render.add_argument("--project", required=True)
    render.add_argument("--prod-dataset", default="dbt_weather_mini3")
    render.add_argument("--ci-dataset", required=True)
    render.add_argument("--as-of-date", required=True)
    render.add_argument("--tolerance", type=float, default=DEFAULT_FLOAT_TOLERANCE)

    check = subparsers.add_parser("check-counts", help="enforce reviewed CI.DATA_DIFF_REVIEW")
    check.add_argument("--prod-rows", type=int, required=True)
    check.add_argument("--ci-rows", type=int, required=True)
    check.add_argument("--prod-only", type=int, required=True)
    check.add_argument("--ci-only", type=int, required=True)
    check.add_argument("--value-mismatches", type=int, default=0)
    check.add_argument("--tolerance", type=float, default=DEFAULT_FLOAT_TOLERANCE)
    check.add_argument("--reviewed-ack", action="store_true")

    args = parser.parse_args(argv)
    if args.command == "sql":
        print(
            build_tolerant_mart_diff_sql(
                project_id=args.project,
                prod_dataset=args.prod_dataset,
                ci_dataset=args.ci_dataset,
                as_of_date=args.as_of_date,
                tolerance=args.tolerance,
            )
        )
        return 0

    summary = evaluate_counts(
        prod_rows=args.prod_rows,
        ci_rows=args.ci_rows,
        prod_only=args.prod_only,
        ci_only=args.ci_only,
        value_mismatches=args.value_mismatches,
        tolerance=args.tolerance,
        reviewed_ack=args.reviewed_ack,
    )
    print(json.dumps(summary.as_dict(), sort_keys=True))
    return 0 if summary.passed else 1


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
