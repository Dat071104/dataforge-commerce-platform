"""Great Expectations G1 checks for an isolated weather landing dataset."""
from __future__ import annotations

import argparse
import io
import json
import os
import re
import sys
from collections.abc import Mapping, Sequence
from contextlib import redirect_stderr, redirect_stdout
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any, cast

from .data_diff import float_equal_with_null_parity
from .idempotency import (
    IdempotencyStore,
    JsonlIdempotencyStore,
    check_landing_idempotency,
    record_landed_request_ids,
)
from .overrides import (
    DEFAULT_OVERRIDES_PATH,
    CheckOverride,
    apply_check_override,
    build_override_map,
    is_non_overridable_check_id,
    load_check_overrides,
    reject_non_overridable_check,
)
from .results import (
    DQResult,
    ResultSink,
    add_result_context,
    cloud_sink_from_env,
    make_result,
    new_run_id,
    require_isolated_dataset,
)

REPO_ROOT = Path(__file__).resolve().parents[3]
CONFIG_PATH = REPO_ROOT / "quality" / "gx" / "weather_landing.yml"


@dataclass(frozen=True)
class GateReport:
    run_id: str
    layer: str
    dataset: str
    observation_date: str
    enforce: str
    results: tuple[DQResult, ...]
    blocked: bool

    def as_dict(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "layer": self.layer,
            "dataset": self.dataset,
            "date": self.observation_date,
            "enforce": self.enforce,
            "blocked": self.blocked,
            "checks": [row.as_row() for row in self.results],
        }


def _read_config(path: Path = CONFIG_PATH) -> dict[str, Any]:
    import yaml

    with path.open("r", encoding="utf-8") as stream:
        return cast(dict[str, Any], yaml.safe_load(stream))


def _gx_batch(frame: Any) -> Any:
    import great_expectations as gx

    context = gx.get_context(mode="ephemeral")
    datasource = context.data_sources.add_pandas(name="dataforge_w9_landing")
    asset = datasource.add_dataframe_asset(name="weather_landing")
    definition = asset.add_batch_definition_whole_dataframe("whole_landing_frame")
    return definition.get_batch(batch_parameters={"dataframe": frame})


def _expect(batch: Any, expectation: Any) -> tuple[bool, int, str]:
    # GX emits progress output for individual DataFrame expectations. Keep the
    # CLI contract to one structured result and use the returned result object.
    with redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()):
        result = batch.validate(expectation)
    details = result.result or {}
    count = details.get("unexpected_count")
    if count is None:
        count = 0 if result.success else 1
    observed = {
        "unexpected_count": int(count),
        "observed_value": details.get("observed_value"),
    }
    return bool(result.success), int(count), json.dumps(observed, sort_keys=True, default=str)


def _gx_expectation(expectations: Any, name: str, **kwargs: Any) -> Any:
    """Resolve GX expectations dynamically because the package omits exports from stubs."""
    factory = getattr(expectations, name)
    return factory(**kwargs)


def _field_is_nullable(field: object) -> bool | None:
    if isinstance(field, dict):
        typed_field = cast(Mapping[str, object], field)
        mode = typed_field.get("mode")
        if mode:
            return bool(mode == "NULLABLE")
        return cast(bool | None, typed_field.get("nullable"))
    mode = getattr(field, "mode", None)
    if mode:
        return bool(mode == "NULLABLE")
    return cast(bool | None, getattr(field, "nullable", None))


def _result(
    *,
    run_id: str,
    check_id: str,
    severity: str,
    passed: bool,
    observed: object,
    threshold: object,
    failing_rows: int,
    contract_version: str,
    status: str | None = None,
) -> DQResult:
    return make_result(
        run_id=run_id,
        check_id=check_id,
        layer="G1",
        severity=severity,
        status=status or ("PASS" if passed else "FAIL"),
        observed=observed,
        threshold=threshold,
        failing_rows=failing_rows,
        contract_version=contract_version,
    )


def _evaluate_stuck_value(
    frame: Any,
    *,
    stuck_cfg: dict[str, Any],
    run_id: str,
    contract_version: str,
) -> DQResult:
    col = str(stuck_cfg["column"])
    min_days = int(stuck_cfg.get("min_consecutive_days", 5))
    tol = float(stuck_cfg.get("tolerance", 1e-6))
    stuck_provinces: list[str] = []
    if {"province_id", "observation_date", col}.issubset(frame.columns):
        work = frame.sort_values(["province_id", "observation_date"])
        for province, group in work.groupby("province_id", dropna=True):
            vals = [v for v in group[col].tolist() if v is not None and str(v) != "nan"]
            if len(vals) < min_days:
                continue
            run_len = 1
            for prev, curr in zip(vals, vals[1:]):
                if float_equal_with_null_parity(prev, curr, tolerance=tol):
                    run_len += 1
                    if run_len >= min_days:
                        stuck_provinces.append(str(province))
                        break
                else:
                    run_len = 1
    stuck_provinces = sorted(set(stuck_provinces))
    passed = not stuck_provinces
    return _result(
        run_id=run_id,
        check_id=stuck_cfg["check_id"],
        severity=stuck_cfg["severity"],
        passed=passed,
        status="PASS" if passed else "WARN",
        observed={"stuck_provinces": stuck_provinces},
        threshold={"min_consecutive_days": min_days, "column": col},
        failing_rows=len(stuck_provinces),
        contract_version=contract_version,
    )


def _evaluate_upstream_revision(
    frame: Any,
    baseline_frame: Any | None,
    *,
    rev_cfg: dict[str, Any],
    run_id: str,
    contract_version: str,
) -> DQResult:
    tol = float(rev_cfg.get("tolerance", 1e-6))
    value_cols = [str(c) for c in rev_cfg.get("columns", ["precipitation_mm", "temp_max_c"])]
    revisions: list[dict[str, str]] = []
    required = {"province_id", "observation_date", "request_id", *value_cols}
    if baseline_frame is not None and required.issubset(frame.columns) and required.issubset(baseline_frame.columns):
        base_map: dict[tuple[str, str], Any] = {}
        for _, row in baseline_frame.iterrows():
            key = (str(row["province_id"]), str(row["observation_date"]))
            base_map[key] = row
        for _, row in frame.iterrows():
            key = (str(row["province_id"]), str(row["observation_date"]))
            prior = base_map.get(key)
            if prior is None:
                continue
            if str(row["request_id"]) == str(prior["request_id"]):
                continue
            changed = [
                col
                for col in value_cols
                if not float_equal_with_null_parity(prior[col], row[col], tolerance=tol)
            ]
            if changed:
                revisions.append(
                    {
                        "province_id": key[0],
                        "observation_date": key[1],
                        "changed_columns": ",".join(changed),
                    }
                )
    passed = not revisions
    return _result(
        run_id=run_id,
        check_id=rev_cfg["check_id"],
        severity=rev_cfg["severity"],
        passed=passed,
        status="PASS" if passed else "WARN",
        observed={"revised_keys": revisions[:10], "revision_count": len(revisions)},
        threshold={"compare_columns": value_cols, "tolerance": tol},
        failing_rows=len(revisions),
        contract_version=contract_version,
    )


def run_landing_gate(
    frame: Any,
    *,
    dataset: str,
    observation_date: date,
    enforce: str = "warn",
    schema_fields: dict[str, object] | None = None,
    result_sink: ResultSink | None = None,
    config_path: Path = CONFIG_PATH,
    overrides_path: Path | None = DEFAULT_OVERRIDES_PATH,
    overrides: Sequence[CheckOverride | Mapping[str, Any]] | Mapping[str, CheckOverride] | None = None,
    idempotency_store: IdempotencyStore | None = None,
    published_baseline: Any | None = None,
    history_frame: Any | None = None,
    now_utc: datetime | None = None,
) -> GateReport:
    """Run catalog-owned G1 checks with GX and persist a summary per check."""
    import great_expectations.expectations as gxe
    import pandas as pd

    require_isolated_dataset(dataset)
    if enforce not in {"warn", "block"}:
        raise ValueError("DQ_ENFORCE must be 'warn' or 'block'")
    config = _read_config(config_path)
    checks = config["checks"]
    contract_version = str(config["contract_version"])
    run_id = new_run_id()

    if overrides is not None:
        resolved_overrides = (
            build_override_map(list(overrides.values()), now=now_utc)
            if isinstance(overrides, Mapping)
            else build_override_map(overrides, now=now_utc)
        )
    elif overrides_path is not None and overrides_path.is_file():
        resolved_overrides = load_check_overrides(overrides_path, now=now_utc)
    else:
        resolved_overrides = {}

    for override_check_id in resolved_overrides:
        reject_non_overridable_check(override_check_id)

    if len(frame) == 0:
        empty_result = add_result_context(
            make_result(
                run_id=run_id,
                check_id="SAFETY_EMPTY_SOURCE",
                layer="G1",
                severity="P1",
                status="FAIL",
                observed={"row_count": 0},
                threshold={"min_rows": 1},
                failing_rows=1,
                contract_version=contract_version,
            ),
            dataset=dataset,
            event_date=observation_date.isoformat(),
            publish_action="BLOCK",
        )
        sink = result_sink or cloud_sink_from_env()
        sink.write([empty_result])
        return GateReport(
            run_id=run_id,
            layer="G1",
            dataset=dataset,
            observation_date=observation_date.isoformat(),
            enforce=enforce,
            results=(empty_result,),
            blocked=True,
        )

    if idempotency_store is not None:
        idempotency = check_landing_idempotency(
            frame,
            idempotency_store,
            dataset=dataset,
            observation_date=observation_date.isoformat(),
            run_id=run_id,
            contract_version=contract_version,
            result_sink=result_sink or cloud_sink_from_env(),
        )
        if idempotency.action in {"NO_OP", "BLOCK"} and idempotency.result is not None:
            return GateReport(
                run_id=run_id,
                layer="G1",
                dataset=dataset,
                observation_date=observation_date.isoformat(),
                enforce=enforce,
                results=(idempotency.result,),
                blocked=idempotency.action == "BLOCK",
            )

    results: list[DQResult] = []
    schema_fields = schema_fields or {}
    batch = _gx_batch(frame)
    columns = set(frame.columns)

    schema_cfg = checks["schema"]
    expected_columns = schema_cfg["required_columns"]
    expectation_passes: list[bool] = []
    expectation_failures = 0
    schema_messages: list[str] = []
    if columns:
        ok, count, message = _expect(
            batch,
            _gx_expectation(
                gxe,
                "ExpectTableColumnsToMatchSet",
                column_set=list(expected_columns),
                exact_match=False,
                result_format={"result_format": "SUMMARY"},
            ),
        )
        expectation_passes.append(ok)
        expectation_failures += count
        if not ok:
            schema_messages.append("required_columns_missing_or_extra_shape")
    else:
        expectation_passes.append(False)
        expectation_failures += 1
        schema_messages.append("table_has_no_columns")

    for column, expected_type in expected_columns.items():
        if column not in columns:
            expectation_passes.append(False)
            expectation_failures += 1
            schema_messages.append(f"missing:{column}")
            continue
        if expected_type == "str":
            # Pandas 2 represents parquet strings as object dtype; Pandas 3 uses
            # its dedicated str dtype. Validate the logical value type across
            # both representations instead of pinning the check to one dtype.
            # Nulls remain governed by the contract's separate null checks.
            expectation = _gx_expectation(
                gxe,
                "ExpectColumnValuesToBeOfType",
                column=column,
                type_="str",
                result_format={"result_format": "SUMMARY"},
            )
        else:
            expectation = _gx_expectation(
                gxe,
                "ExpectColumnTypeToBe",
                column=column,
                type_=expected_type,
                result_format={"result_format": "SUMMARY"},
            )
        ok, count, _ = _expect(batch, expectation)
        expectation_passes.append(ok)
        expectation_failures += count or (0 if ok else 1)
        if not ok:
            schema_messages.append(f"type_mismatch:{column}")

    for column in schema_cfg.get("required_non_null", []):
        if column not in columns:
            continue
        ok, count, _ = _expect(
            batch,
            _gx_expectation(
                gxe,
                "ExpectColumnValuesToNotBeNull",
                column=column,
                result_format={"result_format": "SUMMARY"},
            ),
        )
        expectation_passes.append(ok)
        expectation_failures += count or (0 if ok else 1)
        if not ok:
            schema_messages.append(f"missing_values:{column}")

    extras = sorted(columns - set(expected_columns))
    non_nullable_extras: list[str] = []
    nullable_extras: list[str] = []
    for column in extras:
        nullable = _field_is_nullable(schema_fields.get(column))
        if nullable is None:
            nullable = bool(frame[column].isna().all())
        (nullable_extras if nullable else non_nullable_extras).append(column)

    schema_passed = all(expectation_passes) and not non_nullable_extras
    if non_nullable_extras:
        schema_messages.extend(f"unexpected_required:{name}" for name in non_nullable_extras)
        expectation_failures += len(non_nullable_extras)
    results.append(
        _result(
            run_id=run_id,
            check_id=schema_cfg["check_id"],
            severity=schema_cfg["severity"],
            passed=schema_passed,
            observed={"issues": schema_messages, "required_columns": len(expected_columns)},
            threshold={
                "required_columns": "present with contracted logical/physical types and required non-null values"
            },
            failing_rows=expectation_failures,
            contract_version=contract_version,
        )
    )

    additive_cfg = checks["schema_additive"]
    additive_warning = bool(nullable_extras)
    results.append(
        _result(
            run_id=run_id,
            check_id=additive_cfg["check_id"],
            severity=additive_cfg["severity"],
            passed=not additive_warning,
            status="WARN" if additive_warning else "PASS",
            observed={"nullable_additions": nullable_extras},
            threshold={"unknown_nullable_columns": "warn and publish"},
            failing_rows=0,
            contract_version=contract_version,
        )
    )

    def add_check(
        check_cfg: dict[str, Any],
        outcome: tuple[bool, int, object],
        threshold: object,
    ) -> None:
        passed, count, observed = outcome
        results.append(
            _result(
                run_id=run_id,
                check_id=check_cfg["check_id"],
                severity=check_cfg["severity"],
                passed=passed,
                observed=observed,
                threshold=threshold,
                failing_rows=count,
                contract_version=contract_version,
            )
        )

    province_cfg = checks["province_id_not_null"]
    if province_cfg["column"] in columns:
        add_check(
            province_cfg,
            _expect(
                batch,
                _gx_expectation(
                    gxe,
                    "ExpectColumnValuesToNotBeNull",
                    column=province_cfg["column"],
                    result_format={"result_format": "SUMMARY"},
                ),
            ),
            "no null province_id values",
        )

    grain_cfg = checks["grain_unique"]
    if set(grain_cfg["columns"]).issubset(columns):
        add_check(
            grain_cfg,
            _expect(
                batch,
                _gx_expectation(
                    gxe,
                    "ExpectCompoundColumnsToBeUnique",
                    column_list=grain_cfg["columns"],
                    ignore_row_if="never",
                    result_format={"result_format": "SUMMARY"},
                ),
            ),
            {"unique_columns": grain_cfg["columns"]},
        )

    range_cfg = checks["physical_range"]
    range_results: list[tuple[bool, int, str]] = []
    if "precipitation_mm" in columns:
        range_results.append(
            _expect(
                batch,
                _gx_expectation(
                    gxe,
                    "ExpectColumnValuesToBeBetween",
                    column="precipitation_mm",
                    min_value=range_cfg["precipitation_mm"]["min"],
                    result_format={"result_format": "SUMMARY"},
                ),
            )
        )
    if "temp_max_c" in columns:
        range_results.append(
            _expect(
                batch,
                _gx_expectation(
                    gxe,
                    "ExpectColumnValuesToBeBetween",
                    column="temp_max_c",
                    min_value=range_cfg["temp_max_c"]["min"],
                    max_value=range_cfg["temp_max_c"]["max"],
                    result_format={"result_format": "SUMMARY"},
                ),
            )
        )
    if range_results:
        add_check(
            range_cfg,
            (
                all(item[0] for item in range_results),
                sum(item[1] for item in range_results),
                json.dumps([json.loads(item[2]) for item in range_results], sort_keys=True),
            ),
            range_cfg,
        )

    domain_cfg = checks["province_domain"]
    if domain_cfg["column"] in columns:
        add_check(
            domain_cfg,
            _expect(
                batch,
                _gx_expectation(
                    gxe,
                    "ExpectColumnValuesToBeInSet",
                    column=domain_cfg["column"],
                    value_set=domain_cfg["values"],
                    result_format={"result_format": "SUMMARY"},
                ),
            ),
            {"allowed_values": domain_cfg["values"]},
        )

    dates_cfg = checks["rows_per_date"]
    if "observation_date" in columns:
        observed_dates = sorted(
            {str(value) for value in frame["observation_date"].dropna().tolist()}
        )
        if not observed_dates:
            observed_dates = [observation_date.isoformat()]
        expected_rows = int(dates_cfg["expected"])
        date_results = []
        date_actuals: list[int] = []
        for date_value in observed_dates:
            day_frame = frame.loc[frame["observation_date"].astype(str) == date_value]
            date_actuals.append(int(len(day_frame)))
            day_batch = _gx_batch(day_frame)
            date_results.append(
                _expect(
                    day_batch,
                    _gx_expectation(
                        gxe,
                        "ExpectTableRowCountToEqual",
                        value=expected_rows,
                        result_format={"result_format": "SUMMARY"},
                    ),
                )
            )
        add_check(
            dates_cfg,
            (
                all(item[0] for item in date_results),
                sum(item[1] for item in date_results),
                {
                    "dates": {
                        date_value: {
                            "actual": actual_count,
                            "expected": expected_rows,
                            "unexpected_count": int(count),
                        }
                        for date_value, actual_count, (_, count, _) in zip(
                            observed_dates, date_actuals, date_results
                        )
                    }
                },
            ),
            {"rows_per_date": expected_rows, "expected": expected_rows},
        )

    future_cfg = checks["no_future_date"]
    if future_cfg["column"] in columns:
        parsed_dates = pd.to_datetime(frame[future_cfg["column"]], errors="coerce").dt.date
        invalid_count = int(parsed_dates.isna().sum())
        future_count = int((parsed_dates.dropna() > observation_date).sum())
        results.append(
            _result(
                run_id=run_id,
                check_id=future_cfg["check_id"],
                severity=future_cfg["severity"],
                passed=invalid_count == 0 and future_count == 0,
                observed={"invalid_dates": invalid_count, "future_dates": future_count},
                threshold={"maximum_date": observation_date.isoformat()},
                failing_rows=invalid_count + future_count,
                contract_version=contract_version,
            )
        )

    unit_cfg = checks["temp_unit_range"]
    if unit_cfg["column"] in columns:
        add_check(
            unit_cfg,
            _expect(
                batch,
                _gx_expectation(
                    gxe,
                    "ExpectColumnValuesToBeBetween",
                    column=unit_cfg["column"],
                    max_value=unit_cfg["maximum_celsius"],
                    result_format={"result_format": "SUMMARY"},
                ),
            ),
            {"maximum_celsius": unit_cfg["maximum_celsius"]},
        )

    if "stuck_value" in checks:
        results.append(
            _evaluate_stuck_value(
                history_frame if history_frame is not None else frame,
                stuck_cfg=checks["stuck_value"],
                run_id=run_id,
                contract_version=contract_version,
            )
        )
    if "upstream_revision" in checks:
        results.append(
            _evaluate_upstream_revision(
                frame,
                published_baseline,
                rev_cfg=checks["upstream_revision"],
                run_id=run_id,
                contract_version=contract_version,
            )
        )

    if resolved_overrides:
        results = [
            apply_check_override(item, resolved_overrides, now=now_utc)
            for item in results
        ]

    has_non_overridable_failure = len(frame) == 0 or any(
        item.status == "FAIL" and is_non_overridable_check_id(item.check_id)
        for item in results
    )
    blocking_failure = any(
        (item.severity == "P1" and item.status == "FAIL")
        for item in results
    ) or has_non_overridable_failure
    blocked = True if has_non_overridable_failure else (enforce == "block" and blocking_failure)
    has_warning = any(item.status in {"FAIL", "WARN"} for item in results)
    publish_action = "BLOCK" if blocked else ("PUBLISH_WITH_WARNING" if has_warning else "PUBLISH")
    results = [
        add_result_context(
            result,
            dataset=dataset,
            event_date=observation_date.isoformat(),
            publish_action=publish_action,
        )
        for result in results
    ]
    sink = result_sink or cloud_sink_from_env()
    sink.write(results)
    return GateReport(
        run_id=run_id,
        layer="G1",
        dataset=dataset,
        observation_date=observation_date.isoformat(),
        enforce=enforce,
        results=tuple(results),
        blocked=blocked,
    )


def _align_bigquery_dtypes(frame: Any, fields: dict[str, Any]) -> Any:
    """Map BigQuery client dtypes onto the contract's pandas representation.

    google-cloud-bigquery returns DATE as db-dtypes ``dbdate``, INT64 as nullable
    ``Int64`` and TIMESTAMP as ``datetime64[us, UTC]``, while the G1 contract was
    captured from the landing parquet (``object`` dates, ``int64``,
    ``datetime64[ns, UTC]``). Only columns whose BigQuery physical type already
    matches are converted, so real drift (for example DATE -> STRING) still fails
    G1.LANDING.SCHEMA. Run 44706679381 blocked on exactly this false positive.
    """
    aligned = frame.copy()
    for name, field in fields.items():
        if name not in aligned.columns:
            continue
        field_type = str(getattr(field, "field_type", "")).upper()
        column = aligned[name]
        if field_type == "DATE":
            aligned[name] = column.astype(object)
        elif field_type in {"INTEGER", "INT64"} and not column.isna().any():
            aligned[name] = column.astype("int64")
        elif field_type == "TIMESTAMP":
            aligned[name] = column.astype("datetime64[ns, UTC]")
    return aligned


def _record_bigquery_job_usage(
    job: Any,
    usage_path: str | None,
    *,
    reset: bool = False,
) -> None:
    """Record a bounded BigQuery job ID and billed byte count to ``DATAFORGE_W9_COST_USAGE_FILE``."""
    if not usage_path:
        return
    job_id = getattr(job, "job_id", None)
    bytes_billed = getattr(job, "total_bytes_billed", None)
    if (
        not isinstance(job_id, str)
        or re.fullmatch(r"[A-Za-z0-9_-]{1,256}", job_id) is None
        or isinstance(bytes_billed, bool)
        or not isinstance(bytes_billed, int)
        or bytes_billed < 0
    ):
        raise RuntimeError("G1 BigQuery usage metadata is unavailable for the run-cost guard")
    destination = Path(usage_path)
    records_by_job: dict[str, int] = {}
    if not reset and destination.is_file():
        existing = json.loads(destination.read_text(encoding="utf-8"))
        if isinstance(existing, dict):
            existing_records = existing.get("records")
            if isinstance(existing_records, list):
                for item in existing_records:
                    if isinstance(item, dict) and isinstance(item.get("job_id"), str):
                        prev_id = item["job_id"]
                        prev_bytes = int(item["bytes_billed"])
                        records_by_job[prev_id] = max(records_by_job.get(prev_id, 0), prev_bytes)
            elif isinstance(existing.get("job_id"), str):
                records_by_job[existing["job_id"]] = int(existing["bytes_billed"])
    records_by_job[job_id] = max(records_by_job.get(job_id, 0), bytes_billed)
    records = [
        {"job_id": jid, "bytes_billed": records_by_job[jid]}
        for jid in sorted(records_by_job)
    ]
    usage = {
        "job_id": job_id,
        "bytes_billed": sum(records_by_job.values()),
        "records": records,
    }
    destination.parent.mkdir(parents=True, exist_ok=True)
    destination.write_text(json.dumps(usage, sort_keys=True), encoding="utf-8")


def _read_bigquery_frame(
    project: str, dataset: str, observation_date: date
) -> tuple[Any, dict[str, Any]]:
    from google.cloud import bigquery

    require_isolated_dataset(dataset)
    if project != "dataforge-p7-lab-d0f725":
        raise ValueError("DQ gate reads are restricted to the approved DataForge project")
    client = bigquery.Client(project=project)
    table_id = f"{project}.{dataset}.weather_landing"
    table = client.get_table(table_id)
    fields = {field.name: field for field in table.schema}
    query = (
        f"SELECT * FROM `{table_id}` "
        "WHERE observation_date = @observation_date"
    )
    job_config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter("observation_date", "DATE", observation_date)
        ],
        maximum_bytes_billed=1024**3,
        labels={"application": "dataforge", "phase": "week9", "action": "dq-gate"},
    )
    job = client.query(query, job_config=job_config, location="us-central1")
    frame = _align_bigquery_dtypes(job.to_dataframe(create_bqstorage_client=False), fields)
    _record_bigquery_job_usage(job, os.environ.get("DATAFORGE_W9_COST_USAGE_FILE"), reset=True)
    return frame, fields


def _read_bigquery_history_and_baseline(
    project: str,
    dataset: str,
    observation_date: date,
    fields: dict[str, Any],
    *,
    history_days: int = 14,
    baseline_dataset: str | None = None,
    usage_path: str | None = None,
) -> tuple[Any | None, Any | None]:
    """Load bounded multi-date lookback and optional prior baseline for A6 detectors."""
    from google.cloud import bigquery

    require_isolated_dataset(dataset)
    if project != "dataforge-p7-lab-d0f725":
        raise ValueError("DQ gate reads are restricted to the approved DataForge project")
    resolved_usage_path = usage_path if usage_path is not None else os.environ.get("DATAFORGE_W9_COST_USAGE_FILE")
    client = bigquery.Client(project=project)
    history_frame: Any | None = None
    if history_days > 1:
        start_date = observation_date - timedelta(days=history_days - 1)
        hist_sql = (
            f"SELECT * FROM `{project}.{dataset}.weather_landing` "
            "WHERE observation_date BETWEEN @start_date AND @end_date"
        )
        hist_cfg = bigquery.QueryJobConfig(
            query_parameters=[
                bigquery.ScalarQueryParameter("start_date", "DATE", start_date),
                bigquery.ScalarQueryParameter("end_date", "DATE", observation_date),
            ],
            maximum_bytes_billed=1024**3,
            labels={"application": "dataforge", "phase": "week9", "action": "dq-gate-history"},
        )
        hist_job = client.query(hist_sql, job_config=hist_cfg, location="us-central1")
        history_frame = _align_bigquery_dtypes(
            hist_job.to_dataframe(create_bqstorage_client=False),
            fields,
        )
        _record_bigquery_job_usage(hist_job, resolved_usage_path)
    baseline_frame: Any | None = None
    if baseline_dataset:
        if re.fullmatch(r"[A-Za-z0-9_-]{1,128}", baseline_dataset) is None:
            raise ValueError("invalid baseline_dataset identifier")
        base_sql = (
            f"SELECT * FROM `{project}.{baseline_dataset}.weather_landing` "
            "WHERE observation_date BETWEEN DATE_SUB(@observation_date, INTERVAL 30 DAY) "
            "AND @observation_date"
        )
        base_cfg = bigquery.QueryJobConfig(
            query_parameters=[
                bigquery.ScalarQueryParameter("observation_date", "DATE", observation_date),
            ],
            maximum_bytes_billed=1024**3,
            labels={"application": "dataforge", "phase": "week9", "action": "dq-gate-baseline"},
        )
        base_job = client.query(base_sql, job_config=base_cfg, location="us-central1")
        baseline_frame = _align_bigquery_dtypes(
            base_job.to_dataframe(create_bqstorage_client=False),
            fields,
        )
        _record_bigquery_job_usage(base_job, resolved_usage_path)
    return history_frame, baseline_frame


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="command", required=True)
    gate = subparsers.add_parser("gate", help="run a quality gate")
    gate.add_argument("--layer", choices=["landing"], required=True)
    gate.add_argument("--dataset", required=True)
    gate.add_argument("--date", required=True, dest="observation_date")
    gate.add_argument(
        "--idempotency-store",
        type=Path,
        default=None,
        help="optional path to JSONL request_id idempotency ledger",
    )
    gate.add_argument("--history-days", type=int, default=14)
    gate.add_argument("--baseline-dataset", default=None)
    args = parser.parse_args(argv)
    try:
        parsed_date = date.fromisoformat(args.observation_date)
        if parsed_date.isoformat() != args.observation_date:
            raise ValueError("date must use canonical YYYY-MM-DD")
        require_isolated_dataset(args.dataset)
        project = os.environ.get("DATAFORGE_PROJECT_ID", "dataforge-p7-lab-d0f725")
        frame, schema_fields = _read_bigquery_frame(project, args.dataset, parsed_date)
        store_path_raw = args.idempotency_store or os.environ.get("DATAFORGE_IDEMPOTENCY_STORE_PATH")
        idempotency_store: JsonlIdempotencyStore | None = (
            JsonlIdempotencyStore(Path(store_path_raw)) if store_path_raw else None
        )
        baseline_ds = args.baseline_dataset or os.environ.get("DATAFORGE_BASELINE_DATASET")
        history_frame, baseline_frame = _read_bigquery_history_and_baseline(
            project,
            args.dataset,
            parsed_date,
            schema_fields,
            history_days=args.history_days,
            baseline_dataset=baseline_ds,
        )
        report = run_landing_gate(
            frame,
            dataset=args.dataset,
            observation_date=parsed_date,
            # Fail closed: a missing DQ_ENFORCE must not publish P1 failures (RFC-001 review #3).
            enforce=os.environ.get("DQ_ENFORCE", "block"),
            schema_fields=schema_fields,
            idempotency_store=idempotency_store,
            published_baseline=baseline_frame,
            history_frame=history_frame,
        )
        is_noop = len(report.results) == 1 and report.results[0].status == "NOOP"
        if idempotency_store is not None and not report.blocked and not is_noop:
            record_landed_request_ids(frame, idempotency_store)
    except Exception as exc:
        print(json.dumps({"status": "ERROR", "error": str(exc)}, sort_keys=True), file=sys.stderr)
        return 2
    print(json.dumps(report.as_dict(), sort_keys=True))
    return 1 if report.blocked else 0


if __name__ == "__main__":
    raise SystemExit(main())
