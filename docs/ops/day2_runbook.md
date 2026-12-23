# Day-2 Operations Runbook

Operational procedures for the scheduled DataForge platform, driven by [`Makefile`](../../Makefile) targets backed by `scripts/day2_ops.py`. `backfill` and `replay-late-facts` default to offline dry-run (`DRY_RUN=1`, zero cloud calls) and fail closed in live mode (`DRY_RUN=0`) unless `DATAFORGE_ALLOW_LIVE_OPS=1` and `GCP_PROJECT_ID` (or `DATAFORGE_GCP_PROJECT`) are set. `contract-check` and `incident-triage` are always read-only / non-mutating. Run all commands from the repository root with `PYTHON` pointing to the project interpreter.

## 1. Upstream Schema Drift (Breaking Change)

The ODCS contract CI gate blocks breaking contract changes before merge: every contract under `contracts/` is linted and checked for breaking changes with `datacontract lint` / `datacontract breaking`. Do not patch production SQL and skip the contract.

Standard **Expand-and-Contract** workflow:

1. **Expand:** add the new nullable column in the upstream producer and update the matching ODCS contract plus dbt model.
2. **Backfill:** populate the historical window through the bounded workflow in Scenario 2.
3. **Migrate:** move downstream dbt and BI consumers to the new column; verify parity on a bounded window.
4. **Contract:** drop the deprecated column in a separate follow-up PR after consumer sign-off.

Validate contract structure, offline classification/PII checks, and optional dbt-manifest PII guard:

```powershell
make contract-check
```

`contract-check` parses every `contracts/**/*.yaml`, enforces the contract structure and classification rules, reuses `scripts/week9_pii_guard.py` when a dbt manifest exists, and reports whether the `datacontract` CLI is on `PATH`. Exit 0 is required before opening a PR.

## 2. Multi-Day Backfill Within FinOps Guardrails

Use this for a 3-day Airflow VM outage or a 30-day revenue restatement without full-table rescans. The planner partitions `[START, END]` into contiguous inclusive windows (default 7 days, maximum 14 days per chunk) and emits one idempotent dbt `insert_overwrite` run per chunk under the profile `maximum_bytes_billed` cap. Each chunk passes the real dbt var `late_arrival_backfill_dates` (comma-separated ISO dates) consumed by `dbt/dataforge/macros/late_arriving_window.sql`.

FinOps hard ceiling: `MAX_BYTES_BILLED` must be greater than 0 and at most `10737418240` (10 GiB); larger or non-positive caps fail closed. Optional Makefile variables: `DBT_TARGET` (default `m3_dev`), `PROFILES_DIR`, `DBT_BIN`. The `m3_dev` and `soak` dbt profile outputs read `DBT_DATAFORGE_MAX_BYTES_BILLED` (50 GiB fallback) so each query enforces the requested cap. See [bounded backfill](../incremental/backfill.md) and [FinOps unit costs](../finops/unit_costs.md).

```powershell
make backfill START=YYYY-MM-DD END=YYYY-MM-DD MAX_BYTES_BILLED=1073741824 DRY_RUN=1
```

`DRY_RUN=1` prints the chunk plan and exits 0 with zero cloud calls. Example: a 3-day range produces 1 chunk; a 30-day range produces 5 chunks (`7/7/7/7/2` days). Review the chunk windows, then rerun the same command with `DRY_RUN=0` in an authorized session; live mode executes chunks sequentially and stops on the first non-zero dbt exit code. Never widen the window to avoid chunking.

## 3. Late-Arriving DLQ Replay (> 14-Day Window)

Orders with `arrival_lag_days > 14`, or events outside the rolling 14-day reopen window, route to `fct_late_arrival_exceptions` instead of mutating closed partitions. Background: [late-arriving facts](../modeling/late_arriving_facts.md) and [ADR-0041](../adr/0041-late-arriving-facts-bounded-reopen-window.md).

1. **Inspect:** query `fct_late_arrival_exceptions` by `order_date` and root cause (`recommended_backfill_partition`, late-change counts); confirm the exact affected dates.
2. **Reopen:** pass only those dates (deduplicated, sorted, at most 31 unique dates per invocation) and plan the controlled partition reopen:
   ```powershell
   make replay-late-facts DATES=YYYY-MM-DD,YYYY-MM-DD MAX_BYTES_BILLED=1073741824 DRY_RUN=1
   ```
   Dry-run outputs the `fct_order_lifecycle_daily` `insert_overwrite` reopen plan and the post-replay check command. Live mode requires `DRY_RUN=0` plus `DATAFORGE_ALLOW_LIVE_OPS=1` and `GCP_PROJECT_ID`; it runs dbt, then `python scripts/verify_financial_controls.py` unless `--skip-verify` is passed, failing closed on any non-zero exit code. `verify_financial_controls.py` reconciles the local PostgreSQL Gold oracle against the synthetic CSV Decimal oracle; when replaying cloud BigQuery partitions directly (no local PostgreSQL), pass `--skip-verify` and pair the replay with a bounded BigQuery reconciliation query on the rewritten partitions (`fct_order_lifecycle_daily` vs `fct_order_line` and `fct_return`), as recorded in [blocking DQ and Day-2 operations](../benchmarks/blocking_dq_and_day2_ops.md).
3. **Reconcile:** run `python scripts/verify_financial_controls.py` for the local PostgreSQL Gold oracle, or a bounded BigQuery reconciliation query for cloud partitions, and record the closeout result with dates, run IDs, control totals, and approver.

## 4. Incident Triage (Cloud Monitoring P1 / Deadman Heartbeat)

When `m5-<run_token>-dq-p1` or `m5-<run_token>-deadman` fires, isolate in order and never re-run before step 3:

1. Check Airflow VM `dataforge-m5-airflow-<run_token>` status (`RUNNING`/`TERMINATED`) and scheduler heartbeat logs.
2. Check Cloud Run job `m5-weather-<run_token>` executions and BigQuery job errors in `INFORMATION_SCHEMA.JOBS_BY_PROJECT`.
3. Inspect WAP/DQ gate failure rows in `m_soak_dq.dq_results` and `m_soak_dq.run_metadata` before any re-run.

```powershell
make incident-triage LOOKBACK_HOURS=24 DRY_RUN=1
```

The read-only 3-step plan uses `--maximum_bytes_billed` caps and never mutates cloud state.
