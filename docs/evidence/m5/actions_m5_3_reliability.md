# M5.3 Reliability Actions, Postmortem Controls & Re-enable Readiness

**Branch:** `m5.3/reliability-actions` (parent `origin/main` `fe37dcbecdbdffd9904a908c474b7c84d871c442`)  
**Scope:** Local-only implementation of `RUN_M5` Part C (`C-R1..C-R4`) and `M_PLAN/M5.md` § M5.3. No real email or Slack notification is emitted by any CI fixture (`AF7`).

## Action & Fixture Matrix

| Item | Description | Implementation | Check / Fixture ID | Evidence Level & Tests |
|---|---|---|---|---|
| **A2** (`C-R1`) | Per-check reviewed P1->P2 override (`<= 7 days`, `owner`, `issue`, `reason`, no global rollback), audited in `dq_results` | `src/dataforge/dq/overrides.py`, `quality/gx/check_overrides.yml`, `src/dataforge/dq/gate.py`, `dbt/dataforge/macros/dq_a2_override.sql`, `dbt/dataforge/macros/dq_write_results.sql` | `M5-A2-OVERRIDE-001`, `M5-A2-OVERRIDE-NEGATIVE` | Unit + offline fixture (`test_a2_*` in `tests/week9/test_m5_3_reliability_actions.py`) |
| **A1** (`C-R1`) | Freshness aligned with 10:00 ICT SLO (`sources.yml` `24h` warn / `26h` error; active window check) | `src/dataforge/dq/observability.py` (`evaluate_slo_freshness_event`), `dbt/dataforge/models/sources.yml`, `contracts/*.yaml`, `docs/week9/runbooks/FRESHNESS_BREACH.md` | `G2.SOURCE.FRESHNESS` / `M5-A1-FRESHNESS-1000ICT` | Unit + offline contract/dbt parse (`test_a1_*`) |
| **A3** (`C-R1`) | Tolerant `FLOAT64` (`1e-6`) + strict NULL parity data diff, promoted to enforced reviewed check | `src/dataforge/dq/data_diff.py`, `dbt/dataforge/macros/dq_data_diff.sql`, `.github/workflows/week9-dataops.yml` | `CI.DATA_DIFF_REVIEW` | Unit + SQL/Jinja macro tests (`test_a3_*`). Ruleset update parked until green on `main` + owner approval. |
| **A4** (`C-R2`) | Fail closed if F07/F10 published Gold slice hash is empty (`e3b0c442...`) or `row_count == 0` | `deploy/dataops_toolbox/week9_live_faults.py` (`validate_non_empty_gold_hash`) | `M5-A4-F07-F10-GOLD-HASH-001` | Unit (`test_a4_*`) |
| **A5** (`C-R2`) | Registry column-count test executes after `scripts/week9_pii_guard.py` without masking F13 | `.github/workflows/week9-dataops.yml` (`toolbox` job step ordering) | `CI.PII.PUBLIC_MART_GUARD` / `M5-A5-PII-BEFORE-REGISTRY-001` | Unit + workflow order check (`test_a5_*`) |
| **A6 + F-N0** (`C-R2`) | Stuck-value (`F16`) & upstream historical revision (`F17`) fixtures alongside clean zero-alert `F-N0` | `quality/gx/weather_landing.yml`, `src/dataforge/dq/gate.py`, `tests/week9/faults/{cases.py,manifest.yml}`, `scripts/week9_fault_inject.py`, `docs/week9/failure_modes.md` | `G1.LANDING.STUCK_VALUE`, `G1.LANDING.UPSTREAM_REVISION`, `ALERTING.NEGATIVE_CONTROL` / `M5-A6-STUCK-REVISION-FN0-001` | Offline fixture harness + unit (`test_a6_*`) |
| **A8** (`C-R2`, code only) | Re-fetch PR open/merged/head state before WIF, dataset creation, and comment publication; cleanup waits for same-PR build and handles close/reopen/in-flight races | `scripts/w9_pr_lifecycle.py`, `.github/workflows/week9-dataops.yml`, `.github/workflows/week9-cleanup.yml` | `M5-A8-PR-LIFECYCLE-001` | Unit race simulations + static workflow verification (`test_a8_*`). Live `pull_request_target` stays paused. |
| **PM1-A1** (`C-R3`) | Cache/reuse one credential and batch Cloud Logging `entries:write` with bounded transient retries | `src/dataforge/dq/observability.py` (`CloudLoggingEventSink.write_batch`, `deliver_alerts`) | `PM1-A1-BATCH-LOGGING-001` | Unit + retry/failure negative proof (`test_pm1_a1_*`) |
| **PM1-A2** (`C-R3`) | Include per-date `actual` and `expected` counts in `G1.LANDING.ROWS_PER_DATE` observed JSON | `src/dataforge/dq/gate.py`, `docs/week9/runbooks/VOLUME_ANOMALY.md`, `docs/week9/postmortem-001.md` | `G1.LANDING.ROWS_PER_DATE` / `PM1-A2-ROWS-PER-DATE-001` | Unit + F06/duplicate negative proof (`test_pm1_a2_*`) |
| **PM1-A3** (`C-R3`) | Pre-G1 landing idempotency guard on `request_id`: identical replay is `NO_OP` before GX; payload conflicts fail closed | `src/dataforge/dq/idempotency.py`, `src/dataforge/dq/gate.py`, `src/dataforge/dq/wap.py` | `G1.LANDING.IDEMPOTENCY_REPLAY` / `PM1-A3-REQUEST-IDEMPOTENCY-001` | Unit positive NO_OP before GX + conflict FAIL (`test_pm1_a3_*`) |
| **C-R4** | M5-only dead-man & `freshness-slo` alert alignment with `08:15-11:15 ICT` window / `10:00 ICT` SLO (staged for `c2`/`d`; no plan/apply yet) | `cloud/terraform/soak/monitoring.tf`, `scripts/m5_check_plan_safety.py`, `tests/cloud/test_m5_soak_terraform_static.py` | Terraform static + plan-safety tests | Static Terraform + `terraform validate` |

## Explicitly Parked Items (Not Claimed Done)

- **`W9_WIF_PR_TARGET_ENABLED=true`**: Remains `false` until A8 is merged on `main`, reviewed, and explicitly approved by Orchestrator/Owner.
- **`main` branch ruleset change for `CI.DATA_DIFF_REVIEW`**: Remains unchanged until the named check passes on `main` and the owner approves adding it.
- **Stage `(c2)` / `(d)` Terraform plan & apply**: Terraform monitoring code updated for C-R4 readiness; no Terraform plan/apply or cloud write performed.
- **RFC A7 (human/legal regulatory breach-notification step, `LEGAL_UNVERIFIED`)**: Out of scope for M5.3 code; explicitly remains open.
