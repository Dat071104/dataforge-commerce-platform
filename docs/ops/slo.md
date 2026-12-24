# DataForge M5 Platform Service Level Objectives (`docs/ops/slo.md`)

**Scope:** M5 14-day scheduled soak (`m_soak_raw`, `m_soak_core`, `m_soak_marts`, `m_soak_dq`) covering `DOMAINS = ["commerce", "weather"]`. Historical M2–M4, Week 7, and EXTERNAL datasets are out of scope and remain read-only.

## 1. Service Level Indicators (SLIs)

Every scheduled soak day $D \in \{D_0, \dots, D_{13}\}$ (fixed 14 calendar days from frozen $T_0$ to $E = T_0 + 14\text{d}$ in `Asia/Ho_Chi_Minh`) is evaluated across four mandatory SLIs:

1. **Freshness:** Latest good Gold publication (`m_soak_marts` `published_at`) completes within the authoritative day window (`09:00:00` to **`10:00:00 Asia/Ho_Chi_Minh`**, i.e., `02:00:00` to `03:00:00 UTC`) for logical day $D$. Publications strictly before `09:00:00 Asia/Ho_Chi_Minh` fail closed as `BAD_GATE_OR_TIMEOUT`.
2. **Completeness:** Both mandatory domains (`commerce` and `weather`) deliver expected partitions and row counts within the frozen daily manifest tolerances; empty required sources fail closed before target materialization.
3. **Correctness:** Named G0/G1/G2 quality and invariant gates record structured results, strictly separating:
   - **Enforced Safety Invariants (ALWAYS blocking, P1):** empty critical source (`SAFETY_EMPTY_SOURCE`), duplicate primary key (`SAFETY_DUPLICATE_PK`), protected/non-soak destination breach (`SAFETY_PROTECTED_DATASET`), incompatible schema/type drift (`SAFETY_TYPE_DRIFT`), lease/cursor conflict (`SAFETY_CURSOR_CONFLICT`), raw schema contract drift (`G0_RAW_SCHEMA_CONTRACT`), and mart reconciliation mismatch (`G2_MART_RECONCILIATION`). These block publication in every `dq_mode`.
   - **Shadow / Advisory Rules (P2):** `G1_COMMERCE_CONTROLS` and `G1_WEATHER_COMPLETENESS` are evaluated and logged in `m_soak_dq`; a failure is recorded as `WARN` and does not block publication under the default `dq_mode = "enforce"` (or `"warn"`); it blocks only under the strict `dq_mode = "block"`.
4. **Run Success:** All ordered DAG stages (`resolve_soak_run` -> `commerce_generator_daily` -> `commerce_pg16_load` -> `commerce_incremental_extract_bronze` + `weather_cloud_run` -> `dbt_candidate_build` -> `dq_gates_enforce` -> `wap_publish` -> `write_run_metadata` -> `notify_soak_status`) succeed with a durable `m_soak_dq.run_metadata` row. Primary `SCHEDULED` row selection per `logical_date` breaks ties deterministically by parsed `slo_deadline_utc ASC NULLS LAST`, `ended_at DESC NULLS LAST`, `run_id ASC`.

### Canonical completeness rule

Both scorecards consume the persisted `expected_controls_json` and
`actual_controls_json` fields. Completeness is true only when `completeness_ok`
is explicitly TRUE and both documents contain exactly `commerce_orders` and
`weather_rows`, with positive integer-number values bounded to at most 15 digits
($1 \le n \le 999{,}999{,}999{,}999{,}999$), and each actual
count is at least its expected count. Either key order and JSON whitespace are
accepted; keys use their literal ASCII spelling. Missing/null/empty documents, null values, duplicate/extra keys,
booleans, numeric strings, fractional/exponent notation and overflow fail closed.
Adding a counter requires a reviewed schema/rule change in both consumers.
Decoded producer dictionaries obey the same keys, value types and bounds;
the scorecards do not treat extra decoded-only fields as persisted telemetry.

The SQL validates this bounded JSON grammar before extracting/casting values
with CASE (short-circuit evaluation). This avoids malformed-JSON and scalar-type
differences between BigQuery JSON_VALUE and SQLite extraction. The local parity
harness preserves timestamp microseconds and explicitly emulates bounded INT64
SAFE_CAST, because SQLite CAST clamps overflow. It is not a general BigQuery
JSON/timezone emulator; the actual BigQuery timezone constructor remains subject
to the separately authorized server check.

## 2. SLO Target & Fixed 14-Day Denominator

- **Target:** **$\ge 13 / 14$ good scheduled days** ($92.86\%$).
- **Fixed Denominator ($N = 14$):** Every scheduled calendar date $D_0 \dots D_{13}$ is always included in the 14-day denominator by `m_soak_marts.mart_ops_slo_daily`, **even when no row exists in `m_soak_dq.run_metadata`** (`MISSING_METADATA` = BAD day).
- **Canonical Schedule Window:**
  - VM start: `08:15 ICT` (`01:15 UTC`)
  - DAG schedule & canonical `logical_date`: `09:00:00 ICT` (`02:00:00 UTC`)
  - Consumer publication SLO deadline: `10:00:00 ICT` (`03:00:00 UTC`)
  - Drain / VM stop: `11:00` / `11:15 ICT`

### Mid-soak reading and heartbeat rule

- **Mid-soak evaluation (`D < D14`):** `m_soak_marts.mart_ops_slo_daily` materializes all 14 future spine dates from `soak_t0_date` on day 1, so unelapsed future days carry `scheduled_day_status = 'MISSING_METADATA'` by design. Before D14 close, evaluate SLO attainment and error-budget consumption **only over elapsed days** (`WHERE slo_deadline_utc <= CURRENT_TIMESTAMP()`); future days must never count toward or trigger the 2-bad-days freeze rule below.
- **Heartbeat deduplication:** Both `LiveSoakBoundaries.notify_status` (`src/dataforge/soak/live.py`) and the DAG task `notify_soak_status` emit `SOAK_HEARTBEAT` for each live run, so monitoring/dashboard consumers must count distinct `jsonPayload.run_id`.

## 3. Error Budget Policy

- **Total Error Budget:** **1 bad scheduled day** across the 14-day soak.
- **1 Bad Day Consumed:** Budget is exhausted (`remaining = 0`); owner and orchestrator record root cause and remediation before the next window.
- **2+ Bad Days Consumed:** 13/14 attainment is mathematically impossible; **discretionary changes, feature additions, and planned fault drills are frozen immediately** pending formal postmortem review.

## 4. Late Recovery, Manual Diagnostics, and Fault Drills

1. **Late recovery never rewrites history:** If a failed or delayed day is recovered later (either a canonical `09:00 ICT` rerun with `published_at > 10:00:00 ICT`, or a manual `is_recovery=true` run with `recovery_business_date` in `[T0 - 1, E - 1)`), data availability is restored for downstream consumers, **but the original scheduled day $D$ remains marked BAD (`is_good_slo_day = FALSE`, `scheduled_day_status = 'BAD_LATE_RECOVERY'`)**. On a manual `recovery_business_date` run, `run_metadata.business_date` records the recovered business date distinctly while `run_metadata.logical_date` records the ICT execution/trigger date.
2. **Manual & diagnostic runs:** Runs triggered without the canonical `09:00:00 ICT` logical date (`OFF_SLO_DIAGNOSTIC`) fail closed by default and never add good days to the 14-day SLO numerator.
3. **Planned fault drills:** The two bounded M5.4 drills (`DRILL`) are recorded separately from normal scheduled production runs (`mart_ops_slo_daily.drill_runs_count`), never add extra good SLO days, and count against the consumer error budget if they breach the `10:00 ICT` live publication SLA.
