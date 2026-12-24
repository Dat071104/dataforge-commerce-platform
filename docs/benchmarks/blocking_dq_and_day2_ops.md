# Blocking DQ, Quarantine & Day-2 Operations Benchmark (`v1.2.0`)

Live proof of fail-closed blocking DQ gates, GCS quarantine, atomic Write-Audit-Publish (WAP) pointer publication, and bounded Day-2 cloud operations on an isolated Google Cloud project (`us-central1`, ephemeral 7-day TTL resources, isolated authorized account session).

## Blocking DQ, Quarantine & Atomic WAP

Two consecutive runs used the real live soak boundary adapter against ephemeral `m_soak_raw`, `m_soak_marts`, and `m_soak_dq` datasets plus a temp GCS bucket (uniform bucket-level access, public access prevention enforced, 7-day delete lifecycle). Base consumer mart and pointer were pinned at `run-baseline-v1` (`publication_version = v1`, 10 orders / 1,000 VND).

| Scenario | Mart vs raw reconciliation | Gate verdicts | Persistence / publication | Consumer mart & pointer |
|---|---|---|---|---|
| **A — dirty Decimal mismatch** (`net_sales_vnd = 101,000.00` vs raw orders `100,000.00`, +1,000.00 VND) | `G2_MART_RECONCILIATION` FAIL | `enforced_safety_verdict = FAIL`, `publication_blocked = true`; 8 other gates PASS | `m_soak_dq.dq_results` holds 9 appended rows including `G2_MART_RECONCILIATION` P1 / FAIL / `failing_rows = 1`; GCS quarantine object `quarantine/run-dirty-g2-001/gate_failure_<hex>.json` (195 bytes, keys `run_id`, `verdicts`, metadata `dataforge-sha256`) | `publish_wap` raised `SoakBoundaryError: WAP publication aborted: safety/blocking DQ check failed; last-good pointer preserved`; pointer stayed `run-baseline-v1` / `v1`; consumer rows unchanged (10 orders / 1,000 VND) |
| **B — clean data** (1 order / 100,000 VND matches raw) | `G2_MART_RECONCILIATION` PASS | `enforced_safety_verdict = PASS`, `shadow_dq_verdict = PASS`, `publication_blocked = false`; all 9 gates PASS, 0 new quarantine objects | `publish_wap` returned `wap_action = PUBLISHED`, `publication_version = v<hash[:24]>` (SHA-256 content hash of candidate rows) | Pointer atomically advanced to `run-clean-v2` and new version; consumer mart updated to 1 order / 100,000 VND |

**Gate inventory (accurate scope):** 7 `ENFORCED_SAFETY` P1 gates — `SAFETY_PROTECTED_DATASET`, `SAFETY_TYPE_DRIFT`, `SAFETY_CURSOR_CONFLICT`, `SAFETY_EMPTY_SOURCE`, `SAFETY_DUPLICATE_PK`, `G0_RAW_SCHEMA_CONTRACT`, and `G2_MART_RECONCILIATION`. 2 `SHADOW_ADVISORY` P2 gates — `G1_COMMERCE_CONTROLS` and `G1_WEATHER_COMPLETENESS`. Safety failures persist as `FAIL` / `P1`; advisory failures persist as `WARN` / `P2`.

| `dq_mode` | P1 safety failure | P2 advisory failure |
|---|---|---|
| `enforce` (default) | Blocks publication + GCS quarantine | Recorded as `WARN`; publication continues |
| `warn` (compatibility alias used by diagnostic runs) | Blocks publication + GCS quarantine | Recorded as `WARN`; publication continues |
| `block` (strict) | Blocks publication + GCS quarantine | Blocks publication + GCS quarantine |

P1 means the published numbers would be wrong or unsafe (schema drift, duplicate keys, mart not reconciling to raw), so no mode can bypass it. P2 compares delivered volume with the day's expected controls: a short day is still internally consistent, so by default it is published with a warning. The SLO scorecard separately counts that day as incomplete. Use `block` when a consumer prefers stale data to partial data. The live scenarios above exercised a P1 failure; the P2 behaviour is covered by [unit tests](../../tests/unit/test_blocking_dq_wap.py) against the live adapter with fake clients.

**Atomicity boundary:** a blocked run touches neither the consumer mart nor the pointer. A successful run replaces the consumer mart with a `WRITE_TRUNCATE` table copy and then advances the pointer in a `BEGIN TRANSACTION; MERGE` statement. The two steps are not one transaction: a crash between them leaves the new mart with the old pointer until a retry repeats the copy and moves the pointer.

**Teardown verification:** all three ephemeral datasets and the temp bucket (with its quarantine object) were deleted immediately after the run. Follow-up `GET` calls returned HTTP 404 `NotFound` for the bucket and every dataset; the project retained only its pre-existing warehouse dataset and zero buckets.

## Live Day-2 Chunked Backfill & Late-Fact Replay

Executed through `scripts/day2_ops.py` using the real pinned `dbt 1.11.17` (`bigquery 1.11.3`) with a profiles directory copied verbatim from `dbt/dataforge/profiles.example.yml` and `DBT_DATAFORGE_MAX_BYTES_BILLED = 1,073,741,824` (1 GiB) injected by the CLI planner. Each chunk runs one `fct_order_lifecycle_daily` `insert_overwrite` with the 1 GiB cap enforced via the dbt profile `maximum_bytes_billed` rendered from `DBT_DATAFORGE_MAX_BYTES_BILLED=1073741824`; the same guarded dbt lifecycle validates the manifest before writing.

| Operation | Windows | dbt rc | Top-level jobs | Bytes processed | Bytes billed | Slot-ms |
|---|---|---:|---:|---:|---:|---:|
| Backfill chunk 1 | `2025-12-20 .. 2025-12-26` (7 days) | 0 | 4 | 9.42 MiB | 70.00 MiB | 68,697 |
| Backfill chunk 2 | `2025-12-27 .. 2025-12-31` (5 days) | 0 | 4 | 9.28 MiB | 70.00 MiB | 99,727 |
| **Backfill total** | `2025-12-20 .. 2025-12-31` (12 days, 2 chunks) | 0 | 8 | 18.69 MiB | 140.00 MiB | 168,424 |
| Late-fact replay | `2025-12-01, 2025-12-02` | 0 | 4 | 9.01 MiB | 70.00 MiB | 36,488 |
| **All three runs** | — | 0 | 12 | 27.70 MiB | 210.00 MiB | 204,912 |
| Bounded reconciliation query | replay dates | 0 | 1 | 0.49 MiB | 30.00 MiB | 71,996 |

Metrics come from `region-us-central1.INFORMATION_SCHEMA.JOBS_BY_PROJECT`; script child statements are counted once through their parent `SCRIPT` job to avoid double counting. Metadata queries in each run processed and billed 0 bytes. Maximum single-job bytes billed was `41,943,040` (40.00 MiB, 3.9% of the 1 GiB cap), and every job across the backfill, replay, and verification stayed strictly below `1,073,741,824` bytes.

**Reconciliation (`2025-12-01`, `2025-12-02`, 182 orders):** `fct_order_lifecycle_daily` reconciled to `fct_order_line` and `fct_return` with 0 mismatched orders — gross amount 962,960,000 VND, net order amount 869,212,000 VND, and completed refunds 23,518,000 VND (21 return rows) reconciled with 0 delta; net revenue 785,828,000 VND. The replay used `--skip-verify` because `scripts/verify_financial_controls.py` targets the local PostgreSQL Gold oracle, not cloud BigQuery partitions; the bounded BigQuery reconciliation query is the cloud equivalent. The replay executed partition-scoped `insert_overwrite` with only the `2025-12-01` and `2025-12-02` `order_date` partitions in scope.
