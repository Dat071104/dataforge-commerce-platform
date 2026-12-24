# DataForge M5 14-day soak SLO report

**Status:** Finalized from verified read-only evidence on 2026-12-23 10:26 ICT. No infrastructure or data was modified by this report.

**Scope:** Synthetic M5 finite soak on isolated `m_soak_raw`, `m_soak_core`, `m_soak_marts` and `m_soak_dq` datasets; domains `commerce` and `weather`. Historical M2-M4, Week 7-9 and EXTERNAL resources are out of scope and untouched.

**Clock:** T0 = `2026-12-10T00:00:00Z`, D0..D13 = 2026-12-10..2026-12-23 (Asia/Ho_Chi_Minh), E = `2026-12-24T00:00:00Z`, R = `2026-12-31T00:00:00Z`. Canonical window: VM start 08:15 ICT, DAG 09:00 ICT, consumer publication deadline 10:00 ICT (`03:00:00Z`), stop 11:15 ICT. Target: **>= 13/14 good scheduled days**; total error budget **1 bad day**.

## 1. Evidence and verification state

- **D0-D11 verified:** `m_soak_dq.run_metadata` has 12 rows (one per logical date 2026-12-10..2026-12-21, attempt 1, SCHEDULED, qualifying, not late recovery, SUCCESS, error null) and `dq_results` has 108 rows (12 runs x 9 checks, every check PASS, failing_rows 0). Checked read-only on 2026-12-21 10:18-10:22 ICT with labels `team=dataforge,phase=m5,purpose=soak-daily-check`, 1 GiB cap per query, after 10:15 ICT.
- **Observation honesty:** D0 was same-day; D1-D4 were late checks; D5-D11 were reconstructed after the fact on 2026-12-21, not contemporaneous checks.
- **D12-D13 finalized:** verified from the separate read-only checks supplied for 2026-12-22 and 2026-12-23; observation mode is recorded per row below.
- **All 12 verified D0-D11 rows share** `head_sha=4d737a171b01714ce78fa5b1a18729d3bc08c24c`, `image_digest=sha256:5492e551139d955c0a80729f7ed68570bd6996f5d440157785ed55c6b670caff`, `contract_version=1.0.0`; each has attempt 1, SCHEDULED, qualifying, not late recovery, SUCCESS, error null, completeness true, enforced safety PASS, shadow DQ PASS.

## 2. Per-day schedule and SLO table (fixed 14-day denominator)

Counts are actual/expected (`commerce_orders` / `weather_rows`). Deadline each day is `03:00:00Z` (10:00 ICT); canonical publication window opens at `02:00:00Z` (09:00 ICT).

| Day | Scheduled date | Business date | Run status (attempt/class/qualifying) | Commerce / Weather actual=expected | P1 | P2 | published_at_utc (margin to 03:00Z) | SLO verdict | Observation mode |
|---|---|---|---|---|---|---|---|---|---|
| D0 | 2026-12-10 | 2026-12-09 | attempt 1 / SCHEDULED / qualifying, SUCCESS | 5472/5472 / 3/3 | 5/5 PASS | 4/4 PASS | 2026-12-10T02:03:36.906Z (56.38 min) | **GOOD** | Same-day check 2026-12-10 ~10:40 ICT; metadata re-read 2026-12-21 |
| D1 | 2026-12-11 | 2026-12-10 | attempt 1 / SCHEDULED / qualifying, SUCCESS | 5472/5472 / 3/3 | 5/5 PASS | 4/4 PASS | 2026-12-11T02:03:07.081Z (56.88 min) | **GOOD** | Late check 2026-12-11 ~23:40 ICT; metadata re-read 2026-12-21 |
| D2 | 2026-12-12 | 2026-12-11 | attempt 1 / SCHEDULED / qualifying, SUCCESS | 5472/5472 / 3/3 | 5/5 PASS | 4/4 PASS | 2026-12-12T02:02:57.605Z (57.04 min) | **GOOD** | Late check 2026-12-14; metadata re-read 2026-12-21 |
| D3 | 2026-12-13 | 2026-12-12 | attempt 1 / SCHEDULED / qualifying, SUCCESS | 15048/15048 / 3/3 | 5/5 PASS | 4/4 PASS | 2026-12-13T02:03:22.934Z (56.62 min) | **GOOD** | Late check 2026-12-14; metadata re-read 2026-12-21 |
| D4 | 2026-12-14 | 2026-12-13 | attempt 1 / SCHEDULED / qualifying, SUCCESS | 6019/6019 / 3/3 | 5/5 PASS | 4/4 PASS | 2026-12-14T02:02:29.577Z (57.51 min) | **GOOD** | Late check 2026-12-14; metadata re-read 2026-12-21 |
| D5 | 2026-12-15 | 2026-12-14 | attempt 1 / SCHEDULED / qualifying, SUCCESS | 5472/5472 / 3/3 | 5/5 PASS | 4/4 PASS | 2026-12-15T02:02:36.375Z (57.39 min) | **GOOD** | After-the-fact check 2026-12-21 10:18-10:22 ICT |
| D6 | 2026-12-16 | 2026-12-15 | attempt 1 / SCHEDULED / qualifying, SUCCESS | 5472/5472 / 3/3 | 5/5 PASS | 4/4 PASS | 2026-12-16T02:02:41.176Z (57.31 min) | **GOOD** | After-the-fact check 2026-12-21 10:18-10:22 ICT |
| D7 | 2026-12-17 | 2026-12-16 | attempt 1 / SCHEDULED / qualifying, SUCCESS | 5472/5472 / 3/3 | 5/5 PASS | 4/4 PASS | 2026-12-17T02:02:55.431Z (57.08 min) | **GOOD** | After-the-fact check 2026-12-21 10:18-10:22 ICT |
| D8 | 2026-12-18 | 2026-12-17 | attempt 1 / SCHEDULED / qualifying, SUCCESS | 5472/5472 / 3/3 | 5/5 PASS | 4/4 PASS | 2026-12-18T02:02:39.879Z (57.34 min) | **GOOD** | After-the-fact check 2026-12-21 10:18-10:22 ICT |
| D9 | 2026-12-19 | 2026-12-18 | attempt 1 / SCHEDULED / qualifying, SUCCESS | 5472/5472 / 3/3 | 5/5 PASS | 4/4 PASS | 2026-12-19T02:02:31.955Z (57.47 min) | **GOOD** | After-the-fact check 2026-12-21 10:18-10:22 ICT |
| D10 | 2026-12-20 | 2026-12-19 | attempt 1 / SCHEDULED / qualifying, SUCCESS | 6019/6019 / 3/3 | 5/5 PASS | 4/4 PASS | 2026-12-20T02:02:57.141Z (57.05 min) | **GOOD** | After-the-fact check 2026-12-21 10:18-10:22 ICT |
| D11 | 2026-12-21 | 2026-12-20 | attempt 1 / SCHEDULED / qualifying, SUCCESS | 6019/6019 / 3/3 | 5/5 PASS | 4/4 PASS | 2026-12-21T02:02:13.394Z (57.78 min) | **GOOD** | After-the-fact check 2026-12-21 10:18-10:22 ICT |
| D12 | 2026-12-22 | 2026-12-21 | attempt 1 / SCHEDULED / qualifying, SUCCESS | 5472/5472 / 3/3 | 5/5 PASS | 4/4 PASS | 2026-12-22T02:02:56.547874+00:00 (57.06 min) | **GOOD** | Same-day contemporaneous read-only check 2026-12-22 10:17-10:25 ICT (after 10:15 ICT blackout); clock-guarded, ADC valid, no VM/BigQuery writes; source drafts/soak_d12_check.md (RUN_M5 note 26) |
| D13 | 2026-12-23 | 2026-12-22 | attempt 1 / SCHEDULED / qualifying, SUCCESS | 5472/5472 / 3/3 | 5/5 PASS | 4/4 PASS | 2026-12-23T02:02:43.472242+00:00 (57.28 min) | **GOOD** | Same-day contemporaneous read-only check 2026-12-23 10:18-10:30 ICT (after 10:15 ICT blackout); clock-guarded, ADC valid, no VM/BigQuery writes; source drafts/soak_d13_check.md (RUN_M5 note 27) |

### Attainment, error budget and classifications

- **Final fixed-denominator result:** **14/14 GOOD; 0 BAD**; target >= 13/14 -> **MET**; W7-06 status: **MET**.
- **Error budget:** 1 bad day allowed; **0 consumed, 1 remaining**.
- **Classifications:** missing schedule dates 0; `BAD_LATE_RECOVERY` days 0; `BAD_GATE_OR_TIMEOUT` days 0; late recoveries 0; drill rows 0; diagnostic rows 0. Diagnostic and drill runs are never counted as good days.
- **SLO rules source:** [docs/ops/slo.md](../slo.md) and [docs/ops/soak/runbook.md](runbook.md).

## 3. Controls, publication evidence and SLO predicates

- **Completeness:** persisted expected/actual controls contain exactly `commerce_orders` and `weather_rows`; completeness is true only when actual >= expected for both domains. Per-day counts are shown above.
- **Freshness:** publication timestamps and margins are shown per day; any late recovery or missed deadline is classified as bad and never rewritten as on-time.
- **Correctness gates:** P1 (5): `SAFETY_CURSOR_CONFLICT`, `SAFETY_DUPLICATE_PK`, `SAFETY_EMPTY_SOURCE`, `SAFETY_PROTECTED_DATASET`, `SAFETY_TYPE_DRIFT`; P2 (4): `G0_RAW_SCHEMA_CONTRACT`, `G1_COMMERCE_CONTROLS`, `G1_WEATHER_COMPLETENESS`, `G2_MART_RECONCILIATION`. This is the classification in force during the soak; `v1.2.0` later promoted `G0_RAW_SCHEMA_CONTRACT` and `G2_MART_RECONCILIATION` to P1 (now 7 P1 / 2 P2, see the [SLO definition](../slo.md)).
- **Publication/WAP evidence:** per-run `run_metadata` retains `published_at`, `publication_version`, `gate_verdicts_json`, `job_ids_json`, `head_sha` and `image_digest`; final 14-day pointer/version reconciliation is recorded in the M8.3 PR.

## 4. Gate switch, adaptive-volume advisory and drills

- **Shadow -> block gate switch outcome (C-R2):** KEEP SHADOW through D13; 10 consecutive clean runs first met at D9 2026-12-19; no live gate change and no retrospective relabelling; D0-D11 are 12 consecutive clean qualifying runs (quantitative condition met, promotion not executed: no valid live F-N0 soak proof, no reviewed per-check configuration, no live deploy authorization, only D12-D13 remained).
- **Adaptive-volume check (B-R3) advisory replay (0 extra BigQuery jobs/bytes; not deployed to live gate):** D7-D9 commerce WITHIN_RANGE (5472 in [5468.5, 5475.5]); D10-D11 commerce OUTSIDE_RANGE (6019 > 5475.5; advisory only, caused by MAD=0 floor 1.0 and matching persisted expected controls); weather WITHIN_RANGE all tested days (3 in [0, 6.5]); pre-T0 missing dates reported, not imputed. No deployment or gate change.
- **Planned drills (B3 / D-R4):** 0/2 drills executed - parked; no isolated target/harness approved for the live DQ gate/WAP path, AF7 email allowance delivery-unverified, and no owner GO for a drill write; W7-02/H-9 human receipt evidence therefore remains pending and is not claimed as a drill pass.
- **H-9 owner receipt evidence and historical alert search:** UNVERIFIED (OWNER EVIDENCE NOT PROVIDED): no H-9 owner receipt evidence and no historical alert inbox search result (found/not-found per alert, timestamps, evidence path) was provided to this read-only lane. Read-only Monitoring shows 17 historical alerts total, 0 open, 17 closed, openTime 2026-11-12T09:47:11Z..2026-11-21T07:29:08Z (all pre-T0) and 0 alerts associated with an M5/soak policy; incident state is not a delivery receipt and no delivery is inferred from emitted logs or incidents.

## 5. Incidents, lessons and postmortems

- **Incidents:** 0 M5/soak-policy incidents during D0-D13 (2026-12-10..2026-12-23): 0 alerts associated with the 3 M5 policies (m5-m5soak01-cost-warning, m5-m5soak01-deadman, m5-m5soak01-dq-p1, all enabled) and 0 alerts with openTime >= 2026-12-10T00:00:00Z. Historical pre-T0 alerts: 17 total, 0 open, 17 closed, openTime 2026-11-12T09:47:11Z..2026-11-21T07:29:08Z. Alert delivery/notification receipts are not inferred from Monitoring incidents and remain unverified (H-9 pending).
- **Lessons/postmortems:** No soak-window incident occurred, so there is no soak-window incident postmortem to publish. Lessons: (1) observation mode must be recorded honestly (D0 and D12-D13 were same-day checks; D1-D4 late checks; D5-D11 after-the-fact reconstructions) and a late entry never relabels a day as contemporaneous; (2) the rolling advisory band is narrow when MAD=0 and scale_floor=1.0 (commerce D10-D11 6019 OUTSIDE_RANGE was advisory only and matched persisted expected controls, while D12-D13 returned WITHIN_RANGE) - advisory warnings are not gate failures or incidents; (3) gcloud CLI user-token refresh prompts in non-interactive mode are avoided by using short-lived ADC BigQuery/REST reads with 1 GiB caps, labels and no retries; (4) finite schedule/stop backstops and block-project-ssh-keys stayed intact, and B3 remains parked 0/2 while B4 stays KEEP SHADOW because quantitative clean days alone do not satisfy the additional promotion prerequisites.

## 6. Cost (estimates unless reconciled)

Estimates only unless reconciled against billing (no invoice/billing reconciliation performed in this read-only lane; not an invoice claim). Read-only check queries: 2 BigQuery jobs, 20,971,520 B (20 MiB) billed total, gross on-demand estimate USD 0.000119 (approximate; free tier may apply). Soak metadata snapshot D0-D13: 14 days x 262,144,000 billed bytes = 3,670,016,000 B and 14 x USD 0.00149 estimated = USD 0.02086 (run_metadata snapshot, not a deduplicated job-ledger reconciliation and not an invoice). Final soak-window actual cost is unverified without billing ledger/invoice reconciliation.

## 7. Retained data and closeout status

- Accepted soak data is retained only to R = `2026-12-31T00:00:00Z`; D14 closeout and the dated R cleanup are executed only under the reviewed closeout plan, owner `GO M8.3` and ADR-0040, never via blanket destroy or state removal.
- **D14 closeout executed 2026-12-24 UTC:** Artifact Registry pre-clean removed the 12 enumerated runtime images (inventory 12 -> 0); the exact saved closeout plan (SHA-256 verified before apply) applied with `0 added, 0 changed, 53 destroyed`, leaving 7 retained no-op resources including the 40 GiB data disk, the transport bucket, the four `m_soak_*` datasets and the enumerated CI scratch dataset. The follow-up plan exited 0 with `No changes`, and the closeout plan safety check returned `PLAN_SAFETY_OK`. All 47/47 exact-name NotFound and preservation checks passed, including project SSH metadata SHA-256 unchanged and zero residual soak IAM bindings. The state backend remains untouched pending separate retirement.
