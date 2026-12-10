# M8.1 synthetic erasure drill

**Outcome:** `LOGICAL_PURGE_CONFIRMED` on 2026-12-10. This is a synthetic lab demonstration, not a claim of physical erasure or legal completion.

## Fixture and layout

The drill creates an isolated mini-lineage in `m8_privacy`: one current synthetic dimension row from `m3_dev.dim_customer`, plus two new profiles generated in process (one subject and one stable unrelated control). The process-only HMAC key and profile values are never written to local files or logs. The M3 source is only read.

The lineage is `raw_customer_profiles` → `bronze_customer_profiles` → `stg_customer_profiles` → `gold_customer_profiles`, with an SCD2 `snap_customer_profiles` table derived from staging. Raw, bronze, and staging contain the synthetic fixture values; gold contains an allowlisted masked/tokenized projection. The SCD2 table has two non-overlapping versions per identity.

This mini-lineage stands in for the soak lineage because M8.1/M8.2 cannot write to `m_soak_*` datasets before the M5 closeout. It is not evidence that production tables share these exact schemas or dependencies.

## Before and after counts

| Layer | Total before | Subject before | Control before | Subject at fixed pre-delete time | Subject current after | Control after | Total after |
|---|---:|---:|---:|---:|---:|---:|---:|
| Raw | 3 | 1 | 1 | 1 | 0 | 1 | 2 |
| Bronze | 3 | 1 | 1 | 1 | 0 | 1 | 2 |
| Staging | 3 | 1 | 1 | 1 | 0 | 1 | 2 |
| Gold | 3 | 1 | 1 | 1 | 0 | 1 | 2 |
| SCD2 snapshot | 6 | 2 | 2 | 2 | 0 | 2 | 4 |

Each delete targets only one of the five frozen native tables in `m8_privacy`, in reverse dependency order: snapshot, gold, staging, bronze, raw. The token is a named query parameter; it is not interpolated into SQL. All target metadata is validated before the first delete. A rerun completed with zero rows deleted in all five tables.

## Partial-run recovery

Before the first DELETE, the runner writes an ignored, manifest-hash-bound `erasure_attempts.json` checkpoint. It records the phase, fixed pre-delete timestamp, table creation times, before-counts, exact submitted job IDs, terminal billing, and completed layers. It explicitly records that neither the subject token nor the HMAC key is persisted. Each job status update and final byte settlement is written to the byte ledger, the job-event journal and the checkpoint before the runner moves on. Each of those files is replaced atomically, but the three writes are not one transaction.

`--resume` first reloads any exact pending BigQuery job IDs and waits for terminal state and final billed-byte metadata. It stops while any job remains unresolved. A job is settled only from terminal metadata: reported billing wins; a finished job that returned an error, processed no bytes and was not cancelled by us is recorded at zero billed bytes with the basis `error_without_billing_statistic`, because the API omits the billing field for such jobs and BigQuery does not charge errored queries; a submission the API definitively rejected, with no job found for the exact ID, is released with the basis `submission_rejected_no_job`. Anything that cannot be proven (a finished job that processed bytes but reports no billing, a cancelled job, a timeout or lookup failure, or a process death before the job was inserted) keeps its byte reservation and stops the run for operator review. After validating the checkpoint and all owned-table metadata, it recovers the synthetic subject/control tokens from the raw table's fixed historical version using the checkpoint timestamp and `fixture_role`; the returned values stay in process memory. It skips only DELETE layers whose exact recorded jobs are terminal-successful, reruns the remaining idempotent deletes, repeats the zero-row idempotency pass, then rechecks current counts, controls, and the same fixed historical timestamp. If the checkpoint is missing/malformed, the manifest changed, exact job evidence is unavailable, or the 48-hour recoverable window has elapsed, the runner stops for operator review. It never regenerates the HMAC key or treats an unrecorded job as complete.

## Time travel and residual retention

`m8_privacy.max_time_travel_hours=48` was read back after creation. The fixed pre-delete timestamp was `2026-12-10T05:31:44.007416Z`, after all five table creation timestamps. Current subject counts are zero, while queries `FOR SYSTEM_TIME AS OF` that fixed time retain the positive counts above.

The 48-hour setting is **CONFIG_VERIFIED**; no 48-hour expiry was observed. BigQuery's additional seven-day fail-safe is non-queryable and is not a user-facing recovery path. No Customer Care restore was attempted. Expiry of the table/partition is still **PENDING** until observed. The SCD2 table is an ordinary native table, not a BigQuery snapshot. No PII clone or snapshot was made; the separate M8 restore dataset is for the non-PII M5 Gold restore drill.

The evidence proves a logical row purge in this fixture and documents bounded residual retention. It does not prove immediate physical erasure, key shredding, production lineage completeness, or legal completion. See the [sanitized receipt](../evidence/m8/m8_1_erasure_receipt.md), [retention note](retention.md), and [A7 legal source register](legal_sources.md).
