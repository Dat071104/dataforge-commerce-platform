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

## Time travel and residual retention

`m8_privacy.max_time_travel_hours=48` was read back after creation. The fixed pre-delete timestamp was `2026-12-10T05:31:44.007416Z`, after all five table creation timestamps. Current subject counts are zero, while queries `FOR SYSTEM_TIME AS OF` that fixed time retain the positive counts above.

The 48-hour setting is **CONFIG_VERIFIED**; no 48-hour expiry was observed. BigQuery's additional seven-day fail-safe is non-queryable and is not a user-facing recovery path. No Customer Care restore was attempted. Expiry of the table/partition is still **PENDING** until observed. The SCD2 table is an ordinary native table, not a BigQuery snapshot. No PII clone or snapshot was made; the separate M8 restore dataset is for the non-PII M5 Gold restore drill.

The evidence proves a logical row purge in this fixture and documents bounded residual retention. It does not prove immediate physical erasure, key shredding, production lineage completeness, or legal completion. See the [sanitized receipt](../evidence/m8/m8_1_erasure_receipt.md), [retention note](retention.md), and [A7 legal source register](legal_sources.md).
