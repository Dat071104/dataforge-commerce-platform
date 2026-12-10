# ADR-0024: M8 erasure, residency, and breach-notice controls

**Status:** Implemented for the synthetic M8 lab; production legal review pending.

**Date:** 2026-12-10

## Context

Week 9's erasure API was local-only. It could model matching rows but did not exercise native BigQuery tables, explicit retention, or BigQuery's historical-data behavior. The M5 soak datasets are read-only during M8.1/M8.2, so the drill needed a small separate lineage. The configured lab location is `us-central1`; real Vietnamese personal data there would require a cross-border analysis under Law 91 Article 20. M8 uses synthetic values and makes no production-compliance claim.

The legal register previously left the current breach-notice rule unverified. Official Law 91/2025 and Decree 356/2025 texts now support an engineering runbook with a conditional authority clock and a separate location/biometric subject-notice rule.

## Decision

- Keep the W9 `plan_erasure` and `simulate_local_erasure` APIs intact. Add a separate M8 apply path restricted to the exact five frozen native tables in `m8_privacy`; require explicit apply, validate all metadata before deletes, and bind the subject token as a query parameter.
- Exercise the path using one M3 synthetic row plus one in-memory synthetic subject and one stable control. Delete downstream-to-upstream, verify all current subject counts are zero, verify control counts unchanged, rerun for idempotency, and query a fixed post-creation/pre-delete timestamp.
- Configure `m8_privacy` for 48-hour time travel and set explicit 14-day table and ingestion-partition expiration. Report `LOGICAL_PURGE_CONFIRMED` with `CONFIG_VERIFIED` time-travel settings, positive historical counts, the seven-day non-queryable fail-safe, and timed expiration pending until observed.
- Keep the A7 runbook conditional: Law 91 Article 23(1)'s 72-hour authority notice starts at discovery and applies only to the stated harm-triggered class; Decree 356 Article 29 separately covers affected-subject notice for location/biometric incidents. Do not claim a universal 72-hour rule or send a notice from this lab.
- Treat Singapore as a regional option, not a legal conclusion. A real move requires a reviewed transfer assessment, new regional resources, and a full cost model based on selected regional rates and actual usage.

## Alternatives considered

- Reuse the soak datasets directly. Rejected because M8 may read them but cannot write them before M5 closeout.
- Treat row DELETE or table expiry as physical erasure. Rejected because 48-hour time travel and the non-queryable fail-safe retain residual copies.
- Use shared-key deletion as crypto-shredding. Rejected because the existing shared HMAC key is not an encryption key and deleting it would affect every subject without purging BigQuery history.
- Assume an all-events 72-hour deadline from the historical Decree 13 regime. Rejected because Decree 13 ceased to have general effect on 2026-01-01; current Law 91 and Decree 356 distinguish the notice scopes.

## Consequences and limitations

The lab now has a repeatable synthetic delete protocol and receipts. It does not prove production lineage completeness, physical erasure, observed 48-hour expiry, timed retention expiry, cryptographic shredding, or legal completion. The required legal review for production remains open. See [erasure](../governance/erasure_drill.md), [retention](../governance/retention.md), [residency](../governance/residency.md), and [legal sources](../governance/legal_sources.md).
