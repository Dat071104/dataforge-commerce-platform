# Engineering decisions

These records describe technical decisions and their evidence. Owner review remains pending.

The [earlier narrative](https://github.com/Dat071104/dataforge-commerce-platform/blob/d2eb90ac2655d6640974dc394521388949951379/docs/ENGINEERING_DECISIONS.md) remains available as dated repository history.

- [ADR-0001: Commit Terraform provider lockfiles for every root](adr/0001-terraform-provider-lockfiles.md)
- [ADR-0002: Use the existing Week 9 Terraform state prefix](adr/0002-week9-dataops-state-prefix.md)
- [ADR-0003: Require explicit HTTP source rate limits](adr/0003-http-source-rate-limits.md)
- [ADR-0004: Keep the standalone developer lock on Python 3.11](adr/0004-requirements-dev-lock.md)
- [ADR-0005: Define a deterministic CDC reference dedupe contract](adr/0005-cdc-reference-dedupe.md)
- [ADR-0006: Keep generator v2 separate and freeze the small profile](adr/0006-generator-v2-separate-package.md)
- [ADR-0007: Keep delivery anomalies additive to the legacy schema](adr/0007-generator-anomalies-and-legacy-compatibility.md)
- [ADR-0008: Meet the hot-seller share without flattening product popularity](adr/0008-generator-hot-seller-share.md)
- [ADR-0009: Measure peak memory with the platform's standard-library counter](adr/0009-generator-peak-memory-receipts.md)
- [ADR-0010: Use one ephemeral VM for the M2 scale measurements](adr/0010-m2-ephemeral-vm.md)
- [ADR-0011: Reduce EXPLAIN warm-ups when the matrix projects beyond six hours](adr/0011-postgres-matrix-warmups.md)
- [ADR 0012: Allocate container shared memory for the scale benchmark](adr/0012-postgres-container-shared-memory.md)
- [ADR 0013: Recover scale measurements with separate baselines](adr/0013-scale-measurement-recovery.md)
- [ADR 0014: Isolated M3 Target (`m3_dev`), Ad-Hoc TTL Resources, and Direct Schema-Checked Raw Load](adr/0014-m3-isolated-target-and-ad-hoc-ttl.md)
- [ADR 0015: Effective-Dated SCD2 History and Inferred-Member Key Retention](adr/0015-m3-scd2-effective-dates-and-inferred-keys.md)
- [Customer history restatement](adr/0016-customer-history-restatement.md)
- [Bound incremental correction guarantees](adr/0017-bounded-history-correction-guard.md)
- [Preserve legacy model identities while relocating SQL](adr/0018-legacy-native-deprecation.md)
- [Isolate the bounded updated-at experiment](adr/0019-bounded-updated-at-lab.md)
- [ADR-0020: Preserve hard deletes as SCD2 history](adr/0020-m7-cdc-scd2-delete-history.md)
- [ADR 0021: Streaming latency and watermark measurements](adr/0021-m7-streaming-measurements.md)
- [ADR 0022: M7 VM access isolation](adr/0022-m7-iap-access-isolation.md)
- [ADR 0023: Local streaming semantics labs](adr/0023-m7-local-streaming-labs.md)
- [ADR-0024: M8 erasure, residency, and breach-notice controls](adr/0024-m8-erasure-residency-legal-controls.md)
- [ADR 0025: Synthetic metric semantics](adr/0025-synthetic-metric-semantics.md)
- [ADR-0040: M5 soak teardown and retention closeout](adr/0040-m5-soak-teardown-and-retention-closeout.md) (Status: Proposed - pending owner `GO M8.3` and H-11 review; ADR-0026-0039 are reserved/unallocated, so ADR-0040 is milestone-scoped for M8.3 soak closeout)
- [ADR 0041: Late-arriving facts use a bounded 14-day partition-reopen window](adr/0041-late-arriving-facts-bounded-reopen-window.md)

## Earlier decision links

<a id="1-i-keep-the-four-workloads-separate"></a>
- [1. I keep the four workloads separate](https://github.com/Dat071104/dataforge-commerce-platform/blob/d2eb90ac2655d6640974dc394521388949951379/docs/ENGINEERING_DECISIONS.md#1-i-keep-the-four-workloads-separate)
<a id="2-i-preserve-the-local-commerce-model-as-a-reference-point"></a>
- [2. I preserve the local commerce model as a reference point](https://github.com/Dat071104/dataforge-commerce-platform/blob/d2eb90ac2655d6640974dc394521388949951379/docs/ENGINEERING_DECISIONS.md#2-i-preserve-the-local-commerce-model-as-a-reference-point)
<a id="3-i-make-file-identity-explicit-before-loading-data"></a>
- [3. I make file identity explicit before loading data](https://github.com/Dat071104/dataforge-commerce-platform/blob/d2eb90ac2655d6640974dc394521388949951379/docs/ENGINEERING_DECISIONS.md#3-i-make-file-identity-explicit-before-loading-data)
<a id="4-i-use-sequence-order-for-the-week-5-journal"></a>
- [4. I use sequence order for the Week 5 journal](https://github.com/Dat071104/dataforge-commerce-platform/blob/d2eb90ac2655d6640974dc394521388949951379/docs/ENGINEERING_DECISIONS.md#4-i-use-sequence-order-for-the-week-5-journal)
<a id="5-i-preserve-source-grains-and-aggregate-before-joining"></a>
- [5. I preserve source grains and aggregate before joining](https://github.com/Dat071104/dataforge-commerce-platform/blob/d2eb90ac2655d6640974dc394521388949951379/docs/ENGINEERING_DECISIONS.md#5-i-preserve-source-grains-and-aggregate-before-joining)
<a id="6-i-publish-gold-through-a-tested-boundary"></a>
- [6. I publish Gold through a tested boundary](https://github.com/Dat071104/dataforge-commerce-platform/blob/d2eb90ac2655d6640974dc394521388949951379/docs/ENGINEERING_DECISIONS.md#6-i-publish-gold-through-a-tested-boundary)
<a id="7-i-keep-finite-cloud-jobs-separate-from-scheduler-ownership"></a>
- [7. I keep finite cloud jobs separate from scheduler ownership](https://github.com/Dat071104/dataforge-commerce-platform/blob/d2eb90ac2655d6640974dc394521388949951379/docs/ENGINEERING_DECISIONS.md#7-i-keep-finite-cloud-jobs-separate-from-scheduler-ownership)
<a id="8-i-fail-terminal-work-fast-and-bound-each-wait"></a>
- [8. I fail terminal work fast and bound each wait](https://github.com/Dat071104/dataforge-commerce-platform/blob/d2eb90ac2655d6640974dc394521388949951379/docs/ENGINEERING_DECISIONS.md#8-i-fail-terminal-work-fast-and-bound-each-wait)
<a id="9-i-describe-retry-as-at-least-once-submission-with-idempotent-effects"></a>
- [9. I describe retry as at-least-once submission with idempotent effects](https://github.com/Dat071104/dataforge-commerce-platform/blob/d2eb90ac2655d6640974dc394521388949951379/docs/ENGINEERING_DECISIONS.md#9-i-describe-retry-as-at-least-once-submission-with-idempotent-effects)
<a id="10-i-use-keyless-identities-and-keep-live-permissions-explicit"></a>
- [10. I use keyless identities and keep live permissions explicit](https://github.com/Dat071104/dataforge-commerce-platform/blob/d2eb90ac2655d6640974dc394521388949951379/docs/ENGINEERING_DECISIONS.md#10-i-use-keyless-identities-and-keep-live-permissions-explicit)
<a id="11-i-keep-measured-negative-results"></a>
- [11. I keep measured negative results](https://github.com/Dat071104/dataforge-commerce-platform/blob/d2eb90ac2655d6640974dc394521388949951379/docs/ENGINEERING_DECISIONS.md#11-i-keep-measured-negative-results)
<a id="12-i-require-a-complete-cost-bound-before-starting-paid-cloud-work"></a>
- [12. I require a complete cost bound before starting paid cloud work](https://github.com/Dat071104/dataforge-commerce-platform/blob/d2eb90ac2655d6640974dc394521388949951379/docs/ENGINEERING_DECISIONS.md#12-i-require-a-complete-cost-bound-before-starting-paid-cloud-work)
