# M8 retention evidence and proposal

## Applied M8.1 retention

Before the first table creation, the private freeze and retention plan enumerated the affected tables, the fresh UTC ingestion-date partition, predicted row counts, and absolute expiry. The M8.1 tables all use `DATE(ingested_at)` partitioning, 14-day partition expiration, an explicit table expiration at `2026-12-24T00:00:00Z`, and the frozen M8 labels. `m8_privacy` also uses 48-hour time travel. Dataset defaults are 14 days; table expiration was checked independently.

| Layer | Retention | Mechanism | Predicted rows at expiry after erasure | Applied status |
|---|---:|---|---:|---|
| Raw | 14 days | Explicit table expiry + ingestion-date partition TTL | 2 (M3 base + unrelated control) | Metadata verified; timed expiry pending |
| Bronze | 14 days | Explicit table expiry + ingestion-date partition TTL | 2 | Metadata verified; timed expiry pending |
| Staging | 14 days | Explicit table expiry + ingestion-date partition TTL | 2 | Metadata verified; timed expiry pending |
| Gold | 14 days | Explicit table expiry + ingestion-date partition TTL | 2 | Metadata verified; timed expiry pending |
| SCD2 snapshot | 14 days | Explicit table expiry + ingestion-date partition TTL | 4 (two base/control versions each) | Metadata verified; timed expiry pending |
| M8 restore dataset | 14-day dataset default; each copied table still needs its own explicit expiry | Dataset default only; no M8.2 restore table existed at M8.1 close | 0 | Dataset metadata verified; clone is M8.2 work |

The selected partition boundary is `2026-12-10T00:00:00Z`; its 14-day expiry aligns with the absolute table expiry at `2026-12-24T00:00:00Z`. The target and control were counted before the retention options could take effect. After logical erasure, the target is absent and the unrelated control remains until expiry. Expiry is not considered observed until a later read proves it.

## Read-only soak and source metadata

The 2026-12-10 X1 check recorded `m_soak_dq` and `m_soak_marts` in `us-central1`, with 21-day default table expiration, 168-hour time travel, and a `2026-12-31` TTL label. `m3_dev` was in `us-central1`, with 30-day default table expiration, 168-hour time travel, and a `2027-01-02` TTL label. These were metadata reads only; no soak table or expiry setting was changed.

## Production proposal

Do not copy the lab's 14-day duration into a production policy. Set retention by purpose, legal basis, data class, and the actual owner-approved schedule. Separate creation-time table retention from event/business-date partitions. Do not rely on dataset defaults or labels as evidence of table expiry. Before any production TTL change, enumerate affected partitions and expected controls, verify positive before-counts, set explicit expiries, and keep timed-expiry claims pending until observed.

For M8 copies of soak data, apply the source deadline `R = 2026-12-31T00:00:00Z` and the rule `expiry <= min(creation_time + 14 days, R)`. M3/M4-derived copies also stay within the `2027-01-02` source cap. The M8 dataset containers do not expire automatically; the DataForge owner removes the two owned datasets after accepting both M8 PRs, or by the frozen cleanup date if later. This plan itself does not authorize early teardown.

BigQuery time travel was configured at 48 hours for the privacy dataset; the additional seven-day fail-safe remains non-queryable. Logical DELETE and a projected expiry do not establish physical erasure. See the [erasure drill](erasure_drill.md) and [sanitized receipt](../evidence/m8/m8_1_erasure_receipt.md).
