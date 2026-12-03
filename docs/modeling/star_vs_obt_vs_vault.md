# Star, OBT and mini Vault on the synthetic fixture

All three layouts return the same result hash for each fixed query before bytes or latency are compared. [Measured receipt](../evidence/m3/comparison_patterns.json).

| Query | Layout | Bytes processed per run | Median seconds (n=3) |
|---|---|---:|---:|
| province_daily | star | 3,271,708,622 | 1.032 |
| province_daily | obt | 572,951,066 | 0.759 |
| province_daily | vault | 6,486,219,266 | 2.669 |
| category_monthly | star | 3,183,670,639 | 0.994 |
| category_monthly | obt | 678,345,678 | 0.505 |
| category_monthly | vault | 6,468,828,261 | 2.529 |
| historical_segment | star | 3,187,324,393 | 1.024 |
| historical_segment | obt | 643,070,516 | 0.560 |
| historical_segment | vault | 6,472,482,015 | 2.666 |

The OBT stores only the columns needed by this workload. That narrow projection gives it a read advantage here; a broad operational OBT can have different costs. The star retains conformed reusable dimensions. The mini Vault joins hubs, a line link and satellites, adding key/storage/join overhead for these analytical queries. None of these three queries establishes a general architecture winner.

The comparison uses bounded 2024–2025 dates and explicitly disables query-result caching. It does not flush infrastructure caches or randomize execution order; medians remain descriptive of this run. Query runtime is job start-to-end, not client startup. Bytes, slot-ms and all three repetitions are in the linked receipt.

The mini Vault is a learning decomposition of accepted gold output, not an independent raw ingestion system, enterprise historization platform or production CDC design. Its customer satellite retains business-effective versions; this experiment does not implement arrival-time load auditing or source reconciliation.

## Build and storage overhead

The comparison build creates 8 extra tables. [Receipt](../evidence/m3/comparison_patterns.json) records lifecycle duration, rows and logical bytes per table. OBT storage is separate from the star; the mini Vault storage is the sum of its hub/link/satellite tables. These tables have the same absolute expiry as the accepted fixture and are not recurring compute.

## Compatibility controls

The SQL-only legacy relocation preserves relation identities, config, refs and raw SQL. Bounded frozen inputs produce identical row counts, both-direction EXCEPT results and measure sums before/after relocation. [Legacy receipt](../evidence/m3/legacy_relocation_receipt.json).

Two preserved PostgreSQL controls on the same large seed reproduce monthly-growth and category-top-product result hashes. M3 soft-deletion exclusions are reconciled explicitly rather than silently applied to the older policy. [Mini2 parity receipt](../evidence/m3/legacy_mini2_parity.json). These controls do not certify every historical Mini2 query.
