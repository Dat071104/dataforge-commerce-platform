# M8.2 restore receipt

**Outcome:** `RESTORED_AND_VERIFIED` for the frozen M5 D0 source timestamp.
**Data boundary:** source is the M5 synthetic Gold mart; only the owned `m8_restore` clone was created. No source mutation or pointer update occurred.

| Check | Result |
| --- | --- |
| Native source | `m_soak_marts.mart_soak_commerce_weather_daily` |
| Source creation time | 2026-12-07 11:57:34.789 UTC |
| M5 dataset time-travel setting | 168 hours |
| Publication copy-job end timestamp | 2026-12-10 02:03:40.664 UTC |
| Destination clone | `m8_restore.mart_soak_commerce_weather_daily_restored_m8_20261210` |
| Explicit absolute expiration | 2026-12-24 00:00 UTC |
| Schema equality | Pass |
| Row count | 24 source / 24 clone |
| Duplicate-preserving row-hash multiset | Equal; SHA-256 prefix `9dfe082c5d43` |
| Clone DDL bytes processed | 0 reported |
| Copy bytes reported by job / billed bytes | 0 / 0 |
| Logical bytes | 1,083 source / 1,083 clone |
| Physical storage bytes | 2,766 from Tables API metadata |
| Clone submitted | 2026-12-10 08:20:23.132 UTC |
| Clone started | 2026-12-10 08:20:23.421 UTC |
| Clone ended | 2026-12-10 08:20:24.194 UTC |
| Verification completed | 2026-12-10 08:33:03.051990 UTC |
| Clone server start to end | 0.773 seconds |
| Clone submit to DONE | 1.062 seconds |
| Sandbox restore RTO: submit to parity query completion | 5.494 seconds |
| Submit to final metadata/verification receipt | 759.92 seconds |

The storage view query was denied to the current identity; it was not enabled and no IAM was changed. Physical bytes were returned later by the Tables API metadata read. The M8.1+M8.2 ledger records the read query jobs and zero-billed failed dry-run attempts by exact job ID. The shared ledger at this receipt totals 367,001,600 billed bytes (350 MiB); on-demand estimate USD 0.002086 at the published USD 6.25/TiB query rate, not an invoice. See the [BigQuery pricing page](https://cloud.google.com/bigquery/pricing), retrieved 2026-12-10.

The final receipt interval includes client/operator and metadata-recovery elapsed time; it is not clone execution time. The sandbox RTO uses parity-query completion and a timestamp-based RPO assumption. It is not production MTTR or an SLA. The source dataset's fail-safe is not used.
