# M8.2 BigQuery clone restore drill

## Procedure

The drill restores one native M5 Gold table into the owned `m8_restore` dataset using a BigQuery clone at a frozen point in time. It reads M5 metadata and job records, confirms the source table and destination, and freezes the completed publication copy-job end timestamp before the clone DDL. The timestamp is later than the reported `published_at`, which is recorded before the copy and pointer update.

The executor runs the local discovery mode first. It validates the approved source/destination manifest, source location and type, source creation time, source dataset time-travel window, completed publication job, destination absence, and explicit absolute expiration. Apply mode creates only the frozen destination, with M8 labels and expiration in the clone DDL. The live M5 source is never changed or repointed.

The comparison uses the schema signature and a duplicate-preserving multiset hash: each explicit top-level row projection is serialized, SHA-256 hashed, sorted with duplicates retained, aggregated, and SHA-256 hashed again. The source comparison uses `FOR SYSTEM_TIME AS OF` the frozen timestamp; the destination comparison reads the restored clone. Each SELECT is dry-run first, has an explicit projection, a 5 GiB per-query billed-bytes ceiling, and is counted in the shared 50 GiB M8 ledger.

## Observed result

| Measure | Result |
| --- | --- |
| Source | `m_soak_marts.mart_soak_commerce_weather_daily`, native table |
| Source dataset time travel | 168 hours, read from metadata |
| Source table creation | 2026-12-07 11:57:34.789 UTC |
| Publication `published_at` | 2026-12-10 02:03:36.906 UTC |
| Completed publication copy-job end / restore timestamp | 2026-12-10 02:03:40.664 UTC |
| Destination | `m8_restore.mart_soak_commerce_weather_daily_restored_m8_20261210` |
| Destination expiry | 2026-12-24 00:00 UTC |
| Schema | Equal |
| Row count | 24 source / 24 clone |
| Duplicate-preserving row multiset SHA-256 | Equal; prefix `9dfe082c5d43` |
| Clone-job bytes processed | 0 reported by the clone DDL job |
| Logical bytes | 1,083 source / 1,083 clone |
| Physical storage bytes | 2,766 from the BigQuery Tables API metadata |
| Clone server start to end | 0.773 seconds |
| Clone submission to DONE | 1.062 seconds |
| Observed sandbox restore RTO: submission to completed parity queries | 5.494 seconds |
| Submission to final metadata/verification receipt | 759.92 seconds |
| RPO assumption | State at the completed M5 publication copy-job end timestamp |

The RTO is a single sandbox observation, not production MTTR or an SLA. The longer receipt interval includes client/operator and metadata-recovery elapsed time; it is not clone execution time. The RPO is timestamp based. The clone is an independent retained object with an explicit expiry; it is not evidence of a production recovery point outside this timestamp.

The regional `INFORMATION_SCHEMA.TABLE_STORAGE` query was denied for the current executor identity. No IAM was changed. The physical-byte value was obtained from the destination Table resource metadata instead. BigQuery documents `numTotalPhysicalBytes` as an output-only table field; storage statistics can be delayed. If that field is absent on a later run, the receipt must say physical bytes were unavailable rather than infer them from logical bytes.

The clone uses `CREATE TABLE CLONE ... FOR SYSTEM_TIME AS OF` with explicit label and expiry options. See [BigQuery clone DDL](https://docs.cloud.google.com/bigquery/docs/reference/standard-sql/data-definition-language#create_table_clone_statement), [clone creation](https://docs.cloud.google.com/bigquery/docs/table-clones-create), [Table resource storage fields](https://docs.cloud.google.com/bigquery/docs/reference/rest/v2/tables), and the [TABLE_STORAGE view](https://docs.cloud.google.com/bigquery/docs/information-schema-table-storage), retrieved 2026-12-10.
