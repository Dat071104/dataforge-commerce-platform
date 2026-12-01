---
name: dataforge-streaming-cdc
description: Deepen DataForge CDC streaming - Debezium, Kafka and Spark Structured Streaming to Delta, SCD2 from CDC with MERGE, effectively-once replay proof, DLQ and replay, latency and throughput measurement, Protobuf schemas, Kafka semantics and Pub/Sub emulator labs.
---

# CDC streaming depth (Week 8)

1. Read `labs/streaming_cdc/*`, `docs/week8/*` and the T1-T7 integration tests in `tests/streaming_cdc/` before any change. T1-T7 must stay green. Spark runs only in Docker.
2. Wording: at-least-once delivery from Kafka plus an idempotent MERGE sink gives effectively-once results at the table. Never claim end-to-end exactly-once.
3. SCD2 from CDC inside `foreachBatch`: dedupe the micro-batch to the latest event per key by source LSN or timestamp, apply in LSN order, close the current version (`valid_to` = event time), insert the new version. A delete closes the version and sets `is_deleted`. The tombstone after a delete is ignored. The sink is keyed by (pk, LSN) so replays are no-ops.
4. Parity: on one shared change-set fixture, the CDC-built SCD2 equals the dbt snapshot semantics (same `[valid_from, valid_to)` contract). The test is written by the independent test author.
5. Replay proof: process the same offset range twice (reset the consumer group or use a new checkpoint). Table content and row hashes must be unchanged.
6. DLQ: deserialization errors, schema-incompatible records and null keys go to a DLQ topic and a quarantine Delta table (error class, base64 raw bytes, topic/partition/offset, timestamp). A replay tool reprocesses after the fix. Expose a DLQ-rate metric and alert threshold.
7. Latency and throughput: carry the source commit timestamp. Measure commit -> visible in Delta as p50/p95/p99 under a stated event rate. Tune `maxOffsetsPerTrigger`, trigger interval and partition count. Record consumer lag over the run.
8. Schema Registry: Avro subjects exist. Add one Protobuf subject with BACKWARD compatibility. Show a compatible change accepted and an incompatible change rejected (HTTP 409).
9. Kafka semantics lab: key -> partition ordering, rebalance when a consumer joins or leaves, auto vs manual commit, idempotent producer plus transactions read with `isolation.level=read_committed`. Save scripts and outputs.
9a. Late data: test the watermark at several settings and report kept vs dropped rows (the W8 "2 dropped rows" are fixture-specific).
10. Pub/Sub emulator lab (no cloud cost), labelled "emulator" everywhere: ordering keys, ack deadline and redelivery, dead-letter topic, and a Kafka <-> Pub/Sub concept mapping table. Acceptance follows the sheet-07 checks P1-P4 of the v1 report. No cloud Pub/Sub (decision DD-5).
11. Run the compose stack once on the owner's laptop (Docker Desktop) and save a receipt, in addition to CI. The preflight requires at least 6,144 MiB free RAM; never lower the threshold. If it fails, W8-01 stays PARTIAL with the reason.
