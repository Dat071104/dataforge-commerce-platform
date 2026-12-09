# Customer CDC SCD2, DLQ, and replay

## Scope

This Week 8 extension exercises a synthetic customer CDC topic because the current operational source does not contain a customer table. The test records use Debezium-shaped JSON envelopes and the customer change-set fixture under `tests/streaming_cdc/fixtures/scd2/`. The existing orders pipeline remains on its Avro topic.

The pure transition function is `labs.streaming_cdc.scd2.apply_changes(rows, batches)`. It returns the full SCD2 history and can be tested without Spark. The customer Kafka stream calls `apply_changes_spark` from `foreachBatch`; that adapter uses the same transition logic and writes only changed rows through a Delta `MERGE` into `dim_customer_scd2`.

## SCD2 contract

- A micro-batch keeps the greatest `(source_lsn, transaction_order)` event per customer. Winners are applied in source-version order, independent of Kafka arrival order within the batch.
- `source.ts_ms` supplies the event time. Intervals are half-open: `[valid_from, valid_to)`. A current row has `valid_to = NULL` and `is_current = true`.
- An upsert opens a live version when a tracked attribute changes or the current version is deleted. An unchanged update advances the stored source version without creating a new history row.
- A delete closes the live row and opens a deleted version from the before-image. The deleted version is current until a later re-insert. Tombstones are ignored, and a delete for a key never seen by the sink creates no history.
- The sink retains source-event fingerprints on each current row. An exact replay is a no-op; a reused `(customer_id, source_lsn, transaction_order)` with a different payload fails closed.

The lab keeps those fingerprints in an internal JSON field on the current row so the pure adapter can prove conflict detection without a second state store. This field grows with the replay horizon; a production sink should place the identity ledger in a separate table with an explicit retention policy.

Delivery wording: **at-least-once delivery + idempotent sink = effectively-once**. The claim is limited to the Delta table result. It does not claim end-to-end exactly-once processing.

## Replay proof

The customer stream records each processed Kafka micro-batch as per-partition start and exclusive end offsets. The replay endpoint reads those exact offset ranges again, preserving the original batch boundaries, and submits the records to the same Delta sink. The generated receipt `docs/week8/evidence/m7_scd2_replay.json` contains the ranges, before and after full-row SHA-256 sets, and the unchanged result. CI artifacts retain the receipt for the exact workflow run.

## DLQ and quarantine

Invalid customer records are separated from the SCD2 sink:

| Condition | Error class |
|---|---|
| Invalid UTF-8 or JSON | `DeserializationError` |
| Invalid envelope, operation, key shape, source version, or customer image | `SchemaIncompatibleError` |
| Missing Kafka key | `NullKeyError` |

Each rejected record is published to the customer DLQ topic and merged into the quarantine Delta table by a stable hash of `(topic, partition, offset)`. The quarantine row retains the error class, base64-encoded key and value bytes, topic, partition, offset, Kafka record timestamp, and quarantine timestamp. The topic and table can receive duplicate deliveries; consumers should use `message_id` as the idempotency key.

The metric at `customer_dlq_rate.json` reports cumulative quarantined records divided by all processed records since the current stream checkpoint. The documented alert threshold is **1%**. The metric is a local artifact; no cloud alert is created.

After correcting a record, provide its `message_id`, corrected key, and corrected Debezium envelope in a JSON corrections file, then run `python -m labs.streaming_cdc.cli replay-dlq <file>` with `DATAFORGE_W8_STATUS_URL` set to the running Week 8 status API. The replay path validates the correction, applies it through the SCD2 sink, and marks the quarantine row. A second replay of the same quarantine row returns `already_replayed` without changing the table.

## CI evidence

The Week 8 CI workflow runs the Spark parity test in its unit lane and T8-T11 in the Compose integration lane alongside T1-T7. T8 compares the Delta history to the shared CSV fixture and writes `m7_scd2_parity.json`; T9 replays the recorded Kafka offsets and writes both hash sets to `m7_scd2_replay.json`; T10 checks the three error classes, Kafka DLQ, quarantine table, and rate metric in `m7_customer_dlq.json`; T11 corrects and replays one quarantined record twice and writes `m7_dlq_replay.json`.

The exact-head CI run identifier and its evidence artifact are recorded here after the PR workflow completes. Until then, no CI receipt or run number is claimed.
