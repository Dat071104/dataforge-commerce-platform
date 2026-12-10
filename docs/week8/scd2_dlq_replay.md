# Customer CDC SCD2, DLQ, and replay

## Scope

This Week 8 extension exercises a synthetic customer CDC topic because the current operational source does not contain a customer table. The test records use Debezium-shaped JSON envelopes and the customer change-set fixture under `tests/streaming_cdc/fixtures/scd2/`. The existing orders pipeline remains on its Avro topic.

The pure transition function is `labs.streaming_cdc.scd2.apply_changes(rows, batches)`. It returns the full SCD2 history and can be tested without Spark. The customer Kafka stream calls `apply_changes_spark` from `foreachBatch`; that adapter uses the same transition logic and writes only changed rows through a Delta `MERGE` into `dim_customer_scd2`.

## SCD2 contract

- A micro-batch keeps the greatest `(source_lsn, transaction_order)` event per customer. Winners are applied in source-version order, independent of Kafka arrival order within the batch.
- `source.ts_ms` supplies the event time. Intervals are half-open: `[valid_from, valid_to)`. A current row has `valid_to = NULL` and `is_current = true`.
- An upsert opens a live version when a tracked attribute changes or the current version is deleted. An unchanged update advances the stored source version without creating a new history row.
- A delete closes the live row and opens a deleted version from the before-image. The deleted version is current until a later re-insert. Tombstones are ignored, and a delete for a key never seen by the sink creates no history.
- **Timestamp ties.** Every transition that opens a new version (a changed upsert, a delete, a re-insert after a delete) must have a `source.ts_ms` strictly greater than the current version's `valid_from`. A transition at the same millisecond is rejected with `ValueError` before any row is built (fail closed), so no empty `[t, t)` interval and no duplicate `(customer_id, valid_from)` MERGE key can reach Delta. Debezium `ts_ms` is the commit time at millisecond precision, so two changes to one customer in the same transaction can tie; if they are split across micro-batches the stream stops on that event for an operator to resolve. An update with unchanged tracked attributes, or a repeated delete of an already deleted key, opens no version and is not affected.
- The sink retains source-event fingerprints on each current row. An exact replay is a no-op; a reused `(customer_id, source_lsn, transaction_order)` with a different payload fails closed.
- **Ignored events leave no trace.** A stale event (its `(source_lsn, transaction_order)` is not newer than the current version) and a delete for a key the sink never saw change no stored column, including the fingerprint field. The fingerprints are recorded only when an event advances a key. A replay of any recorded range therefore leaves every stored column, and every full-row hash, as the first pass left them, and the Delta table receives no new commit. The cost is that an identity that was only ever ignored is not remembered: a different payload at that identity is ignored again instead of failing closed.

The lab keeps those fingerprints in an internal JSON field on the current row so the pure adapter can prove conflict detection without a second state store. This field grows with the replay horizon; a production sink should place the identity ledger in a separate table with an explicit retention policy. The replay no-op relies on Kafka's per-key ordering (T4): a key's older event never follows a newer one, so a delete that was ignored for an unseen key cannot later find an older live version to close.

Delivery wording: **at-least-once delivery + idempotent sink = effectively-once**. The claim is limited to the Delta table result. It does not claim end-to-end exactly-once processing.

## Replay proof

The customer stream records each processed Kafka micro-batch as per-partition start and exclusive end offsets. The replay endpoint reads those exact offset ranges again, preserving the original batch boundaries, and submits the records to the same Delta sink. The generated receipt `docs/week8/evidence/m7_scd2_replay.json` contains the ranges, before and after full-row SHA-256 sets, and the unchanged result. The hash covers every stored column, including the internal fingerprint field. Unit regressions in `tests/streaming_cdc/test_scd2.py` and `tests/streaming_cdc/test_scd2_spark_regressions.py` cover a delete for an unseen key followed by an insert and a replay of every recorded boundary, with a negative control against the previous behavior. CI artifacts retain the receipt for the exact workflow run.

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

The [Week 8 exact-head CI run 48259244484](https://github.com/Dat071104/dataforge-commerce-platform/actions/runs/48259244484) passed its Spark parity unit job and all 11 Compose integration tests on commit `de4f226d1f87851d05d21ed5157ec3b8a3e90b8c`. Its `week8-cdc-evidence-bc43e6bac0ef3f4899d0533a323b7677dddf6ef1` artifact contains the receipts below.

| Check | CI result |
|---|---|
| Spark/Delta parity | 16 history rows match the independent expected CSV. |
| T8 SCD2 | The Delta customer history matches all 16 expected rows and the one-open-row interval contract. |
| T9 offset replay | Recorded Kafka offset ranges are replayed; before/after full-row hash sets match across all 16 rows. |
| T10 DLQ | Three invalid records are quarantined, one for each error class; the measured rate exceeds the documented 1% threshold. |
| T11 corrected replay | One corrected record is applied; replaying the same quarantine row again is a no-op. |

The workflow saves `m7_scd2_parity.json`, `m7_scd2_replay.json`, `m7_customer_dlq.json`, and `m7_dlq_replay.json` in the CI artifact. These receipts record the row hashes, offset ranges, DLQ metric, and replay result for this run.
