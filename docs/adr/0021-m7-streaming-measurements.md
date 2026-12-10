# ADR 0021: Streaming latency and watermark measurements

**Status:** Accepted

**Date:** 2026-12-09

## Context

M7.2 needs repeatable measurements of CDC commit-to-Delta visibility, consumer lag, and late-event handling. The Week 8 pipeline already receives Debezium source commit timestamps and stores Kafka progress, but Silver dropped the source timestamp before writing to Delta.

## Decision

Preserve Debezium `source.ts_ms` as `source_ts_ms` in the Silver Delta table. After a successful Silver MERGE, use that table's Delta transaction-history timestamp as the batch visibility timestamp. The latency receipt path is enabled only by explicit environment variables, and the measurement harness records per-partition Kafka end offsets alongside Spark's processed end offsets.

Use a deterministic late-event fixture with one event-time anchor and events aged one, five, and twenty minutes. Run it with separate checkpoints for 0-, 2-, 10-, and 30-minute watermarks. Report the rows accepted by the streaming sink and Spark's `numRowsDroppedByWatermark` metric for each case.

The offset-cap sweep compares 1,000 and 5,000 offsets at 2,000 events/s because the 200 events/s control is below the default 1,000-offset limit. The trigger and partition sweeps change one variable at a time against the three-partition, 1-second, 1,000-offset 200 events/s control. Test six partitions last because Kafka partitions can be increased but not decreased in place. Use the selected configuration for the 50, 200, and 1,000 events/s rate sweep.

## Consequences

- Commit-to-visible latency uses the Debezium source commit time and the Delta table commit time, rather than producer time or HTTP polling time.
- The receipt hook adds timestamp collection after each matching Delta batch; its presence and poll interval are recorded with the result.
- Measurements use unique synthetic order keys in the isolated Week 8 lab. No retained tables are modified.
- Kafka partition settings are not reset after the six-partition comparison; the M7.3 lab records the resulting partition count.
- No end-to-end latency, throughput, or watermark result is valid until its receipt exists.
