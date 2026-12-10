# Streaming CDC latency and late data

## Measurement hypothesis (written before the first run)

The current Week 8 defaults are a 1-second trigger, 1,000 maximum offsets per trigger, and three partitions for CDC topics. The 200 events/s control is below the default offset cap, so the offset sweep uses a 2,000 events/s workload with a batch size near the 1,000-offset control. Raising `maxOffsetsPerTrigger` to 5,000 may reduce consumer lag if the default cap binds, although larger batches may increase p95/p99. Raising the trigger interval to 3 seconds may reduce scheduling overhead but is expected to increase commit-to-visible latency. Raising the order topic from three to six partitions may reduce Kafka backlog when source partitions limit parallelism; Spark runs with `local[2]`, so additional partitions may not help if Delta MERGE or CPU is the bottleneck.

The offset sweep changes only the offset cap between 1,000 and 5,000 at 2,000 events/s. The trigger and partition sweeps each change one variable at a time against the 200 events/s, 1-second, 1,000-offset, three-partition control. The selected setting is the one with the lowest p95 latency among settings whose consumer lag remains bounded; ties use p99, then p50. A 50/200/1,000 events/s rate sweep then checks that selection. The runner accepts compact `1s` and `3s` tokens and expands them to Spark interval syntax. Results below will be populated only from saved receipts.

## Method

The harness inserts synthetic orders into the isolated Week 8 PostgreSQL source at a paced target rate. Debezium `source.ts_ms` is carried as `source_ts_ms` into the Silver Delta table. After each successful Silver MERGE, the harness records that batch's Delta transaction-history timestamp as `visible_at_ms`. Per-event latency is `visible_at_ms - source_commit_ts_ms`. The timestamp sampling resolution is one millisecond; all rows in one Spark micro-batch share the Delta commit timestamp.

Each run has a one-minute warm-up and a five-minute measurement window. It records the actual number of rows committed, the source commit-to-Delta p50/p95/p99 (nearest-rank), and per-partition Kafka end-offset minus Spark-processed-offset samples. The receipt also records the exact stream settings and topic partition count. Each workload uses unique synthetic keys and an isolated prefix; it does not modify retained data.

| Run | Target rate (events/s) | Max offsets | Trigger | Partitions | Actual rows/s | p50 ms | p95 ms | p99 ms | Lag p95 / max |
|---|---:|---:|---|---:|---:|---:|---:|---:|---|
| Control, 200/s ([incomplete receipt](../evidence/m7/m72-control-200-r3-incomplete.json)) | 200 | 1,000 | 1 s | 3 | no complete result | n/a | n/a | n/a | drain timeout |
| Offset sweep, 50/s ([receipt](../evidence/m7/m72-offset-50-r1.json)) | 50 | 5,000 | 1 s | 3 | 50.0 | 33,311 | 47,863 | 52,363 | 3,000 / 3,475 |
| Trigger sweep, 50/s ([receipt](../evidence/m7/m72-trigger-50-r1.json)) | 50 | 1,000 | 3 s | 3 | 50.0 | 112,509 | 128,323 | 131,656 | 6,542 / 6,815 |
| Partition sweep, 50/s ([receipt](../evidence/m7/m72-partition-50-r1.json)) | 50 | 1,000 | 1 s | 6 | 50.0 | 87,238 | 104,486 | 108,986 | 5,211 / 5,511 |
| Feasibility, 50/s ([receipt](../evidence/m7/m72-feasible-50-r1.json)) | 50 | 1,000 | 1 s | 3 | 50.0 | 68,092 | 86,258 | 90,261 | 4,338 / 4,617 |
| Selected settings, 50/s ([receipt](../evidence/m7/m72-offset-50-r1.json)) | 50 | 5,000 | 1 s | 3 | 50.0 | 33,311 | 47,863 | 52,363 | 3,000 / 3,475 |
| Selected settings, 25/s ([receipt](../evidence/m7/m72-selected-25-r1.json)) | 25 | 5,000 | 1 s | 3 | 25.0 | 29,270 | 40,290 | 42,710 | 1,260 / 1,752 |

The exact source rates, realized event counts, actual partition count, and measurements will be linked to JSON receipts in `docs/evidence/m7/`. The Week 8 CI unit job includes an explicit short smoke for latency/lag helpers, tuning configuration, and partition-target validation; CI is not used for primary performance numbers.

![M7.2 p95 latency, Kafka lag, and selected-rate latency chart](streaming_latency.svg)

### Incomplete runs

The 200 events/s control `m72-control-200-r3` did not drain Kafka within the harness's 300-second post-workload deadline. Its partial visibility count and log hashes are recorded in [`m72-control-200-r3-incomplete.json`](../evidence/m7/m72-control-200-r3-incomplete.json). The 28,956 visible rows are diagnostic only; no latency percentiles, achieved rate, or lag summary are reported for this incomplete run.

The 50 events/s feasibility run drained all 18,000 rows and recorded 15,000 samples in its 5-minute measurement window. Its p95 latency was 86,258 ms and p95 total offset lag was 4,338. Those values show substantial backlog at the baseline settings and will guide the one-variable sweeps.

The 5,000-offset run also drained all 18,000 rows. Against the 1,000-offset baseline at the same 50 events/s, p95 latency fell from 86,258 to 47,863 ms and p95 total offset lag fell from 4,338 to 3,000. This is the best completed setting so far; trigger and partition comparisons remain pending.

The 3-second trigger run drained all 18,000 rows, but p95 latency rose to 128,323 ms and p95 total offset lag rose to 6,542. The longer interval performed worse than the 1-second baseline at 50 events/s; the 5,000-offset, 1-second setting remains the best completed candidate.

The six-partition run drained all 18,000 rows. At 1,000 offsets and a 1-second trigger, p95 latency was 104,486 ms and p95 lag was 5,211, both above the three-partition feasibility baseline. Six partitions did not improve this workload on the VM's `local[2]` Spark session. The 5,000-offset, 1-second, three-partition setting remains the best candidate.

At the selected settings, the 25 events/s run drained all 9,000 rows. Its p95 latency was 40,290 ms and p95 total offset lag was 1,260. The 50 events/s selected-setting run is the same complete receipt as the 5,000-offset sweep: p95 47,863 ms and p95 lag 3,000.

### Measurement plan adjustment

The planned 2,000 events/s offset sweep and 200 events/s trigger/partition sweeps are paused. The 200 events/s control failed to drain in the allowed window, while 50 events/s completed with substantial backlog. The offset-cap, trigger, and partition comparisons will use 50 events/s so each can produce a complete receipt within the VM budget. The final rate comparison will use 25 and 50 events/s at the selected settings. This adjustment follows the observed drain and lag results and avoids claiming percentiles for censored events.

## Cost plan

The approved M7 ceiling is 12 VM-hours total across M7.2 and M7.3, with an eight-hour hard TTL per VM and teardown after receipts are copied. Rates checked on 2026-12-09: the [E2 standard machine table](https://cloud.google.com/products/compute/pricing/general-purpose) lists E2 standard 4 at $0.13402284/hour in Iowa; [balanced persistent disk pricing](https://cloud.google.com/compute/disks-image-pricing) is $0.000136986/GiB-hour; and [in-use external IPv4 pricing](https://cloud.google.com/vpc/network-pricing) is $0.005/hour. A conservative 12-hour ceiling forecast is $1.7505 for 12 hours of compute, a 50-GiB balanced boot disk, and one in-use IPv4 address. This excludes network transfer, taxes, discounts, and credits; the final combined M7 estimate will be updated after teardown.

### Cost recorded at M7.2 readiness

At teardown on 2026-12-10 16:50:19 ICT, the current VM had run for 6.455 hours. Including the prior idle VM's approximately 0.13 hours, cumulative M7 use was approximately 6.585 VM-hours and the price-page estimate was $0.961 (compute, 50-GiB balanced disk, and one in-use IPv4). The VM and its auto-delete boot disk, plus both approved firewall rules, were deleted. Teardown verification is recorded in `codex/runs/M7.3/teardown_20261210.txt`; the project SSH-key hash remained on the expected `88a2ffe3` prefix. The total remains within the 12 VM-hour and four-VM ceilings.

## Late-data watermark sweep

The deterministic fixture first advances event time with an anchor, then submits unique events aged one, five, and twenty minutes. The 0/2/10/30-minute sweep recorded accepted rows, `numRowsDroppedByWatermark`, and Spark progress for each setting in [`m72_late_data_sweep.json`](../evidence/m7/m72_late_data_sweep.json).

| Watermark | Input rows | Kept | Dropped | Spark `numRowsDroppedByWatermark` |
|---|---:|---:|---:|---:|
| 0 minutes | 4 | 1 | 3 | 3 |
| 2 minutes | 4 | 2 | 2 | 2 |
| 10 minutes | 4 | 3 | 1 | 1 |
| 30 minutes | 4 | 4 | 0 | 0 |

The two rows dropped by Week 8 T5 are specific to that existing fixture and are not a general drop rate.

## Results and hardware

Among the complete 50 events/s comparisons, 5,000 max offsets, a 1-second trigger, and three partitions had the lowest p95 latency. The 25/s and 50/s selected-setting runs both drained and recorded their p50/p95/p99 and lag summaries. The 200/s control exceeded the 300-second drain deadline and has no complete percentiles.

The measured VM used E2 standard-4 (4 vCPU, 16 GiB RAM) and Debian 12. Docker Engine was 29.10.1 with Compose 5.8.1; the stack used Kafka 7.9.11 and Spark 3.5.9 with Delta 3.3.3. Week 8 Compose was capped at 5,376 MiB; the streaming Spark session used `local[2]` with a 1-GiB driver. The first M7 VM created on 2026-12-09 was deleted idle before code transfer and produced no measurements. The final VM was deleted after M7.3 receipts returned; the approximate compute/disk/IP estimate above excludes transfer, tax, discounts, and credits.
