# Streaming CDC latency and late data

## Scope and limits

These are instrumented lab measurements of one local Compose stack on one VM: one run per setting, no replication, no confidence intervals and no production SLO. The numbers show how this lab pipeline behaved under the stated settings. They do not decompose the latency into Kafka/Connect delivery, Spark planning, the Silver MERGE, competing queries and the harness's own overhead, so no per-stage cause is claimed. Every figure below is taken from a retained receipt under `docs/evidence/m7/` or recomputed offline from those receipts.

## Historical hypothesis (written before the first run, kept unchanged)

The current Week 8 defaults are a 1-second trigger, 1,000 maximum offsets per trigger, and three partitions for CDC topics. The 200 events/s control is below the default offset cap, so the offset sweep uses a 2,000 events/s workload with a batch size near the 1,000-offset control. Raising `maxOffsetsPerTrigger` to 5,000 may reduce consumer lag if the default cap binds, although larger batches may increase p95/p99. Raising the trigger interval to 3 seconds may reduce scheduling overhead but is expected to increase commit-to-visible latency. Raising the order topic from three to six partitions may reduce Kafka backlog when source partitions limit parallelism; Spark runs with `local[2]`, so additional partitions may not help if Delta MERGE or CPU is the bottleneck.

The offset sweep changes only the offset cap between 1,000 and 5,000 at 2,000 events/s. The trigger and partition sweeps each change one variable at a time against the 200 events/s, 1-second, 1,000-offset, three-partition control. The selected setting is the one with the lowest p95 latency among settings whose consumer lag remains bounded; ties use p99, then p50. A 50/200/1,000 events/s rate sweep then checks that selection. The runner accepts compact `1s` and `3s` tokens and expands them to Spark interval syntax. The rates and sweeps in this paragraph were adjusted after the 200 events/s control failed to drain; see [Measurement plan as executed](#measurement-plan-as-executed).

## Method

The harness inserts synthetic orders into the isolated Week 8 PostgreSQL source at a paced target rate. Debezium `source.ts_ms` is carried as `source_ts_ms` into the Silver Delta table. After each successful Silver MERGE, the harness records that batch's Delta transaction-history timestamp as `visible_at_ms`. Per-event latency is `visible_at_ms - source_commit_ts_ms`. The timestamp sampling resolution is one millisecond; all rows in one Spark micro-batch share the Delta commit timestamp.

Each run has a one-minute warm-up and a five-minute measurement window. It records the actual number of rows committed, the source commit-to-Delta p50/p95/p99 (nearest-rank), and per-partition Kafka end-offset minus Spark-processed-offset samples. The receipt also records the exact stream settings and topic partition count. Each workload uses unique synthetic keys and an isolated prefix; it does not modify retained data. The instrumentation adds work to each micro-batch (an extra collect of the batch and a Delta history lookup); that overhead is part of the measured path and was not measured separately.

### What each number means

| Quantity | Meaning here | Where it is reported |
|---|---|---|
| Source pace | How fast the synthetic source produced events: the count of events whose source commit timestamp falls in the 300-second window divided by 300. It is computed from source timestamps, not from anything the sink did. | `Observed source events/s` column |
| Eventual drain | Whether every inserted row became visible in Silver after the source stopped, within the 300-second post-workload deadline. | The four 50/s runs and the 25/s run drained all rows; the 200/s control did not. |
| Sink throughput | Rows made visible per second by the Silver MERGE. It is not measured as a steady-state rate. The runs show only that the sink drained a finite backlog at 25 and 50 events/s and could not do so at 200 events/s. | Not tabulated. |
| Lag stability | Total Kafka offset lag (broker end offset minus Spark's processed offset) sampled during the run. | `Lag p95 / max` column and the cadence table |

## Results

| Run | Target rate (events/s) | Max offsets | Trigger | Partitions | Observed source events/s | p50 ms | p95 ms | p99 ms | Lag p95 / max |
|---|---:|---:|---|---:|---:|---:|---:|---:|---|
| Control, 200/s ([incomplete receipt](../evidence/m7/m72-control-200-r3-incomplete.json)) | 200 | 1,000 | 1 s | 3 | no complete result | n/a | n/a | n/a | drain timeout |
| Offset sweep, 50/s ([receipt](../evidence/m7/m72-offset-50-r1.json)) | 50 | 5,000 | 1 s | 3 | 50.0 | 33,311 | 47,863 | 52,363 | 3,000 / 3,475 |
| Trigger sweep, 50/s ([receipt](../evidence/m7/m72-trigger-50-r1.json)) | 50 | 1,000 | 3 s | 3 | 50.0 | 112,509 | 128,323 | 131,656 | 6,542 / 6,815 |
| Partition sweep, 50/s ([receipt](../evidence/m7/m72-partition-50-r1.json)) | 50 | 1,000 | 1 s | 6 | 50.0 | 87,238 | 104,486 | 108,986 | 5,211 / 5,511 |
| Feasibility, 50/s ([receipt](../evidence/m7/m72-feasible-50-r1.json)) | 50 | 1,000 | 1 s | 3 | 50.0 | 68,092 | 86,258 | 90,261 | 4,338 / 4,617 |
| Selected settings, 50/s ([receipt](../evidence/m7/m72-offset-50-r1.json)) | 50 | 5,000 | 1 s | 3 | 50.0 | 33,311 | 47,863 | 52,363 | 3,000 / 3,475 |
| Selected settings, 25/s ([receipt](../evidence/m7/m72-selected-25-r1.json)) | 25 | 5,000 | 1 s | 3 | 25.0 | 29,270 | 40,290 | 42,710 | 1,260 / 1,752 |

`Observed source events/s` is the realized source pace (see above). The selected 50/s row is the offset-sweep receipt reused, not a sixth independent run. Raw per-event samples, per-run lag series and each receipt's stream settings are linked from the receipts. The Week 8 CI unit job includes an explicit short smoke for latency/lag helpers, tuning configuration, partition-target validation and the offline cadence helper; CI is not used for primary performance numbers.

![M7.2 p95 latency, Kafka lag, and selected-rate latency chart](streaming_latency.svg)

### Commit cadence: the trigger is not the commit interval

The configured trigger is 1 second in four of the five complete runs and 3 seconds in the fifth, yet the end-to-end latencies are tens of seconds. The retained raw samples explain part of the picture: every row of a micro-batch carries that batch's Delta commit timestamp, so the distinct timestamps among the measured rows are the observed commit times. Recomputed offline for each run's measurement window:

| Run | Configured trigger | Distinct commits | Gap between adjacent commits, min / median / max (s) | Lag p50 / p95 / max |
|---|---|---:|---|---|
| `m72-feasible-50-r1` | 1 s | 17 | 20.229 / 21.359 / 27.839 | 3,231 / 4,338 / 4,617 |
| `m72-offset-50-r1` | 1 s | 12 | 23.270 / 27.506 / 31.611 | 2,050 / 3,000 / 3,475 |
| `m72-trigger-50-r1` | 3 s | 17 | 17.449 / 22.300 / 28.886 | 5,037 / 6,542 / 6,815 |
| `m72-partition-50-r1` | 1 s | 17 | 18.285 / 21.383 / 28.246 | 4,006 / 5,211 / 5,511 |
| `m72-selected-25-r1` | 1 s | 14 | 20.698 / 22.422 / 28.458 | 912 / 1,260 / 1,752 |

The values are stored in [`m72_commit_cadence.json`](../evidence/m7/m72_commit_cadence.json) and reproduce with no cloud access and no new measurement:

```sh
python -m labs.streaming_cdc.latency_cadence --out docs/evidence/m7/m72_commit_cadence.json
```

How to read this:

- A processing-time trigger sets a minimum spacing between micro-batch starts. It does not schedule one commit per interval: when a micro-batch takes longer than the interval, Spark starts the next one as soon as the previous one finishes. Here adjacent commits were 17 to 32 seconds apart in every run, including the 3-second-trigger run, so the commit cadence was not set by the configured interval. The selected 25/s run committed roughly every 22 seconds, not every second.
- Because all rows in a batch become visible at the batch's commit, an event's latency includes the wait for its batch to commit. The 29-second p50 of the selected 25/s run is of the same order as its 22-second median commit gap. That is an observation, not a decomposition.
- The data do not show which stage accounts for the seconds each batch takes (Kafka/Connect delivery, Spark planning, the Silver MERGE, the harness's extra collect and history lookup, or competing queries on `local[2]`). No per-stage attribution is claimed.
- Lag stayed bounded, since every run drained, but it never approached zero: the selected 25/s run's median total lag was 912 offsets. A steady-state sink throughput and a production latency target are therefore not demonstrated.

### Incomplete runs

The 200 events/s control `m72-control-200-r3` did not drain Kafka within the harness's 300-second post-workload deadline. Its partial visibility count and log hashes are recorded in [`m72-control-200-r3-incomplete.json`](../evidence/m7/m72-control-200-r3-incomplete.json). The 28,956 visible rows are diagnostic only; no latency percentiles, achieved rate, or lag summary are reported for this incomplete run.

### Completed comparisons

- **Feasibility, 50 events/s, 1,000 offsets.** All 18,000 rows drained and 15,000 samples fell in the 5-minute window. p95 latency was 86,258 ms and p95 total offset lag was 4,338, a substantial backlog at the baseline settings.
- **Offset cap 5,000.** All 18,000 rows drained. Against the 1,000-offset baseline at the same rate, p95 latency fell from 86,258 to 47,863 ms and p95 lag from 4,338 to 3,000. This was the best completed 50 events/s setting.
- **3-second trigger.** All 18,000 rows drained, but p95 latency rose to 128,323 ms and p95 lag to 6,542, worse than the 1-second baseline.
- **Six partitions.** All 18,000 rows drained; p95 latency was 104,486 ms and p95 lag 5,211, both above the three-partition baseline. Six partitions did not improve this workload on the VM's `local[2]` Spark session.
- **Selected settings at 25 events/s.** All 9,000 rows drained. p95 latency was 40,290 ms and p95 total offset lag 1,260. The selected-setting 50/s result is the offset-sweep receipt: p95 47,863 ms and p95 lag 3,000.

The selected setting is 5,000 offsets, a 1-second trigger and three partitions, by the rule in the hypothesis section. Each comparison is a single run, so differences of this size are indicative rather than established; a replicated study would be needed to claim a ranking.

### Measurement plan as executed

The planned 2,000 events/s offset sweep and 200 events/s trigger/partition sweeps were replaced. The 200 events/s control failed to drain in the allowed window, while 50 events/s completed with substantial backlog. The completed plan therefore ran the offset-cap, trigger and partition comparisons at 50 events/s so each could produce a complete receipt within the VM budget, followed by a 25 events/s run at the selected settings. The planned 1,000 events/s point was not run. The adjustment follows the observed drain and lag results and avoids claiming percentiles for censored events.

## Cost

Final M7 usage was 2 of the 4 approved VMs and about 6.585 of the 12 approved VM-hours. The price-page estimate is **$0.961** for compute, the 50-GiB balanced boot disks and one in-use external IPv4 address per VM, excluding network transfer, taxes, discounts and credits. It is not an invoice reconciliation. The sanitized [cost receipt](../evidence/m7/cost_estimate.json) gives each VM's creation and deletion time with its precision, the dated price-page URLs, the component formulas and the exclusions, and the [cost ledger](../finops/cost_ledger.md#m7-streaming-latency-and-labs-2026-12-10) carries the M7 entry. Raw teardown inventories stay private because they name project resources; the receipt records the verification result (no M7 instance, disk or firewall rule remained).

The approved ceiling was 12 VM-hours across M7.2 and M7.3 with an eight-hour hard TTL per VM and teardown after the receipts were copied. Rates checked on 2026-12-09: the [E2 standard machine table](https://cloud.google.com/products/compute/pricing/general-purpose) lists E2 standard 4 at $0.13402284/hour in Iowa; [balanced persistent disk pricing](https://cloud.google.com/compute/disks-image-pricing) is $0.000136986/GiB-hour; and [in-use external IPv4 pricing](https://cloud.google.com/vpc/network-pricing) is $0.005/hour. The 12-hour ceiling forecast is $1.7505.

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

The measured VM used E2 standard-4 (4 vCPU, 16 GiB RAM) and Debian 12. Docker Engine was 29.10.1 with Compose 5.8.1; the stack used Kafka 7.9.11 and Spark 3.5.9 with Delta 3.3.3. Week 8 Compose was capped at 5,376 MiB; the streaming Spark session used `local[2]` with a 1-GiB driver. The first M7 VM created on 2026-12-09 was deleted idle before code transfer and produced no measurements. The final VM was deleted after M7.3 receipts returned; the compute/disk/IP estimate above excludes transfer, tax, discounts, and credits.
