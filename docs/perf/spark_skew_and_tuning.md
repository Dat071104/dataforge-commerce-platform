# Spark skew and tuning

## Question and hypotheses

How do AQE skew handling, manual salting, and broadcast affect a skewed `order_items` to `product` join, and which tuning choices reduce the measured tail on this workload?

The commerce generator already creates a Zipf-like product distribution. I expected AQE skew splitting and salting to reduce the longest task. Broadcast could lower join shuffle because `product` is small, though the earlier Week 6 benchmark found broadcast 19.8% slower by median. One explanation worth testing was that a 1 GiB driver heap increased GC and heap pressure during a high-cardinality aggregate.

## Method and environment

The run used `large-seed42`, with manifest SHA256 `3912c87f93595bd775eaa6728260962ef375e898c59c08441a7962f451074ae1`. The measured input had 20,222,836 physical `order_items` rows and 5,000 products. The top product had 3,201,953 rows (15.8334%); the top ten products held 42.4177%; max/median product frequency was 5,454.78x. Since the natural top-key share exceeded the 5% threshold, the run left the data unchanged and applied no Zipf remap.

Each strategy used the same staged Parquet inputs, one discarded warm-up, and five timed runs. Strategy order rotated across repetitions. Aggregate outputs matched (`parity=PASS`). The W6 hypothesis test used a 2x2 matrix of driver heap (1 GiB / 4 GiB) and join (shuffle / broadcast), also with one warm-up and five timed runs per cell. The timed action consumes the percentile outputs, and the final executed plans verify `ObjectHashAggregate` with `percentile_approx` for both joins under the same AQE-on settings.

All 65 revised timed runs and 13 warm-ups recorded `failed_tasks=0` and no cancelled jobs. These measurements remain unchanged. Future runs record failed attempts, reasons, retries and timing eligibility separately from log completeness (`CAPTURED`). A timed run with any non-exempt failed attempt is rejected even if a retry succeeds; no repetitions are silently dropped. Only `TaskKilled` ends in an accepted cancelled stage, or explicitly speculative duplicates with a successful copy of the same partition, are exempt and disclosed. Every referenced SQL execution must have an end event. Successful retry/speculative work remains in successful resource totals; failed-attempt resource usage is not included there, while elapsed time includes all work.

Skew, cache and W6 cells were rerun in a second measurement batch after regenerating and verifying the same canonical dataset. The original shuffle sweep, file sizing and Delta results below remain from the first batch; `measurement_batches` in the receipt preserves their separate runtime and timestamps. The original sweep used a fixed partition order, a remaining order-effect limitation; the runner now rotates future sweeps.

The cache/no-cache, shuffle sweep, and paired Parquet/Delta read probes also used one warm-up and five timed repetitions. Each Parquet layout write and the Delta `OPTIMIZE` action ran once; those write durations are point observations, while the following scan/query timings have n=5 spreads.

The run used Spark 3.5.9, Delta 3.3.3, Java 17, `local[4]`, a 4 GiB driver, 96 shuffle partitions, and a Docker limit of 4 CPUs and 16 GiB on an `n2-standard-8` VM. The AQE skew run used a 16 MiB skew threshold, 8 MiB advisory partition size, and skew factor 2.0. The [machine-readable receipt](../evidence/m6/spark_depth_receipt.json) records every run, plan, and event-log metric. The [capture metadata](../evidence/m6/spark_ui_capture_metadata.json) ties the skew-task screenshot to its measured job group and stage.

The [assembly and provenance note](../evidence/m6/receipt_provenance.md) preserves both raw manifest hashes and application IDs, explains canonical recomputation, and gives offline receipt-assembly commands. Skew `unexecuted_plan_excerpt` is the unordered frame's unexecuted plan; AQE may show `isFinalPlan=false` there. Skew plan claims use the captured `event_log_final_plan`. W6's executed summary plans retain their separate final-plan verification.

## Skew join results

Elapsed time surrounds result collection. Byte and task values are medians across five timed runs. The nearest-rank p95 is the sample maximum; range is max minus min. Join-stage task ratios use successful task ends from a completed, non-superseded stage. Selection is a heuristic: the largest shuffle-read stage for sort-merge joins and the largest input-record stage for broadcast joins. It is recorded per run, rather than a proven SQL-operator-to-stage mapping. The whole-job ratio includes other stages and is a secondary measure.

| Strategy | AQE | Median (s) | p95 (s) | Range (s) | Shuffle read (B) | Shuffle write (B) | Spill memory / disk (B) | Join-stage tasks | Join task median / max (ms) | Join-stage max/median | Whole-job max/median |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Default | off | 12.760 | 13.565 | 1.096 | 180,627,274 | 180,157,418 | 0 / 0 | 96 | 215.5 / 5,337.0 | 24.77x | 522.40x |
| AQE skew join | on | 11.755 | 12.339 | 0.633 | 180,025,435 | 179,854,994 | 0 / 0 | 28 | 1,271.0 / 2,657.0 | 2.10x | 2.10x |
| Manual salting, factor 16 | off | 15.154 | 15.511 | 0.633 | 277,833,113 | 277,197,090 | 0 / 0 | 96 | 397.5 / 1,135.0 | 2.84x | 306.91x |
| Broadcast | on | 7.446 | 7.862 | 0.588 | 60,351 | 33,421 | 0 / 0 | 4 | 7,225.0 / 7,262.0 | 1.01x | 2.02x |
| Broadcast | off | 7.887 | 8.091 | 0.307 | 60,351 | 33,421 | 0 / 0 | 4 | 7,134.0 / 7,231.0 | 1.01x | 1032.14x |

The default and salted plans use `SortMergeJoin`; AQE uses skew splitting and coalescing; both broadcast rows use `BroadcastHashJoin` and `BroadcastExchange`. Compare broadcast with AQE off against the default to isolate the explicit join strategy, and broadcast with AQE on against the AQE row. Salting replicates product keys 16 times, adding shuffle and materialization work. These measurements apply to this small dimension and four local Spark threads.

## W6 broadcast hypothesis test

The earlier [Week 6 benchmark](../cloud/week6/benchmark.md) used NYC Taxi data in a 6 GiB container and observed broadcast 19.8% slower by median. This probe uses commerce data and a high-cardinality percentile aggregate in a 16 GiB container. It tests a proposed mechanism; it does not reproduce the original benchmark.

Both joins use exactly the same AQE-on settings (`shuffle_aqe` and `broadcast` in the receipt). Join order rotates within each heap, with the opposite starting order at 4 GiB; heap sessions run 1 GiB then 4 GiB in fresh JVMs. The timed action collects the summary that consumes both percentile outputs and the cogs checksum. Every timed run records the post-action `queryExecution.executedPlan` with `isFinalPlan=true`, `ObjectHashAggregate`, `percentile_approx`, and the requested join; event-log plans and task metrics are also retained.

| Driver heap | Join | Median (s) | p95 (s) | Range (s) | Shuffle read (B) | Spill memory / disk (B) | JVM GC (ms) | Summed executor run time (ms) |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| 1 GiB | Shuffle | 31.263 | 32.480 | 1.340 | 289,887,971 | 4,660,903,312 / 367,571,738 | 1,941 | 103,342 |
| 1 GiB | Broadcast | 28.428 | 28.766 | 1.121 | 168,222,696 | 3,792,160,640 / 435,957,663 | 1,601 | 111,387 |
| 4 GiB | Shuffle | 26.276 | 26.645 | 0.606 | 289,887,971 | 4,329,240,880 / 227,603,304 | 697 | 83,092 |
| 4 GiB | Broadcast | 24.094 | 24.160 | 0.730 | 168,222,696 | 1,879,309,440 / 129,273,781 | 664 | 93,887 |

Broadcast was faster at both heap sizes. This controlled probe does not support the proposed low-heap mechanism as an explanation of the earlier broadcast slowdown. The original Week 6 regression remains unexplained: dataset, aggregation shape, container limit, JVM warm-up and filesystem cache differ. GC is a sum over task metrics, not a direct peak-heap measurement.

## Tuning results

### Cache versus no cache

The broad-frame variant runs three downstream aggregations, caching columns that some queries do not need. The second variant caches only `category` and `quantity` and collects `groupBy(category).sum(quantity)` ten times. Timings include cache materialization and all reuses; cached frames are unpersisted between runs. Mode order alternates, and the narrow variant checks identical output checksums across modes and repetitions. The broad variant retains the original count-based query shape, so Catalyst can prune unused aggregate values there.

| Variant | Mode | Median (s) | p95 (s) | Range (s) | Median storage memory (B) | Median storage disk (B) |
|---|---|---:|---:|---:|---:|---:|
| Broad frame, 3 queries | No cache | 5.687 | 5.885 | 0.414 | n/a | n/a |
| Broad frame, 3 queries | Cached | 14.180 | 14.217 | 0.453 | 924,392,416 | 0 |
| Two columns, 10 reuses | No cache | 20.643 | 21.143 | 1.086 | n/a | n/a |
| Two columns, 10 reuses | Cached | 10.897 | 11.078 | 0.510 | 60,872,416 | 0 |

The column-pruned cache amortized its fill cost over ten reuses in this run. Cache choice depends on the actual columns, repeated work and available storage memory.

### Shuffle-partition sweep

AQE was disabled to isolate `spark.sql.shuffle.partitions`. No memory or disk spill was recorded in any sweep cell.

| Partitions | Median (s) | p95 (s) | Range (s) | Successful tasks | Whole-job max/median task ratio |
|---:|---:|---:|---:|---:|---:|
| 8 | 12.859 | 12.955 | 0.144 | 37 | 1,250.50x |
| 32 | 10.274 | 10.885 | 0.885 | 133 | 748.71x |
| 96 | 10.371 | 10.477 | 0.158 | 333 | 644.29x |
| 200 | 11.547 | 11.574 | 0.167 | 645 | 741.83x |
| 400 | 15.335 | 15.528 | 0.733 | 1,245 | 929.83x |

Thirty-two partitions minimized the median; 96 had the lowest p95. Eight partitions concentrated work, while 400 added task overhead without improving elapsed time. The difference between 32 and 96 was small, so retain the setting that best fits the workload's tail and concurrency needs.

### File sizing

The small-file layout used 400 output partitions. The second layout targeted 128 MiB and coalesced to three partitions. It did not produce uniform 128 MiB files: its median file was 85,909,466 bytes and its largest was 171,794,252 bytes.

| Layout | Files | Total bytes | Min / median / max file (B) | Write (s) | Read median / p95 / range (s) |
|---|---:|---:|---:|---:|---:|
| Small-file baseline | 400 | 374,417,161 | 934,251 / 936,067 / 937,188 | 18.504 | 0.283 / 0.343 / 0.076 |
| 128 MiB target | 3 | 343,607,536 | 85,903,818 / 85,909,466 / 171,794,252 | 9.437 | 0.128 / 0.146 / 0.019 |

The three-file layout read faster in this run, but its uneven sizes show why the partition count should be checked against actual compressed output instead of treated as a guarantee of target file size.

### Delta OPTIMIZE and ZORDER

The lab wrote 200 small Delta files, then ran `OPTIMIZE ZORDER BY (product_id)` with a 32 MiB maximum output-file size. The selective query returned 555 rows in every timed run before and after. Event-log input metrics show the after query read fewer bytes and records.

| State | Files | Table bytes | Average file bytes | Query median / p95 / range (s) | Query input bytes / records |
|---|---:|---:|---:|---:|---:|
| Before OPTIMIZE | 200 | 360,769,089 | 1,803,845 | 0.898 / 0.908 / 0.195 | 65,887,673 / 19,009,637 |
| After OPTIMIZE + ZORDER | 10 | 339,956,563 | 33,995,656 | 0.355 / 0.370 / 0.041 | 3,978,016 / 2,133,106 |

The OPTIMIZE action took 26.812 seconds, removed 200 files, and added 10. On this small table, compaction and ordering improved this selective read. The 32 MiB file-size cap was chosen to retain multiple files for a data-skipping demonstration; it is not a general production file-size recommendation.

## Interpretation and limits

The strategy table separates AQE settings and join-stage ratios from whole-job ratios. The broadcast AQE-off pair changes only the explicit join strategy, while the cache variants expose both materialization cost and reuse. The historical sweep favored 32 to 96 partitions on this workload; larger counts added task overhead. File sizing and Delta compaction improved their measured reads, with the layout and workload limitations described above.

These are single-node measurements over synthetic data, not cluster-scale throughput claims. Five observations give a p95 equal to the maximum and do not establish a confidence interval. Join-stage selection is a documented heuristic; consult individual stage IDs and task ends. Fixed heap order and the historical sweep order leave cache/JIT effects possible. An independent benchmark verifier remains assigned to the orchestrator; this report is not that independent verification.

The [receipt](../evidence/m6/spark_depth_receipt.json) includes every timing, runtime, final plan and event metric. The refreshed real History Server captures show [jobs](spark_ui/jobs_REAL.png), [stages](spark_ui/stages_REAL.png), the [default SQL plan](spark_ui/sql_plan_REAL.png), the [AQE SQL plan](spark_ui/sql_plan_aqe_REAL.png), [executors](spark_ui/executors_REAL.png) and the measured [skew stage](spark_ui/skewed_task_REAL.png). Capture metadata selects SQL IDs from the measured job groups. Address and host columns are masked in the relevant images.

## Reproduce

From the repository root on a Linux host with the pinned `dataforge-week6-spark:3.5.9` image, the dataset, and the Delta Ivy cache available:

```bash
python scripts/m2_generate_profile.py --profile large --seed 42 \
  --out .local/m2/data/large-seed42
# Verify canonical manifest SHA256 and each input file before staging.
export SPARK_IVY_CACHE="${SPARK_IVY_CACHE:-$HOME/.ivy2}"
docker run --rm \
  --cpus=4 --memory=16g -u 10001:10001 \
  -e HOME=/home/spark -e DATAFORGE_SPARK_LOG_LEVEL=WARN \
  -e DATAFORGE_DOCKER_CPU_LIMIT=4 -e DATAFORGE_DOCKER_MEMORY_LIMIT=16g \
  -e DATAFORGE_MACHINE_TYPE=n2-standard-8 \
  -v "$PWD:/workspace" -v "$SPARK_IVY_CACHE:/home/spark/.ivy2" \
  -w /workspace dataforge-week6-spark:3.5.9 \
  -m labs.spark_depth.run_all \
  --data-dir /workspace/.local/m2/data/large-seed42 \
  --output-dir /workspace/labs/spark_depth/out \
  --master 'local[4]' --driver-memory 4g \
  --warmups 1 --repetitions 5 --shuffle-partitions 96 --salt-factor 16
```

To rerun only the revised skew, both cache variants and W6 cells, use the same Docker command with `-m labs.spark_depth.run_fix1_cells` instead of `run_all`. Set `DATAFORGE_DOCKER_CPU_LIMIT=4`, `DATAFORGE_DOCKER_MEMORY_LIMIT=16g` and `DATAFORGE_MACHINE_TYPE=n2-standard-8` in the container to record the limits and machine shape in the receipt. Inputs are hash-verified and staged Parquet is rebuilt. The container fixture gate is `python -m pytest -q labs/spark_depth/tests`, run in a fresh container before generation/measurement.
