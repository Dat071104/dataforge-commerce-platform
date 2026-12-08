# Spark skew and tuning

## Question and hypotheses

How do AQE skew handling, manual salting, and broadcast affect a skewed `order_items` to `product` join, and which tuning choices reduce the measured tail on this workload?

The commerce generator already creates a Zipf-like product distribution. I expected AQE skew splitting and salting to reduce the longest task. Broadcast could lower join shuffle because `product` is small, though the earlier Week 6 benchmark found broadcast 19.8% slower by median. One explanation worth testing was that a 1 GiB driver heap increased GC and heap pressure during a high-cardinality aggregate.

## Method and environment

The run used `large-seed42`, with manifest SHA256 `3912c87f93595bd775eaa6728260962ef375e898c59c08441a7962f451074ae1`. The measured input had 20,222,836 physical `order_items` rows and 5,000 products. The top product had 3,201,953 rows (15.8334%); the top ten products held 42.4177%; max/median product frequency was 5,454.78x. Since the natural top-key share exceeded the 5% threshold, the run left the data unchanged and applied no Zipf remap.

Each strategy used the same staged Parquet inputs, one discarded warm-up, and five timed runs. Strategy order rotated across repetitions. Aggregate outputs matched (`parity=PASS`). The W6 hypothesis test used a 2x2 matrix of driver heap (1 GiB / 4 GiB) and join (shuffle / broadcast), also with one warm-up and five timed runs per cell. It kept a high-cardinality `ObjectHashAggregate` using `percentile_approx` in both plans.

The cache/no-cache, shuffle sweep, and paired Parquet/Delta read probes also used one warm-up and five timed repetitions. Each Parquet layout write and the Delta `OPTIMIZE` action ran once; those write durations are point observations, while the following scan/query timings have n=5 spreads.

The run used Spark 3.5.9, Delta 3.3.3, Java 17, `local[4]`, a 4 GiB driver, 96 shuffle partitions, and a Docker limit of 4 CPUs and 16 GiB on an `n2-standard-8` VM. The AQE skew run used a 16 MiB skew threshold, 8 MiB advisory partition size, and skew factor 2.0. The [machine-readable receipt](../evidence/m6/spark_depth_receipt.json) records every run, plan, and event-log metric. The [capture metadata](../evidence/m6/spark_ui_capture_metadata.json) ties the skew-task screenshot to its measured job group and stage.

## Skew join results

Elapsed time is the wall time around the result collection. Shuffle and spill values are median bytes per timed run; task count and task-time values are medians across the five runs. The task-time values and ratio aggregate successful task events across the whole job group, so they include multiple stages. The skew-task screenshot provides a stage-specific view for the default run. With five observations, the reported nearest-rank p95 is the sample maximum; range is max minus min.

| Strategy | Median (s) | p95 (s) | Range (s) | Shuffle read (B) | Shuffle write (B) | Spill memory / disk (B) | Tasks | Task median / max (ms) | Median max/median task ratio |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Default, AQE off | 10.678 | 11.053 | 0.726 | 180,627,274 | 180,157,418 | 0 / 0 | 333 | 8 / 4,522 | 566.88x |
| AQE skew join | 9.886 | 10.004 | 0.209 | 180,025,435 | 179,854,994 | 0 / 0 | 36 | 1,085 / 2,236 | 2.06x |
| Manual salting, factor 16 | 12.082 | 12.721 | 0.997 | 277,833,113 | 277,197,090 | 0 / 0 | 333 | 7 / 2,636 | 366.57x |
| Broadcast | 6.650 | 7.082 | 0.649 | 60,351 | 33,421 | 0 / 0 | 8 | 3,144.5 / 6,499 | 2.07x |

The plans show `SortMergeJoin` for the default path, `SortMergeJoin(skew=true)` plus `AQEShuffleRead` for AQE, a salted `SortMergeJoin` for manual salting, and `BroadcastHashJoin` plus `BroadcastExchange` for broadcast. The final aggregation still exchanges grouped results in the broadcast plan. Salting reduced the task-time ratio relative to default but replicated product keys 16 times and had the highest shuffle volume and elapsed time. AQE coalesced work into fewer, more balanced tasks and modestly improved elapsed time. Broadcast was fastest here and nearly eliminated join shuffle; that is specific to this small dimension and single-node setup.

## W6 broadcast hypothesis test

The previous [Week 6 benchmark](../cloud/week6/benchmark.md) used NYC Taxi data in a 6 GiB container and observed broadcast 19.8% slower by median. This controlled probe used commerce data and the high-cardinality aggregate from the hypothesis; it is a mechanism test, not an exact reproduction of that benchmark.

| Driver heap | Join | Median (s) | p95 (s) | Range (s) | Shuffle read (B) | Spill memory / disk (B) | JVM GC (ms) | Summed executor run time (ms) |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| 1 GiB | Shuffle | 7.579 | 7.775 | 0.726 | 246,838,093 | 314,571,728 / 47,579,268 | 402 | 28,492 |
| 1 GiB | Broadcast | 5.970 | 6.684 | 1.121 | 55,728,840 | 475,570,436 / 46,368,808 | 356 | 22,352 |
| 4 GiB | Shuffle | 7.380 | 7.857 | 0.995 | 246,838,093 | 0 / 0 | 388 | 27,847 |
| 4 GiB | Broadcast | 4.431 | 5.304 | 1.098 | 63,431,175 | 0 / 0 | 190 | 16,894 |

The plans confirm `SortMergeJoin` for shuffle and `BroadcastHashJoin` with a `BroadcastExchange` for broadcast; both retain the `ObjectHashAggregate`. Broadcast was faster at both heap sizes and had lower GC time in both cells. At 1 GiB it spilled more memory than shuffle, but that did not produce a slower median. This test does not support low driver heap as the cause of the earlier Week 6 slowdown. The original regression remains unexplained; the NYC Taxi aggregation, data shape, and tighter 6 GiB container remain material differences.

## Tuning results

### Cache versus no cache

Both modes ran three downstream aggregations against the same joined frame. The cached case includes materializing that broad frame and used a median 924,392,416 bytes of storage memory with no storage spill to disk.

| Mode | Median (s) | p95 (s) | Range (s) | Median storage memory (B) | Median storage disk (B) |
|---|---:|---:|---:|---:|---:|
| No cache | 4.405 | 4.557 | 0.659 | n/a | n/a |
| Cached | 10.302 | 10.612 | 0.474 | 924,392,416 | 0 |

Caching hurt this measured workload: the cached path paid to materialize all selected columns, while the uncached queries could project only what each aggregation used. Cache only when repeated downstream work amortizes the materialization and memory cost.

### Shuffle-partition sweep

AQE was disabled to isolate `spark.sql.shuffle.partitions`. No memory or disk spill was recorded in any sweep cell.

| Partitions | Median (s) | p95 (s) | Range (s) | Successful tasks | Median max/median task ratio |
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

For this workload, broadcast gave the lowest elapsed time and shuffle volume, while AQE gave the most balanced task distribution among the sort-merge options. Salting added shuffle overhead and was not beneficial at factor 16. The cache test was slower because the workload's projections made uncached reads cheaper. Thirty-two to 96 shuffle partitions were the useful range in this run; larger counts did not help.

These are single-node results from four local Spark threads over synthetic data, not cluster-scale throughput claims. The result is sensitive to driver memory, container limits, input shape, and local filesystem cache. The group-level task ratio aggregates tasks across stages; use the stage-specific [skew-task capture](spark_ui/skewed_task_REAL.png) for the worst stage in the default timed run. The p95 uses five observations and equals the sample maximum. All exact run timings, shuffle, spill, and task metrics are in the [receipt](../evidence/m6/spark_depth_receipt.json).

The History Server captures show [jobs](spark_ui/jobs_REAL.png), [stages](spark_ui/stages_REAL.png), the [default SQL plan](spark_ui/sql_plan_REAL.png), the [AQE SQL plan](spark_ui/sql_plan_aqe_REAL.png), and [executors](spark_ui/executors_REAL.png). Address and host values are masked in the two relevant screenshots; the remaining UI content is captured from the real History Server.

## Reproduce

From the repository root on a Linux host with the pinned `dataforge-week6-spark:3.5.9` image, the dataset, and the Delta Ivy cache available:

```bash
export SPARK_IVY_CACHE="${SPARK_IVY_CACHE:-$HOME/.ivy2}"
docker run --rm \
  --cpus=4 --memory=16g -u 10001:10001 \
  -e HOME=/tmp/sparkhome -e DATAFORGE_SPARK_LOG_LEVEL=WARN \
  -v "$PWD:/workspace" -v "$SPARK_IVY_CACHE:/home/spark/.ivy2" \
  -w /workspace dataforge-week6-spark:3.5.9 \
  -m labs.spark_depth.run_all \
  --data-dir /workspace/.local/m2/data/large-seed42 \
  --output-dir /workspace/labs/spark_depth/out \
  --master 'local[4]' --driver-memory 4g \
  --warmups 1 --repetitions 5 --shuffle-partitions 96 --salt-factor 16
```
