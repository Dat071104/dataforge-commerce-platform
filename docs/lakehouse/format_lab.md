# Five-format lakehouse experiment

The same deterministic 1,000,000 unique payment postimages were written and read as Parquet, Avro, ORC, Delta and Iceberg. All 30 warmup/measured outputs match the full duplicate-sensitive canonical value hash in the [receipt](../evidence/m4/format_receipt.json). This is a local-container experiment on one ephemeral VM, not a managed lakehouse performance claim.

## Method and environment

Spark 3.5.9, Scala 2.12.18, Java 17.0.21.1 and Python 3.11.18; four container CPUs, 16 GiB container limit, 8 GiB driver. The host is an n2-standard-8 with a 200 GiB SSD. Exact additional jars and SHA512 checksums are in [the artifact lock](../../labs/format_lab/artifacts.lock.json); the local image content digest is recorded in the receipt. Cold installation/build is excluded from timing.

Input comes from the verified accepted large synthetic payment manifest. Reject conflicting duplicate keys, collapse exact duplicates, sort unique payment IDs lexically, then take 1,000,000 rows. Medium is a separate 74,040-payment fixture and is not described as a million-row dataset. Dates, decimal(18,2), strings and nullable values remain typed; a separate edge fixture exercises nulls.

Use one warmup and five repetitions, rotating the order. The same input is cached for each write; output frames are not Spark-cached. OS page cache is not flushed. Writes use 16 partitions and Snappy where supported. Full-read durations include canonical cryptographic hash validation, not just scan throughput. The separate filtered/projection probe returns the same 2,422 rows for every format. No result is a universal format winner.

The pinned runtime follows the [Spark 3.5.9 compatibility matrix](https://dlcdn.apache.org/spark/docs/3.5.9/), [Spark Avro deployment guide](https://dist.apache.org/repos/dist/release/spark/docs/3.5.9/sql-data-sources-avro.html) and [Iceberg engine support](https://iceberg.apache.org/multi-engine-support/).

## Measured results

Five measured repetitions, medians below. Per-run values, inclusive p95, min/max and full controls are in the receipt. Stored totals include table metadata and local checksum files; live data bytes are separately reported from the actual scan-file set. Iceberg live files come from its files metadata table.

| Format | Kind | Stored MiB median | Write seconds median | Full read + hash seconds median | Filtered row-count seconds median |
|---|---|---:|---:|---:|---:|
| Parquet | file format | 18.448 | 0.666 | 2.790 | 0.066 |
| Avro | file format | 20.856 | 0.820 | 2.985 | 0.298 |
| Orc | file format | 18.549 | 0.771 | 2.813 | 0.092 |
| Delta | table layer | 18.470 | 1.237 | 4.198 | 0.453 |
| Iceberg | table layer | 18.462 | 0.863 | 2.748 | 0.091 |

## Scan, evolution and history controls

The scan receipt saves actual executed-node metrics after collecting the filtered/projection frame, plus sanitized plan excerpts. Parquet, Avro, ORC and Delta report the observed pushed predicates and three-column read schema; Iceberg reports its BatchScan filters. A plan listing a predicate does not establish skipped bytes or columnar block pruning. Avro remains a row format even when its reader accepts a pushed filter. Parquet row-group rows/bytes/codec, ORC stripes/codec and observed file sizes are recorded. Avro sync blocks are not labeled row groups.

The separate 256-row edge fixture preserves explicit null/decimal/date values. Raw file formats demonstrate a separately evolved dataset and compatible old-column projection; an old file naturally lacks the added field unless a reader supplies a schema/default. Native time travel for Parquet/Avro/ORC is **N/A without an external table layer**.

Delta and Iceberg append one new row with an additive column: 256 old rows read NULL for that field and the new row reads its expected value. Actual version/snapshot IDs and hashes prove 256-row historical versus 257-row latest contents. Native compaction reduces active base files from 16 to 1 while preserving the 257-row full-value hash. The file formats compact a separate 256-row copy from 16 files to 1 with equal hash. These are capability controls on a small fixture, not million-row compaction speed claims. Old directories/table history remain retained; no vacuum was performed. Capability durations and measured root-directory bytes are recorded separately. For raw formats the byte figure includes only the original directory and omits evolved/compacted siblings; their bytes were not retained in that measurement and are not reconstructed. Native figures cover the table root including metadata/history, not all lab siblings.

## Reproduction and limits

Build the original pinned Spark image, verify the four jar hashes, then build the isolated extension described in [the lab instructions](../../labs/format_lab/README.md). Run `run.py` with the verified large payment directory and a new output directory; run `capabilities.py` on a separate new directory and `scan_metadata.py` against accepted measurement outputs. Do not rerun accepted expensive measurements merely to refresh a report timestamp.

This Hadoop-catalog Iceberg lab and Delta local table do not certify a production cloud catalog, multiwriter operation, deletion policy or universal query-performance ranking. Five samples and one input distribution leave workload and cache sensitivity. VM/disk/network estimates are scoped to the recorded batch resources and are distinct from a shared-project invoice.

The timed filtered action is `filtered.count()`: report it as filtered row-count latency. Spark may prune the selected payment/amount columns from that count, so it is not a projected-column consumption benchmark. The separate actual-scan probe collects projected rows and supplies projection/scan evidence, without changing the latency claim. These label corrections reuse measured numbers and do not rerun Spark.
