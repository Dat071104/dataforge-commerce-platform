# Isolated five-format lab

Build the existing `labs/spark_nyc_taxi/Dockerfile` first as
`dataforge-week6-spark:3.5.9`. This preserves Spark 3.5.9, Scala 2.12,
Delta 3.3.3, Python 3.11.18 and Java 17. The extension image adds only
the exact jars in `artifacts.lock.json`; verify each SHA512 before building
with a context containing those jars under `artifacts/`. Keep cold dependency
bootstrap separate from measured reads and writes.

Run `run.py` in the approved isolated VM container, with four CPUs, 16 GiB
container memory and `PYSPARK_SUBMIT_ARGS='--driver-memory 8g pyspark-shell'`.
Mount the verified accepted large payment CSV directory and writable output.
The source manifest must be the recorded accepted large profile, not medium.
An exact duplicate payment key may collapse; conflicting versions abort.
Select the first 1,000,000 lexical unique payment keys deterministically.

One warmup and five repetitions rotate format order. Input is cached for equal
writes; output reads are not Spark-cached, and OS cache is not flushed. Each
timed full read computes the same duplicate-sensitive canonical hash, so its
duration includes validation work. Filtered/projected plans are saved rather
than inferring universal pushdown support. Raw file formats and table formats
are reported separately. Timing equality does not imply equal capabilities.

Schema-evolution, snapshot/time-travel and compaction exercises have separate
controls and must be completed before claiming full lab acceptance. No vacuum
or retained-data cleanup is part of this experiment.

The filtered timing measures `filtered.count()` only: call it filtered row-count latency. Projection consumption is verified by the separate `scan_metadata.py` collect probe, not by the timed count. Capability storage bytes cover the measured root only; raw evolved/compacted siblings are omitted and unmeasured in that figure.
