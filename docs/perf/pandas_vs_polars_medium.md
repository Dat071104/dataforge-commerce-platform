# Pandas and Polars on the medium commerce profile

Question: how do eager pandas, eager Polars, and a full Polars lazy pipeline compare on the same medium orders/items?

## Method and environment

[Machine-readable receipt](../evidence/m2/frames_benchmark.json). Synthetic seed42 medium manifest `30a35e931d28403436c1d36bfdb4e4070ffabc1243724b1b97f64bafaa571299`, 991114 logical rows across the dataset. Only orders and order_items are benchmark inputs. Debian12, n2-standard-8 (8 vCPU,32GiB),200GiB SSD; Python and library versions are in the receipt.

Five runs per operation, each in a fresh subprocess. The OS file cache is warmed by a sequential read of all input parts and never flushed. Timers include library imports, input reads and transformations, but exclude process startup. Peak RSS is the maximum process high-water mark across the five runs, measured with resource.getrusage; it includes interpreter/import memory. No generator or PostgreSQL benchmark ran concurrently.

| Operation | Median s | Min–max s | Max peak RSS MiB |
|---|---:|---:|---:|
| pandas.filter | 0.4861 | 0.4823–0.4911 | 126.2 |
| pandas.groupby | 1.1583 | 1.1400–1.1675 | 221.4 |
| pandas.join | 1.0304 | 1.0057–1.0474 | 203.7 |
| pandas.read | 0.7993 | 0.7852–0.8717 | 173.4 |
| pandas.write | 1.2408 | 1.2200–1.3022 | 249.6 |
| polars.filter | 0.2669 | 0.2610–0.2699 | 175.6 |
| polars.groupby | 0.4245 | 0.3981–0.4446 | 394.7 |
| polars.join | 0.3994 | 0.3884–0.4111 | 391.6 |
| polars.lazy_pipeline | 0.3916 | 0.3723–0.4025 | 401.3 |
| polars.read | 0.3050 | 0.2925–0.3552 | 194.8 |
| polars.write | 0.4415 | 0.4375–0.5190 | 465.9 |

Operation semantics: read concatenates all orders and order-item CSV parts; filter selects delivered orders in 2024-Q1; join is items to orders by order_id; groupby sums integer net amount and counts distinct orders by province/month; write emits joined rows to zstd-compressed Parquet in a temporary directory. Each transformation reads its own inputs.

## Correctness and interpretation

The group-by outputs (province × month, integer amount and order count) were sorted and compared exactly across all five pandas and Polars runs. Equality passed; shared result SHA-256 is `5e63825df7bcc5711d0f330b83561a69231f93ec7adc1f5d96ca42dba88b65ee`. Decimal amounts are converted to integer monetary units before aggregation. All five lazy-pipeline group outputs were also checked against the same pandas rows and match. Read consumes physical rows including exact redeliveries; filter, join, groupby and write deduplicate keys before analysis. The lazy pipeline is an additional complete pipeline, not an isolated operator comparison.

Polars had lower medians for all five operations on this fixture. This is a warm-cache, single-machine result, not a production SLA or a claim that every Polars workload is faster. Read/parse cost is included in filter, join, groupby, and write; the rows are not additive stage timings. Small input size and process/import memory affect interpretation.

For M3, retain pandas for small checks and independent oracles; use Polars for repeated scan/filter/group work when the measured memory and latency matter. For M6, remeasure at the intended size, with matching semantics and a controlled cache policy before choosing a distributed engine.

The [earlier parity exercise](../SYLLABUS_COVERAGE.md) used eight rows and established semantics, not comparable performance. These measurements use the medium profile and a different machine.

## Reproduce

```bash
.venv/bin/python scripts/m2_bench_frames.py --source .local/m2/data/medium-seed42 --runs 5 --output frames.json
```
