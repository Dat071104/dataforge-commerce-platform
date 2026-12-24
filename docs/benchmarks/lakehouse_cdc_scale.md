# Dual-Source Lakehouse CDC Extension — 10x Scale Benchmark, Delta Compaction & Gold SCD2 Verification

## Scope & Testbed

All measurements below executed live on an isolated Google Cloud `e2-standard-4` compute host (`us-central1-a`, 4 vCPU / 16 GiB RAM, `$0.134/hr` on-demand baseline) running PostgreSQL 16 (`wal_level=logical`), KRaft Kafka, Confluent Schema Registry (`BACKWARD`), Debezium `3.1.3.Final`, and an ephemeral PySpark `3.5.9` + Delta Lake `3.3.3` `trigger(availableNow=True)` container writing Bronze, Silver, SCD Type 2, Gold, and checkpoints directly to Google Cloud Storage (`gs://<lakehouse-bucket>/`). Analytical reads executed via BigLake `DELTA_LAKE` external tables and `dbt 1.11.17` (`dbt-bigquery 1.11.3`) enforced under a `1 GiB` (`1,073,741,824` bytes) `maximum_bytes_billed` guardrail.

---

## 1. Gold `dim_customer` SCD Type 2 from Streaming CDC & dbt Slim CI

**Harness:** `scripts/lakehouse_scd2_drill.py` (`inject` -> `lakehouse_cdc_run.py --once` -> `verify-spark` -> `dbt build --target lakehouse --vars '{"customer_scd2_source": "lakehouse"}'` -> `verify-bigquery`)

Two synthetic customer lifecycles plus one late out-of-order update were injected into Kafka (`dataforge.dataforge_operational.customers`) and drained in a single `availableNow` micro-batch:

- **`lakehouse-scd2-life-001`**: `INSERT (Regular, 2025-02-01)` -> `UPDATE (VIP, 2025-02-10)` -> `UPDATE (Premium, 2025-02-20)` -> `DELETE (2025-03-01)` -> `re-INSERT (VIP, 2025-03-10)` -> **late out-of-order `UPDATE (Regular, 2025-02-15)`** at higher LSN.
- **`lakehouse-scd2-del-001`**: `INSERT (Regular, 2025-02-05)` -> `DELETE (2025-02-15)`.

| Verification Gate | Measured Result | Verdict |
|---|---|---|
| Spark Delta Silver SCD2 (`dim_customer_scd2`) | `lakehouse-scd2-life-001`: exact `5` contiguous versions (`4` active-period rows + `1` closed tombstone `2025-03-01..2025-03-10`); `lakehouse-scd2-del-001`: exact `2` versions (`1` closed + `1` open tombstone) | PASS (`6/6`) |
| Late out-of-order fail-closed DLQ | Backward timestamp event (`2025-02-15`) quarantined to `dlq/cdc_contract_failures` (`error_class="OutOfOrderEventError"`, `replay_applied=false`, `message_id=2ac4c90d...`) without corrupting SCD2 intervals or blocking clean records | PASS |
| Live `dbt build --target lakehouse` (`dim_customer` + staging + singular SCD2 test) | `PASS=12, WARN=0, ERROR=0` in `27.01s`; `dim_customer` materialized (`19` rows, `17.5 KiB` processed in `4.79s`); `assert_lakehouse_dim_customer_scd2_integrity` PASS (`3.53s`) | PASS (`12/12`) |
| BigQuery Gold `dim_customer` verification | `lakehouse-scd2-life-001`: exact `4` non-deleted versions, `1` open `VIP` row from `2025-03-10`, late `2025-02-15` absent; `lakehouse-scd2-del-001`: `1` closed row (`2025-02-05..2025-02-15`), `0` open rows (`1,439 B` processed under `1 GiB` cap) | PASS (`5/5`) |
| State-aware dbt Slim CI (`scripts/dbt_slim_ci.py --mode list`) | Against baseline `manifest.json` with `stg_lakehouse__dim_customer_scd2` modified, `state:modified+` selected exact `7` impacted nodes (`stg_lakehouse__dim_customer_scd2`, `dim_customer`, `assert_lakehouse_dim_customer_scd2_integrity`, and 4 staging tests) with `0` unrelated models | PASS |

**What each CI path proves.** `.github/workflows/dbt-slim-ci.yml` runs on every pull request that touches dbt. It holds no cloud credentials and only verifies the `state:modified+` selection (`--mode list`); it builds nothing in BigQuery. A separate job, `cloud-pr` in `week9-dataops.yml`, shows the deferred build on BigQuery for the weather models, not for this lakehouse target. It authenticates through keyless WIF and runs `dbt build --target w9_ci --select state:modified+ --defer --favor-state --state /prod-manifest` in an isolated PR dataset, or builds `tag:weather_mini3` when no production manifest is available. It is dispatched manually; the workflow header explains why the automatic trigger is paused. Fault F15 in the [fault matrix](../week9/evidence/fault_matrix.md) records a run.

---

## 2. Live 1x vs 10x Streaming CDC Scale Benchmark

**Harness:** `scripts/lakehouse_scale_benchmark.py` (`run-load` -> `measure-spark`). Workload mix: `70%` INSERT / `20%` UPDATE / `10%` DELETE on `dataforge_operational.orders` over a `300s` (`5m`) measurement window per tier, followed by an `availableNow` Spark drain into Delta on GCS.

| Metric | 1x Baseline (`10 ev/s x 300s`) | 10x Peak (`100 ev/s x 300s`) | Ratio / Delta |
|---|---|---|---|
| Target / Achieved OLTP rate | `10.0` / **`10.0 ev/s`** (`batch_size=1`) | `100.0` / **`100.0 ev/s`** (`batch_size=10`) | `10.0x` exact |
| Operational PG events committed | `3,000` | `30,000` | `10.0x` |
| Kafka CDC messages captured (incl. tombstones) | `3,271` | `33,008` | `10.09x` |
| Max Debezium capture lag (in-window) | `8` messages | `43` messages | Sub-second WAL tail |
| Max Spark consumer backlog (queued before drain) | `3,271` messages | `33,008` messages | `10.09x` |
| Spark `max_offsets_per_trigger` / micro-batches | `1,000` (`4` micro-batches) | `8,000` (`5` micro-batches) | Tuned to amortize GCS commit RTT |
| Spark `availableNow` drain time (`spark_drain_seconds`) | `261.59s` (`0.87x` window) | `355.51s` (`1.185x` window) | `1.36x` drain for `10x` volume |
| Matched Delta Silver `orders` (active / soft-deleted) | `2,112` (`1,841` / `271`) | `21,001` (`17,993` / `3,008`) | `9.94x` |
| End-to-end commit-to-visible latency (`p50` / `p95` / `p99`) | `392.7s` / `544.3s` / `566.7s` | `491.5s` / `641.0s` / `665.1s` | Driven by `300s` offline batch-drain queue + Spark drain |
| Negative clock-skew samples clamped | `0` | `0` | Clean host/PG clock alignment |
| Projected daily volume | `864,000` events/day | `8,640,000` events/day (burst projection) | `10.0x` |
| Continuous VM profile (`$/day` / `$/1M events`, compute + GCS storage; excludes boot disk & ad-hoc BQ scans) | `$3.22/day` / **`$3.72 / 1M`** | `$3.22/day` / `$0.37 / 1M` (burst projection, not sustainable) | See sustainable cost below |
| `availableNow` duty-cycle profile (`$/day` / `$/1M events`, compute + GCS storage; excludes boot disk & ad-hoc BQ scans) | `$2.80/day` / **`$3.25 / 1M`** | `$3.22/day` / `$0.37 / 1M` (burst projection, not sustainable) | See sustainable cost below |

> **Latency interpretation:** Because `run-load` intentionally completes its full `300s` write window before the ephemeral `availableNow` Spark container launches (simulating scheduled micro-batch catch-up), `commit_to_visible_ms` measures `remaining_window_wait + spark_drain_seconds`. Under continuous streaming (`processingTime="30 seconds"`), steady-state commit-to-visible latency equals `trigger_interval + single_microbatch_commit` (~`60–75s` on a single `e2-standard-4` over GCS).

### Sustainable unit cost

At `100 ev/s` the drain needs `1.185x` the capture window, so one `e2-standard-4` would fall behind indefinitely. The cost to quote is therefore the one at the drain ceiling: `30,000 events / 355.51s = 84.39 ev/s`.

| Profile | Rate | Events/day | Duty cycle | `$/1M events` (compute + GCS, `$3.22/day`) | Sustainable? |
|---|---|---|---|---|---|
| Burst projection | `100 ev/s` | `8.64M` | `1.185` | `$0.37` | No |
| **Single-VM ceiling** | **`84.39 ev/s`** | **`7.29M`** | **`1.0`** | **`$0.44`** | **Yes, with no headroom** |

- From 1x to the ceiling, the continuous-VM unit cost falls from `$3.72` to `$0.44` (**−88%**).
- Adding the `50 GiB` `pd-balanced` boot disk (about `$0.16/day`, from the disk rate in [orchestrator options](../finops/orchestrator_options.md)) gives about **`$0.46 / 1M`**. Ad-hoc BigQuery scans are excluded.
- The ceiling is derived from one `300s` run, not from a multi-hour soak. A real deployment should be sized below it.

---

## 3. Delta Lake `OPTIMIZE` Small-Files Compaction & Post-Compaction BigLake Parity

At Delta version `16` (`17` cumulative commits across smoke, reliability drills, 1x, and 10x micro-batches) on `gs://<lakehouse-bucket>/delta/silver/orders`, `OPTIMIZE delta.\`gs://<lakehouse-bucket>/delta/silver/orders\`` executed inside Spark and BigLake queried the compacted table directly with zero DDL refresh:

| Metric | Before `OPTIMIZE` | After `OPTIMIZE` | Delta |
|---|---|---|---|
| Active Parquet files (`DESCRIBE DETAIL`) | `35` | **`7`** | **−80.0% files** |
| Total Silver table size | `850,519 B` (`830.6 KiB`) | **`770,435 B`** (`752.4 KiB`) | **−9.4% storage** |
| Average file size | `24,300.5 B` (`23.7 KiB`) | **`110,062.1 B`** (`107.5 KiB`) | **4.53x larger files** |
| Compaction wall time | — | **`7.056s`** | Negligible overhead |
| Post-compaction BigLake parity query (`lakehouse_silver.orders`) | — | `1x: 2,112` (`1,841`/`271`), `10x: 21,001` (`17,993`/`3,008`), `other: 534` (`449`/`85`); **`566,470 B` processed**, `883 ms` slot time, zero DDL refresh | **100% Spark == BigLake parity** |

---

## 4. 100x Scaling Analysis (`1,000 ev/s` / `86.4M events/day`) — Real Bottlenecks & Redesign

The 10x benchmark surfaced the exact single-VM saturation inflection point: at `100 ev/s`, `spark_drain_seconds = 355.5s` already exceeds the `300s` capture window (`duty_cycle = 1.185 > 1.0`), meaning a single `e2-standard-4` Spark local-mode runner (`2` cores, `3 GiB` container cap) cannot keep up indefinitely above **`~84 ev/s`** in `availableNow` mode.

At **100x (`1,000 ev/s`, `~86.4M` events/day, `~16 GB/day` compressed Bronze + Silver Delta)**:

1. **First component to break — Single-node Spark Delta `MERGE` over GCS (already saturating at `~85 ev/s`):**
   - **Observed cause:** Each `foreachBatch` performs a full Delta log read + shuffle join + GCS REST object writes on 2 local cores (`~65–71s` per micro-batch regardless of 1k vs 8k rows, dominated by GCS metadata round-trips and single-executor shuffle).
   - **Redesign:** Move Spark Structured Streaming off the single VM onto **Dataproc Serverless (or autoscaling YARN cluster)** with `spark.sql.shuffle.partitions` matched to partition count, partition-pruned `MERGE` predicates (`t.order_date IN (...)`), and Deletion Vectors / Liquid Clustering to avoid rewriting untouched Parquet files on updates/deletes.
2. **Second component to break — Single-broker KRaft Kafka + single-task Debezium Connect (`1,152 MiB` each):**
   - **Observed cause:** `3` topic partitions with `replication.factor=1` has zero broker fault tolerance and caps consumer parallelism at `3` tasks; Debezium `pgoutput` WAL decoding is single-threaded per logical replication slot.
   - **Redesign:** Migrate to a **3-broker Managed Kafka / Confluent cluster** (`RF=3`, `min.insync.replicas=2`, `12–24` partitions keyed by `order_id`), split high-churn tables into dedicated PostgreSQL publications/slots (or read-replica logical decoding on PG 16+), and enforce automated `slot-lag` alerts with `max_slot_wal_keep_size` to protect OLTP disk.
3. **Third component to break — Delta small-file accumulation & BigLake metadata listing:**
   - **Observed cause:** Cumulative micro-batches across smoke, reliability drills, 1x (`28` files), and 10x (`+7` files to `35`) accrued `35` small files (`24 KB` avg); at `1,000 ev/s` with 1-minute triggers, a table would accrue `>1,440` files/day/partition, degrading BigLake query planning latency.
   - **Redesign:** Schedule periodic asynchronous **`OPTIMIZE` + `ZORDER BY (order_id)`** (hourly on active date partitions) and `VACUUM RETAIN 168 HOURS` (7-day retention) so BigLake reads `128–256 MB` Parquet files while keeping time-travel safe.
4. **Projected 100x Unit Economics:**
   - Running a `3-broker` Kafka plane + `2x n2-standard-8` Spark streaming executors (or Dataproc Serverless) + GCS Standard + BigLake on-demand scans (~`$45–$75/day`) drives unit cost to **`~$0.52–$0.87 / 1M events`**, preserving sub-dollar per-million-event economics with full HA and `<30s` p99 freshness.
