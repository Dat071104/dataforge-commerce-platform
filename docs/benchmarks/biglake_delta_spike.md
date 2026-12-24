# BigLake + Delta Lake on GCS Feasibility Spike

## Decision

**Verdict: GO** for `DELTA_LAKE` BigLake external tables over GCS-backed Delta Lake Silver tables.

All eight verification gates (five pre-evolution, three post-evolution) passed on live GCP infrastructure under a `1 GiB` (`1,073,741,824` bytes) per-query `maximum_bytes_billed` guardrail. BigLake resolved partition pruning at exact `1/30` (`3.33%`) of full-scan bytes processed, matched Spark canonical SHA-256 table digests before and after schema evolution, and surfaced additive Delta columns immediately without requiring `CREATE OR REPLACE EXTERNAL TABLE`.

## Architecture & Runtime Pins

| Component | Verified Value | Notes |
|---|---|---|
| Spark / Delta runtime (spike) | `apache/spark:3.5.3` + `io.delta:delta-spark_2.12:3.3.0` | Ephemeral `e2-standard-4` (`us-central1-a`), isolated VPC/SA |
| GCS Hadoop connector (frozen pin) | `gcs-connector-hadoop3-2.2.25-shaded.jar` | Must use shaded jar; unshaded Maven artifact collides with Spark's Guava (`NoSuchMethodError: Preconditions.checkState`) |
| Connector SHA-256 | `a24d5c385b4a4879ccd47c627d4860d7fcd9f7a21f2bda3c262b14193108a92f` | Verified via `sha256sum` on VM |
| BigLake format & URI rule | `format = 'DELTA_LAKE'`, base table directory URI (no trailing `/*`) | Trailing wildcard `/*` fails because BigLake resolves `_delta_log/` relative to the base directory |
| Auth model | VM service account metadata (`COMPUTE_ENGINE`) + BigLake Cloud Resource connection | Zero static JSON keys |
| BigQuery query cap | `maximum_bytes_billed = 1073741824` (`1 GiB`) | Enforced on every verification and dbt query |

## Measured Verification Results

### 1. Pre-Evolution Parity & Partition Pruning (`120,000` Orders, `30` Daily Partitions)

| Gate | Measured Result | Expected / Threshold | Verdict |
|---|---|---|---|
| Canonical SHA-256 parity (`orders_ext`) | `120,000` rows, `c7dce53a03299c12b8c9cba0fa94cca5ff3e5c118dac4d1255aa637a36ab11c9` | Exact match with Spark Delta read-back | PASS |
| Partition distribution (`2026-01-01`..`2026-01-30`) | `30/30` dates × `4,000` rows (`197,980,140,000` total net amount, `360,000` total qty) | Exact match per partition | PASS |
| Full scan (`INFORMATION_SCHEMA.JOBS_BY_PROJECT`) | `1,920,000` bytes processed (`8,607` slot ms, `10,485,760` bytes billed) | `120,000` rows | PASS |
| Single-partition scan (`order_date = DATE '2026-01-15'`) | `64,000` bytes processed (`296` slot ms, `10,485,760` bytes billed) | `4,000` rows | PASS |
| Partition pruning ratio (`single / full`) | **`0.0333` (`3.33%`, `-96.67%` bytes processed; `-96.56%` slot ms)** | `< 0.10` (`< 10%`) | PASS |

> [!NOTE]
> BigQuery bills a `10 MiB` (`10,485,760` bytes) minimum per query that scans non-zero bytes, so `total_bytes_billed` is identical (`10 MiB`) at `120k`-row scale while `total_bytes_processed` and `total_slot_ms` prove exact `1/30` partition pruning at the storage-scan layer.

### 2. Schema Evolution (`ALTER TABLE ... ADD COLUMNS (loyalty_tier STRING)` + `1,000` Rows)

| Check | Measured Result | Verdict |
|---|---|---|
| Direct query **without** DDL refresh | `121,000` total rows, `1,000` non-null `loyalty_tier`, `120,000` `NULL` (`8,000` bytes processed) | PASS (refresh not required) |
| Metadata-only `SELECT COUNT(*)` | `121,000` rows, `0` bytes processed, `0` bytes billed | PASS |
| Distribution (`loyalty_tier`) | `NULL`: `120,000`, `BRONZE`: `250`, `SILVER`: `250`, `GOLD`: `250`, `PLATINUM`: `250` | PASS |
| Post-evolution canonical SHA-256 parity | `121,000` rows, `f6a75638d2f909d6a293234cfd443c9bee6b1bf24b56424c16f0a25c8c7f1448` | PASS |
| Post-refresh DDL idempotency (`CREATE OR REPLACE EXTERNAL TABLE`) | `loyalty_tier STRING` visible in `INFORMATION_SCHEMA.COLUMNS`, `0` bytes processed | PASS |

### 3. Type Mapping Contract (`orders_ext` + `type_probe_ext`)

| Delta / Spark Type | BigLake BigQuery Type | Downstream dbt Conversion | Verified Result |
|---|---|---|---|
| `DATE` (`order_date`) | `DATE` | Direct passthrough | `30/30` dates exact |
| `TIMESTAMP` (`source_updated_at`) | `TIMESTAMP` | Direct passthrough | `120,000/120,000` UTC ms hash parity |
| `BIGINT` (`valid_from_ms`, `valid_to_ms`) | `INT64` | `DATE(TIMESTAMP_MILLIS(valid_from_ms))` | `100/100` rows (`50` closed, `50` open), `2026-01-01T00:00:00Z`..`2026-03-21T00:00:00Z` |
| `INT` (`order_date_days`, `quantity`) | `INT64` | `DATE_FROM_UNIX_DATE(CAST(order_date_days AS INT64))` | `100/100` rows, `2026-01-01`..`2026-01-30` |
| `BOOLEAN` (`is_deleted`, `is_current`) | `BOOL` | Direct passthrough | Exact parity |
| `STRING` (`order_id`, `loyalty_tier`, etc.) | `STRING` | Direct passthrough | Exact parity |

## Downstream Engineering Constraints Frozen

1. **GCS Connector Jar:** All Spark streaming containers pin `gcs-connector-hadoop3-2.2.25-shaded.jar` (verified SHA-256 above) rather than pulling unshaded Maven transitive dependencies.
2. **BigLake External Table URIs:** Always point `uris` at the Delta table root directory (`gs://<bucket>/delta/silver/<table>`) without trailing wildcards.
3. **SCD2 Temporal Representation:** Keeping `valid_from` / `valid_to` as epoch-millisecond `BIGINT` in Delta Silver and converting once in dbt staging via `DATE(TIMESTAMP_MILLIS(...))` is verified lossless and keeps streaming SCD2 merges decoupled from warehouse date-grain surrogates.
4. **Zero-Refresh Additive Evolution:** Adding nullable columns via Delta `ALTER TABLE ... ADD COLUMNS` propagates immediately to BigLake queries; dbt staging models explicitly project new columns when promoted.
