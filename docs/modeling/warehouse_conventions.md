# DataForge M3 Warehouse Conventions & Isolation Policy

## 1. Layer naming & table prefixes

Because `--target m3_dev` isolates the entire M3 warehouse inside one BigQuery dataset (`m3_dev`), relations use deterministic prefixes instead of multi-dataset splits:

| Layer | Folder | Prefix / name pattern | Default materialization |
|---|---|---|---|
| Raw landing | `scripts/m3_load_raw.py` | `raw_<entity>` | BigQuery table (explicit schema, 30d expiry) |
| Staging | `models/staging/<domain>/` | `stg_<domain>__<entity>` | `view` |
| Intermediate | `models/intermediate/<domain>/` | `int_<domain>__<entity>_<verb>` | `view` or `ephemeral` / `incremental` (`append_new_columns`) |
| Dimensions & bridges | `models/marts/core/` | `dim_<entity>`, `bridge_<entity>` | `table` or `incremental` (`merge`, `on_schema_change='fail'` when contracted) |
| Core & weather facts | `models/marts/{core,weather}/` | `fct_<entity>` | `incremental` (`insert_overwrite` or `merge`, partitioned + clustered, `require_partition_filter=true`, `on_schema_change='fail'`) |
| Domain marts | `models/marts/{sales,commerce,ops}/` | `mart_<domain>_<subject>` | `table` or `incremental` (`contract: {enforced: true}`, versioned `v1`) |
| Comparison (M3.3) | `models/comparison/` | `cmp_<pattern>_<name>` | `table` (enabled only for `m3_dev`) |

## 2. Surrogate keys & unknown/inferred members

- **Key type:** All dimensional surrogate keys (`customer_key`, `product_key`, `province_key`, `promotion_key`, `junk_flags_key`, `order_promotion_bridge_key`) are deterministic `STRING` SHA-256 hex digests (`TO_HEX(SHA256(...))`). `dim_date.date_key` uses `INT64` `YYYYMMDD` alongside `calendar_date` (`DATE`).
- **Null & delimiter normalization:** Every hash input normalizes nulls and blank strings explicitly via `TO_JSON_STRING` over a fixed-order array of trimmed string components (replacing `NULL` with `'__null__'`), preventing delimiter-collision bugs.
- **Unknown sentinel:** Each dimension emits an explicit unknown member hashed from `'__unknown__'` with the exact same `STRING` type and `is_inferred = FALSE`, `is_unknown = TRUE`. Never mix integer `-1` with hashed `STRING` keys.
- **Inferred members & first-version key exception:** When a fact references a natural key absent from the dimension source at build time, an inferred placeholder row is created with `is_inferred = TRUE`, key hashed from `TO_JSON_STRING([natural_key, '__inferred__'])`, and `valid_from = DATE '1900-01-01'` (for SCD2). When the real dimension record later arrives, the first version **retains that reserved inferred surrogate key** (preserving existing fact foreign keys) rather than replacing it with a newly hashed effective-date key. Subsequent versions (`version >= 2`) hash `(customer_id, valid_from)`.

## 3. Effective-dated SCD2 (`dim_customer`)

- Intervals are half-open `[valid_from, valid_to)` where `valid_from` is the business effective date (`customers.signup_date` for version 1, `customer_changes.effective_from` for subsequent changes), never the warehouse ingestion timestamp.
- Exactly one open current row per `customer_id` has `valid_to IS NULL` and `is_current = TRUE`.
- Equal-date versions are deduplicated deterministically by `(version DESC, recorded_at DESC)` and validated to reject conflicting attributes at identical `(customer_id, effective_from)` where applicable; no overlaps or unexpected gaps exist across continuous history.
- Facts join to `dim_customer` strictly **as-of the fact's declared order event date**: `fact.order_date >= dim.valid_from AND (dim.valid_to IS NULL OR fact.order_date < dim.valid_to)`.

## 4. Partitioning, lookback, and idempotency

- **Large transaction facts (`fct_order_line`, `fct_payment`, `fct_return`):** `materialized='incremental'`, `incremental_strategy='insert_overwrite'`, partitioned by event `DATE` (`order_date`, `payment_date`, `return_date`), `require_partition_filter = true`, `on_schema_change = 'fail'`.
- **Deterministic lookback (`as_of_date`):** Controlled by dbt vars `m3_as_of_date` and `m3_lookback_days` (default `3`, covering `[D-2, D-1, D]`). Date resolution is explicit `--vars` (`m3_as_of_date`) -> CLI/Airflow `ds` -> dbt `run_started_at`; rendering fails closed when no ISO date resolves. Deterministic historical fixture runs must pass explicit date vars (for example `m3_as_of_date=2025-12-31`); never rely on `CURRENT_DATE()` against historical fixtures. The late-arriving window resolves `late_arrival_as_of_date` -> `ds` -> `run_started_at` with the same fail-closed order. Initial full build scans full history; incremental reruns replace only the declared lookback partitions. Corrections older than the window or event-date movements require explicit partition backfill (`m3_backfill_start_date` / `m3_backfill_end_date`) and are bounded by a fail-closed check.
- **Accumulating snapshot (`fct_order_fulfillment`):** `incremental_strategy='merge'` on `unique_key='order_id'`, partitioned by `ordered_date`, clustered by `province_id, order_status`.

## 5. Cloud isolation & raw GCS partitioning

Every live warehouse command uses `scripts/m3_dbt.py --profiles-dir <private-profile-dir> build`
(or `run`, `test`, `snapshot`, `docs generate`). Run the controller with the repository
Python environment; it invokes the designated pinned dbt CLI. The SQL allowlist uses
the sqlglot version already pinned in the repository dependency locks.
The wrapper parses and validates every enabled node's project/schema and rejects model hooks
before dbt enters its schema-creation lifecycle. Nonempty SQL headers and unknown start/end
operations are rejected. It then compiles, accepts only one understood SELECT/WITH query,
and invokes the same target and variables. Direct live M3 commands fail during schema-name
generation. The on-run-start guard is defense in depth, not the pre-write boundary.
Use the wrapper's `--vars '<JSON>'` option before the command for bounded reruns.

Raw-load resume requires matching private batch creation identities and unchanged approved
resource configuration. Existing raw tables require exact schema, labels, original expiry,
manifest and original successful WRITE_EMPTY job/source URIs. When modification metadata
cannot establish immutability, duplicate-sensitive count, fingerprint sum and XOR controls
compare current content with the original load-time snapshot; later destination writes are
rejected. A missing seven-day time-travel snapshot fails closed. Verification runs preserve
initial provenance and never refresh its expiry.

- **Dataset boundary (`m3_dev`):** Target `m3_dev` routes all models/tests/snapshots/hooks to the single `m3_dev` dataset via `generate_schema_name.sql`, disables `DATAFORGE_DQ_RESULTS_ENABLED` (failing closed if enabled), sets `maximum_bytes_billed = 53687091200` (50 GiB runaway guard), `job_execution_timeout_seconds = 900`, and applies 30-day table expiration + synthetic labels.
- **GCS landing prefix:** `m3/large-seed42/<manifest_sha>/table=<entity>/dt=<YYYY-MM-DD>/<file>.csv`. Monthly source files `part-YYYY-MM.csv` map to `dt=YYYY-MM-01` as an ingestion file-grouping key (not a per-row business date); static tables use `dt=2024-01-01`.
