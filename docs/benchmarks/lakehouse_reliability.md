# Dual-Source Lakehouse CDC Extension — End-to-End Parity & Streaming Reliability Verification

## Scope & Cloud Topology

All verification proofs below ran live on an isolated `e2-standard-4` compute host (`us-central1-a`) writing Delta Lake Bronze, Silver, SCD Type 2, Gold, quarantine, and Structured Streaming checkpoints directly to GCS (`gs://<lakehouse-bucket>/`) with BigLake `DELTA_LAKE` external tables and `dbt 1.11.17` (`dbt-bigquery 1.11.3`) enforced under a `1 GiB` (`1,073,741,824` bytes) `maximum_bytes_billed` guardrail.

| Service | Container Image / Runtime | Memory Limit | Port Exposure |
|---|---|---|---|
| `postgres` | `postgres:16.16-alpine3.23` (`wal_level=logical`) | `512m` | `127.0.0.1:55433` |
| `kafka` | `confluentinc/cp-kafka:7.9.11` (KRaft) | `1152m` | `127.0.0.1:19093` |
| `schema-registry` | `confluentinc/cp-schema-registry:7.9.11` (`BACKWARD`) | `640m` | `127.0.0.1:18081` |
| `connect` | `cp-kafka-connect:7.9.11` + Debezium `3.1.3.Final` (`pgoutput`) | `1152m` | `127.0.0.1:18083` |
| `spark` (`profiles: ["runner"]`) | PySpark `3.5.9` + Delta `3.3.3` + `gcs-connector-hadoop3-2.2.25-shaded.jar` | `3072m` | None (ephemeral `availableNow` runner) |
| **Worst-case total** | | **`6,528 MiB`** | Loopback-only via IAP SSH |

---

## 1. Five-Layer End-to-End Parity Proof

Deterministic smoke workload (`scripts/lakehouse_generate_load.py --seed 42 --orders 50 --customers 10`: 33 inserts, 10 updates, 7 deletes on `orders`; 10 inserts, 3 updates on `customers`, plus initial operational seeds) drained via `scripts/lakehouse_cdc_run.py --once` (`trigger(availableNow=True)`), exposed through BigLake `DELTA_LAKE` external tables, and built via `dbt build --select stg_lakehouse__orders stg_lakehouse__dim_customer_scd2 --target lakehouse` (`PASS=10, ERROR=0` in `18.24s`).

| Entity | Layer | Row Count | Canonical SHA-256 Digest | Notes |
|---|---|---|---|---|
| `orders` (active) | PostgreSQL operational source | `28` | `0cc3980a76b62151f4c057ef06d7a3c65bfcc2c72a604691797649e8000a0125` | Authoritative OLTP state |
| `orders` (audit) | Spark Delta Bronze (`orders_cdc`) | `59` (`59` distinct `bronze_event_id`) | — | `0` duplicates (2 seeds + 50 ops + 7 tombstones); BigLake `3,894 B` scanned |
| `orders` (active) | Spark Delta Silver (`orders`) | `28` active (`7` soft-deleted, `35` total) | `0cc3980a76b62151f4c057ef06d7a3c65bfcc2c72a604691797649e8000a0125` | Exact parity with PostgreSQL |
| `orders` (active) | BigLake external table (`lakehouse_silver.orders`) | `28` | `0cc3980a76b62151f4c057ef06d7a3c65bfcc2c72a604691797649e8000a0125` | `3,245 B` processed |
| `orders` (active) | dbt staging (`stg_lakehouse__orders`) | `28` | `0cc3980a76b62151f4c057ef06d7a3c65bfcc2c72a604691797649e8000a0125` | `3,245 B` processed |
| `customers` (current) | PostgreSQL operational source | `12` | `9389dd13d069f078d021bdc8ecd1a7ca55b7125802417c5bce75100d0c95e2c4` | 2 seeds + 10 generated |
| `customers` (audit) | Spark Delta Bronze (`customers_cdc`) | `15` (`15` distinct `bronze_event_id`) | — | `0` duplicates (2 seeds + 10 inserts + 3 updates); BigLake `990 B` scanned |
| `customers` (current) | Spark Delta Silver SCD2 (`dim_customer_scd2`) | `12` open active | `9389dd13d069f078d021bdc8ecd1a7ca55b7125802417c5bce75100d0c95e2c4` | Exact parity with PostgreSQL |
| `customers` (current) | BigLake external table (`lakehouse_silver.dim_customer_scd2`) | `12` | `9389dd13d069f078d021bdc8ecd1a7ca55b7125802417c5bce75100d0c95e2c4` | `720 B` processed |
| `customers` (current) | dbt staging (`stg_lakehouse__dim_customer_scd2`) | `12` | `9389dd13d069f078d021bdc8ecd1a7ca55b7125802417c5bce75100d0c95e2c4` | `720 B` processed |
| `revenue_5m` | Spark Delta Gold (`revenue_5m`) | `7` tumbling windows | — | Ledger-deduplicated signed revenue legs |

---

## 2. Production Streaming Reliability Drills

### Drill 1 — Post-Commit / Pre-Checkpoint `SIGKILL` Recovery

**Harness:** `scripts/lakehouse_kill_recovery_test.py --seed 41 --orders 200 --order-prefix kill-drill`

The Spark runner committed the Silver Delta `MERGE` (`delta_log` version confirmed on GCS, marker written for `batch_id=0, order_id=kill-drill-41-000002`), paused prior to returning from `foreachBatch` (so the Structured Streaming checkpoint remained uncommitted), received `SIGKILL` (`exit 137`), and resumed cleanly from the prior GCS checkpoint.

| Check | Control Root | Killed + Resumed Root | Verdict |
|---|---|---|---|
| PostgreSQL `MAX(event_time)` unchanged | `2026-12-24T11:15:48.744418+00:00` | `2026-12-24T11:15:48.744418+00:00` | PASS |
| Killed post-commit / pre-checkpoint | N/A | `killed_by_signal=true`, `returncode=137`, `delta_log_commit_verified_via_gcs=true` | PASS |
| Silver `orders` row count & duplicates | `166` rows, `0` duplicates | `166` rows, `0` duplicates | PASS |
| Silver `orders` canonical SHA-256 | `b20f025bd47429f840fc3f15982fef0e3c8f5a15c7ba0be81ab97a3d08745562` | `b20f025bd47429f840fc3f15982fef0e3c8f5a15c7ba0be81ab97a3d08745562` | PASS |
| Bronze `orders_cdc` row count & duplicates | `284` rows, `0` duplicates | `284` rows, `0` duplicates | PASS |

### Drill 2 — DLQ Quarantine & Idempotent Operator Replay (`make replay-cdc-dlq`)

**Harness:** `scripts/lakehouse_replay_dlq.py` (`inject-bad` → `lakehouse_cdc_run.py --once` → `verify-quarantine` → `replay`)

Two malformed customer events were injected directly into Kafka (`dataforge.dataforge_operational.customers`):
- `474997267cefe075a79dd78e0129e38202cf1a6ff206528aa3237f422185fc52` (`SchemaIncompatibleError`: `segment: null` for `lakehouse-bad-001`)
- `ee15c244f78c6cfd6d0cd9c36d6f86dbf39e5d57f8185395aac7560d995746ae` (`DeserializationError`: malformed JSON payload `{invalid-json`)

| Check | Measured Result | Verdict |
|---|---|---|
| Quarantine persistence + Kafka DLQ topic | Both `message_id`s persisted in `dlq/cdc_contract_failures` (`replay_applied=false`) and published to `dataforge.dataforge_operational.customers.dlq` | PASS |
| DLQ rate alerting during injection | `batch_quarantined_records=2 / 2`, cumulative `2 / 17` (`11.76% > 1.0%` threshold, `threshold_exceeded=true`) | PASS |
| Operator replay pass 1 | `applied=true` (`replay_hash=cb0b3597...`); `lakehouse-bad-001` verified open in `dim_customer_scd2` (`segment=Regular`, `row_count=13`) | PASS |
| Operator replay pass 2 (idempotency) | `applied=false`, `reason=already_replayed` | PASS |
| SCD2 Silver SHA-256 pass 1 vs pass 2 | `87803a7a01609190527c827bddd95084c3ff1462e7dfb71e3605b338d4a1dd57` (byte-identical) | PASS |

### Drill 3 — Live Additive Schema Evolution End-to-End to BigLake

**Harness:** `scripts/lakehouse_evolution_drill.py`

Executed live `ALTER TABLE dataforge_operational.orders ADD COLUMN IF NOT EXISTS channel TEXT` and inserted three orders (`lakehouse-evolve-001..003`) with `channel='online'` while leaving baseline order `kill-drill-41-000002` untouched.

| Layer | Measured Result | Verdict |
|---|---|---|
| Schema Registry (`orders-value`) | Evolved cleanly under `BACKWARD` compatibility (`schema IDs [2, 13]`, nullable `channel` with `default: null`) | PASS |
| Spark Delta Silver (`orders`) | `channel STRING` auto-evolved; `kill-drill-41-000002 -> NULL`, `lakehouse-evolve-001..003 -> "online"` | PASS |
| Spark Delta Bronze (`orders_cdc`) | `after_image` JSON for all 3 evolved orders contains `"channel"` | PASS |
| BigLake live query (`lakehouse_silver.orders`) | Exact `NULL` / `"online"` split without DDL refresh (`1,058 B` processed under `1 GiB` cap) | PASS |

### Drill 4 — PostgreSQL Replication-Slot WAL Lag Monitor (`make slot-lag`)

**Harness:** `scripts/lakehouse_slot_lag.py` (`src/dataforge/lakehouse/slot_lag.py`)

| Phase | Action | Observed Slot Telemetry | Exit Code | Verdict |
|---|---|---|---|---|
| Unhealthy | Paused `dataforge-lakehouse-postgres`, generated `500` order writes, ran monitor twice `6s` apart (`max_retained_bytes=10000`, `max_inactive_seconds=3`) | `retained_bytes=173,192`, `inactive_seconds=6.402`, `restart_lsn=0/19E0080`, `reasons=["retained_bytes_exceeded", "inactive_seconds_exceeded"]` | `1` | PASS |
| Recovered | Resumed connector, drained CDC batch, re-checked (`max_retained_bytes=10485760`, `max_inactive_seconds=60`) | `restart_lsn` advanced to `0/19E2680`, `confirmed_flush_lsn` advanced `0/19E2648 -> 0/1A08AE8`, `inactive_seconds=0.0`, `reasons=[]` | `0` | PASS |
