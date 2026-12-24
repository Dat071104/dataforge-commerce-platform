# Lakehouse CDC Operations Runbook

End-to-end operator procedure for provisioning, validating, stress-testing, and tearing down the ephemeral DataForge `v2.0.0` cloud lakehouse (`PostgreSQL -> Debezium -> Kafka/Avro -> Spark availableNow -> Delta Lake on GCS -> BigLake -> dbt`).

> [!IMPORTANT]
> Every session MUST finish with Section 6 (`terraform destroy` + `NotFound` verification). Never leave the ephemeral `e2-standard-4` compute host running between sessions.

---

## 1. Prerequisites & Isolated Terraform Provisioning

Required operator tools: `gcloud`, `bq`, `terraform >= 1.6`, and Application Default Credentials (`gcloud auth application-default login`) scoped to the isolated GCP project.

```bash
export DATAFORGE_LAKEHOUSE_PROJECT_ID="<PROJECT_ID>"
export DATAFORGE_LAKEHOUSE_REGION="us-central1"
export DATAFORGE_LAKEHOUSE_ZONE="us-central1-a"
export DATAFORGE_LAKEHOUSE_BUCKET="${DATAFORGE_LAKEHOUSE_PROJECT_ID}-dataforge-lakehouse-v2"

cp cloud/terraform/lakehouse/terraform.tfvars.example /tmp/lakehouse.tfvars
# Edit /tmp/lakehouse.tfvars (outside version control) to set project_id = "<PROJECT_ID>"

terraform -chdir=cloud/terraform/lakehouse init
terraform -chdir=cloud/terraform/lakehouse plan -var-file=/tmp/lakehouse.tfvars
terraform -chdir=cloud/terraform/lakehouse apply -var-file=/tmp/lakehouse.tfvars
```

Terraform creates strictly isolated resources (`dataforge-lakehouse-vpc`, `dataforge-lakehouse-v2` VM & least-privilege SA, one GCS bucket with 7-day lifecycle auto-delete, BigQuery datasets `lakehouse_bronze`/`lakehouse_silver`/`lakehouse_analytics`, and BigLake connection `dataforge_lakehouse_v2`). Connect exclusively via IAP SSH:

```bash
gcloud compute ssh dataforge-lakehouse-v2 \
  --project="${DATAFORGE_LAKEHOUSE_PROJECT_ID}" \
  --zone="${DATAFORGE_LAKEHOUSE_ZONE}" \
  --tunnel-through-iap
```

---

## 2. Ephemeral VM Bootstrap & Loopback-Only Verification

On the VM, export the runtime environment and bootstrap Postgres, KRaft Kafka, Schema Registry (`BACKWARD`), and Debezium Connect:

```bash
export DATAFORGE_LAKEHOUSE_PROJECT_ID="<PROJECT_ID>"
export DATAFORGE_LAKEHOUSE_REGION="us-central1"
export DATAFORGE_LAKEHOUSE_BUCKET="${DATAFORGE_LAKEHOUSE_PROJECT_ID}-dataforge-lakehouse-v2"

make lakehouse-up
```

Verify container health, connector status, schema compatibility, and loopback-only host bindings (zero `0.0.0.0` listeners on CDC ports):

```bash
docker compose --project-name dataforge-lakehouse -f deploy/lakehouse/compose.cloud.yaml ps
curl -fsS http://127.0.0.1:18083/connectors/dataforge-lakehouse-postgres/status
curl -fsS http://127.0.0.1:18081/config
ss -tlnp | grep -E ':(55433|19093|18081|18083)\b'
```

---

## 3. End-to-End CDC Smoke, BigLake DDL & dbt Gold SCD2 Build

1. Generate deterministic operational writes and drain Kafka into GCS Delta tables via Spark `availableNow` (creates the initial Delta logs before BigLake DDL registration):

```bash
python3 scripts/lakehouse_generate_load.py --seed 42 --orders 50 --customers 10
docker compose --project-name dataforge-lakehouse -f deploy/lakehouse/compose.cloud.yaml \
  --profile runner run --rm spark python scripts/lakehouse_cdc_run.py --once
```

2. Render `scripts/lakehouse_cdc_biglake_ddl.sql` in memory (never commit rendered SQL; Delta URIs must omit trailing `/*`) and create BigLake `DELTA_LAKE` external tables:

```bash
PROJECT_ID="${DATAFORGE_LAKEHOUSE_PROJECT_ID}" \
BUCKET="${DATAFORGE_LAKEHOUSE_BUCKET}" \
REGION="${DATAFORGE_LAKEHOUSE_REGION}" \
CONNECTION_ID="dataforge_lakehouse_v2" \
envsubst < scripts/lakehouse_cdc_biglake_ddl.sql | \
  bq query --project_id="${DATAFORGE_LAKEHOUSE_PROJECT_ID}" \
    --location="${DATAFORGE_LAKEHOUSE_REGION}" \
    --use_legacy_sql=false
```

3. Build dbt lakehouse staging and Gold `dim_customer` SCD2 under the `1 GiB` per-query billing guardrail (subsequent smoke cycles can use `make lakehouse-smoke` once the BigLake external tables exist):

```bash
DBT_DATAFORGE_MAX_BYTES_BILLED=1073741824 \
dbt build --project-dir dbt/dataforge \
  --target lakehouse \
  --vars '{"customer_scd2_source": "lakehouse"}'
```

---

## 4. Production Streaming Reliability Drills

Run these drills to verify crash recovery, DLQ quarantine/replay, live schema evolution, and WAL retention monitoring:

```bash
# 1. Kill-mid-batch recovery (post-commit SIGKILL -> checkpoint replay -> SHA-256 parity)
python3 scripts/lakehouse_kill_recovery_test.py \
  --seed 41 --orders 200 --order-prefix kill-drill

# 2. DLQ quarantine & idempotent operator replay
python3 scripts/lakehouse_replay_dlq.py inject-bad \
  --corrections-out deploy/lakehouse/_lakehouse_state/corrections.json \
  --receipt deploy/lakehouse/_lakehouse_state/dlq_inject.json
docker compose --project-name dataforge-lakehouse -f deploy/lakehouse/compose.cloud.yaml \
  --profile runner run --rm spark python scripts/lakehouse_cdc_run.py --once
docker compose --project-name dataforge-lakehouse -f deploy/lakehouse/compose.cloud.yaml \
  --profile runner run --rm spark python scripts/lakehouse_replay_dlq.py replay \
  --state-dir /var/lib/lakehouse_state \
  --corrections /var/lib/lakehouse_state/corrections.json

# 3. Live additive ALTER TABLE evolution (Postgres -> Schema Registry -> Delta -> BigLake)
python3 scripts/lakehouse_evolution_drill.py --mode all

# 4. PostgreSQL logical replication-slot WAL lag monitor (0 = healthy, non-zero = alert)
make slot-lag
```

---

## 5. Scale Benchmark (`1x` / `10x`) & Delta `OPTIMIZE`

Execute `run-load` on the VM host, then drain and measure inside the Spark runner container. Use distinct prefixes so `1x` and `10x` rows stay cleanly isolated:

```bash
# Baseline 1x sustained load (10 ev/s x 300s) + Spark drain
python3 scripts/lakehouse_scale_benchmark.py run-load \
  --label 1x --target-rate 10 --duration-seconds 300 --seed 101 \
  --order-prefix bench-1x \
  --receipt deploy/lakehouse/_lakehouse_state/load_1x.json
docker compose --project-name dataforge-lakehouse -f deploy/lakehouse/compose.cloud.yaml \
  --profile runner run --rm spark python scripts/lakehouse_scale_benchmark.py measure-spark \
  --load-receipt /var/lib/lakehouse_state/load_1x.json \
  --receipt /var/lib/lakehouse_state/spark_1x.json

# 10x sustained load (100 ev/s x 300s) + Spark drain + Delta OPTIMIZE compaction
python3 scripts/lakehouse_scale_benchmark.py run-load \
  --label 10x --target-rate 100 --duration-seconds 300 --seed 102 \
  --order-prefix bench-10x \
  --receipt deploy/lakehouse/_lakehouse_state/load_10x.json
docker compose --project-name dataforge-lakehouse -f deploy/lakehouse/compose.cloud.yaml \
  --profile runner run --rm spark python scripts/lakehouse_scale_benchmark.py measure-spark \
  --load-receipt /var/lib/lakehouse_state/load_10x.json \
  --run-optimize \
  --receipt /var/lib/lakehouse_state/spark_10x.json
```

Each `measure-spark` receipt reports achieved `events/s`, `commit_to_visible_ms` (`p50`/`p95`/`p99`), peak Kafka backlog lag, Delta Silver file counts/bytes before and after `OPTIMIZE`, and daily + per-1M-event unit economics.

---

## 6. Mandatory Teardown & Isolation Verification

1. Stop the VM Compose stack and disconnect:

```bash
make lakehouse-down
exit
```

2. Destroy all Terraform-managed lakehouse infrastructure from the operator workstation:

```bash
terraform -chdir=cloud/terraform/lakehouse destroy -var-file=/tmp/lakehouse.tfvars
```

3. Verify `NotFound` / `404` on every lakehouse resource and confirm unrelated project workloads remain untouched:

```bash
gcloud compute instances describe dataforge-lakehouse-v2 \
  --project="${DATAFORGE_LAKEHOUSE_PROJECT_ID}" --zone="${DATAFORGE_LAKEHOUSE_ZONE}"
gcloud storage buckets describe "gs://${DATAFORGE_LAKEHOUSE_BUCKET}"
for ds in lakehouse_bronze lakehouse_silver lakehouse_analytics; do
  bq show --project_id="${DATAFORGE_LAKEHOUSE_PROJECT_ID}" "${ds}"
done
bq show --connection --project_id="${DATAFORGE_LAKEHOUSE_PROJECT_ID}" \
  --location="${DATAFORGE_LAKEHOUSE_REGION}" dataforge_lakehouse_v2
gcloud compute networks describe dataforge-lakehouse-vpc \
  --project="${DATAFORGE_LAKEHOUSE_PROJECT_ID}"
gcloud iam service-accounts describe \
  "dataforge-lakehouse-v2@${DATAFORGE_LAKEHOUSE_PROJECT_ID}.iam.gserviceaccount.com" \
  --project="${DATAFORGE_LAKEHOUSE_PROJECT_ID}"
gcloud compute instances list --project="${DATAFORGE_LAKEHOUSE_PROJECT_ID}"
```
