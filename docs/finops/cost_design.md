# M-Plan cost design and forecast

## Decision and safety net

D1 sets no hard spending cap. The USD 10 operational target in `docs/cloud/target.json` is informational, not a cap. The existing `week7_ops` C2 budget alert is the safety net; it does not replace phase-level cost controls or act as a hard stop ([Week 7 ops record](../cloud/week7/ops/README.md)).

Cost controls: use `m3_dev` and `m_soak_*` only for M-Plan work; set default table/dataset expirations on new datasets; partition and cluster large facts; use `maximum_bytes_billed` and dry-runs; use `insert_overwrite` for bounded incremental work; keep Spark and streaming labs in Docker; schedule recurring resources only for their needed windows and document an end date and teardown; never change expiry or write to retained W5/W7/W9 datasets or buckets.

## Official unit prices

USD prices for `us-central1` where the service is regional. Pages were accessed 2026-12-01 (ICT). The forecast does not assume free allowances.

| Service | Unit price used | Official source |
|---|---:|---|
| BigQuery on-demand analysis | $6.25/TiB after the first 1 TiB/account/month | [BigQuery pricing](https://cloud.google.com/bigquery/pricing) — accessed 2026-12-01 ICT |
| BigQuery active logical storage | $0.000031507/GiB-hour; first 10 GiB/month free (ignored in forecast) | [BigQuery pricing](https://cloud.google.com/bigquery/pricing) — accessed 2026-12-01 ICT |
| Cloud Storage Standard, regional us-central1 | $0.000027397/GiB-hour | [Cloud Storage pricing](https://cloud.google.com/storage/pricing) — accessed 2026-12-01 ICT |
| Cloud Run Jobs, Tier 1 | $0.000018/vCPU-second + $0.000002/GiB-second; free tier ignored | [Cloud Run pricing](https://cloud.google.com/run/pricing) — accessed 2026-12-01 ICT |
| Cloud Scheduler | $0.10/job/31 days; 3 jobs/account/month free (ignored in forecast) | [Cloud Scheduler pricing](https://cloud.google.com/scheduler/pricing) — accessed 2026-12-01 ICT |
| Cloud Logging ingestion | $0.50/GiB; first 50 GiB/project/month free (ignored in forecast) | [Cloud Observability pricing](https://cloud.google.com/products/observability/pricing?hl=en) — accessed 2026-12-01 ICT |
| Pub/Sub throughput (reference only; M7 cloud use is none) | $40/TiB after the first 10 GiB/account/month | [Pub/Sub pricing](https://cloud.google.com/pubsub/pricing?hl=en) — accessed 2026-12-01 ICT |
| Compute Engine VM (not modeled; Airflow VM is off) | TO VERIFY (https://cloud.google.com/products/compute/pricing/general-purpose); the official detail page timed out when opened on 2026-12-01 ICT. | [Compute Engine pricing](https://cloud.google.com/products/compute/pricing/general-purpose) — accessed 2026-12-01 ICT |

## Phase levers and scenario forecast

Assumptions: 720 hours per 30-day month and 360 hours for a half-month; 10 GiB active BigQuery storage and 5 GiB Standard Cloud Storage per modeled phase; M3 scans 100 GiB, M4 200 GiB, M5 50 GiB, M6 100 GiB, and M8 50 GiB. M5 models one Cloud Scheduler job for 31 days plus 30 Cloud Run job runs of 10 minutes each at 1 vCPU/1 GiB. M8 models 5 GiB of logs at the full listed rate, without relying on the project free allotment. M7 is local-only per the phase map. Prices are gross list-price estimates; existing account usage, taxes, egress, Artifact Registry image growth, and unmodeled services are excluded.

| Phase | Cost lever and reason | Modeled usage and estimate |
|---|---|---:|
| M3 | TTL `m3_dev`; partition/cluster facts and bound each query with `maximum_bytes_billed`. | 10 GiB BigQuery storage + 100 GiB scans + 5 GiB GCS for 30 days: $0.936. |
| M4 | Use partitioned `insert_overwrite`; cap backfill windows and dry-run large scans. | 10 GiB BigQuery storage + 200 GiB scans + 5 GiB GCS for 30 days: $1.546. |
| M5 | Minimize scheduled uptime; one bounded job schedule, finite Cloud Run execution, end date, and teardown. No VM is modeled. | 10 GiB BigQuery storage + 50 GiB scans + 5 GiB GCS + 30 × 10-minute (1 vCPU/1 GiB) Cloud Run jobs + one Scheduler job: $1.091. |
| M6 | Run Spark in Docker; use BigQuery dry-runs, partition filters, and `maximum_bytes_billed` for warehouse tests. | 10 GiB BigQuery storage + 100 GiB scans + 5 GiB GCS for 30 days: $0.936. |
| M7 | Keep Kafka, Schema Registry, Flink, and Pub/Sub exercises local; the phase map lists no cloud use. | No cloud resources modeled: $0.000. If Pub/Sub is moved to GCP, use the cited $40/TiB rate and reassess. |
| M8 | Use short retention for new `m_soak_*` datasets and buckets; restore only bounded samples, then teardown. | 10 GiB BigQuery storage + 50 GiB scans + 5 GiB GCS for half a month + 5 GiB logs at full list price: $2.968. |
| **Total modeled M3–M8** | **Scenario estimate only; not a budget cap or invoice.** | **≈$7.48** |

### Forecast limits

The scenario assumes one phase at a time and TTL/teardown prevent storage carryover. If data remains longer, query scans exceed the stated GiB, or a managed VM/Composer/Dataproc resource is enabled, recalculate before that phase. Compute Engine is excluded until its exact regional rate and duration are verified. A future M-Plan resource or query must use its own preflight, price source, bytes-billed receipt, and teardown evidence. Actual billing has not been inferred from these estimates.
