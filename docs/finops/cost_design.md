# M-Plan cost design and forecast

## Decision and safety net

D1 sets no hard spending cap. The USD 10 operational target in `docs/cloud/target.json` is informational, not a cap. The existing `week7_ops` C2 budget alert is the baseline safety net, and M5 adds an isolated alerts-only `m5-<token>-forecast` budget (USD 25 informational threshold across T0..R, `phase=m5` label filter) where billing permissions permit. Neither budget acts as an automatic spend shutoff.

Cost controls: use `m3_dev` and `m_soak_*` only for M-Plan work; set default table/dataset expirations on new datasets; partition and cluster large facts; use `maximum_bytes_billed` (50 GiB/query) and dry-runs; use `insert_overwrite` for bounded incremental work; keep Spark and streaming labs in Docker; schedule recurring resources only for their needed windows and document an end date and teardown; never change expiry or write to retained W5/W7/W9 datasets or buckets.

## Official unit prices

USD prices for `us-central1` where the service is regional. Free allowances and shared credits are ignored in forecasts.

| Service | Unit price used | Official source |
|---|---|---|
| BigQuery on-demand analysis | $6.25/TiB after the first 1 TiB/account/month | [BigQuery pricing](https://cloud.google.com/bigquery/pricing) |
| BigQuery active logical storage | $0.000031507/GiB-hour ($0.023/GiB-month) | [BigQuery pricing](https://cloud.google.com/bigquery/pricing) |
| Cloud Storage Standard, regional us-central1 | $0.000027397/GiB-hour ($0.020/GiB-month) | [Cloud Storage pricing](https://cloud.google.com/storage/pricing) |
| Compute Engine `e2-standard-2` (2 vCPU, 8 GiB, us-central1) | $0.06701142/hour while `RUNNING` | [Compute Engine pricing](https://cloud.google.com/products/compute/pricing/general-purpose) |
| Compute Engine `pd-balanced` persistent disk | $0.10/GiB-month (730 h/month), billed continuously while attached or unattached | [Block storage pricing](https://cloud.google.com/products/block-storage) |
| Cloud NAT gateway + external NAT IP | $0.0014/hour gateway + $0.005/hour IP + $0.045/GiB processed, billed while provisioned | [Cloud NAT pricing](https://cloud.google.com/nat/pricing) |
| Cloud Run Jobs, Tier 1 | $0.000018/vCPU-second + $0.000002/GiB-second | [Cloud Run pricing](https://cloud.google.com/run/pricing) |
| Cloud Logging / Monitoring ingestion | $0.50/GiB logs; metric/alert allowances per tier | [Cloud Observability pricing](https://cloud.google.com/products/observability/pricing?hl=en) |
| Pub/Sub throughput (reference only; M7 cloud use is none) | $40/TiB after the first 10 GiB/account/month | [Pub/Sub pricing](https://cloud.google.com/pubsub/pricing?hl=en) |

## M5 14-day soak working forecast (updated 2026-12-04)

M5 uses one scheduled `e2-standard-2` VM (`dataforge-m5-airflow-<token>`) with a 20 GiB `pd-balanced` boot disk and a 40 GiB `pd-balanced` persistent data disk (hosting PG16 metadata and source commerce DBs), private VPC/NAT (no external VM IP), and a 3-hour/day ICT window (`08:15`–`11:15`, with a 4-hour `STOP` per-start `max_run_duration` backstop).

**Stopped-VM cost behavior:** Stopping the VM halts per-second `e2-standard-2` compute billing, **but the 60 GiB `pd-balanced` disks and the provisioned Cloud NAT gateway/IP continue billing 24 hours/day** until deleted at closeout.

| M5 soak component | Working daily estimate (USD) | Notes |
|---|---:|---|
| `e2-standard-2` compute (3 h/day × $0.06701142/h) | $0.201 | Compute only; always-on (24 h/day) would be $1.608/day |
| 60 GiB `pd-balanced` (20 GiB boot + 40 GiB data @ $0.10/GiB-mo) | $0.197 | **Continues billing 24/7 while VM is stopped** |
| Cloud NAT gateway + IP (24 h × $0.0064/h + ~0.5 GiB/day traffic) | $0.154 + traffic | **Continues billing 24/7 while VM is stopped** ($0.045/GiB) |
| BigQuery on-demand queries (20 GiB/day / 1024 × $6.25/TiB) | $0.122 | Capped by 50 GiB/query `maximum_bytes_billed` and partition filters |
| Small GCS/BQ/AR storage, Cloud Run weather job, logs/metrics allowance | ~$0.150 | Validated daily against observed usage; not a flat service quote |
| **Daily scheduled soak forecast** | **~$0.85–$0.95/day** | **~$12–$13 over 14 scheduled days** |
| One-time setup, smoke runs, and initial image/seed build | $2.00–$4.00 | Up to ~12 extra VM hours + bounded BQ reads |
| **Total M5 forecast (setup + 14-day soak)** | **~$15–$20** | Estimate only; not an invoice or spending cap |

## Phase levers and scenario forecast

Assumptions: 720 hours per 30-day month; M3/M4/M6/M8 model bounded queries and storage without relying on shared free allowances; M5 reflects the updated scheduled-VM soak architecture above; M7 is local-only per the phase map. Prices are gross list-price estimates; existing account usage, taxes, unmeasured egress, and EXTERNAL workloads are excluded.

| Phase | Cost lever and reason | Modeled usage and estimate |
|---|---|---:|
| M3 | TTL `m3_dev`; partition/cluster facts and bound each query with `maximum_bytes_billed`. | 10 GiB BigQuery storage + 100 GiB scans + 5 GiB GCS for 30 days: $0.936 |
| M4 | Use partitioned `insert_overwrite`; cap backfill windows and dry-run large scans. Actual measured-component closeout estimate: $1.189 (`docs/evidence/m4/cost_estimate.json`). | Bounded VM + 13.84 GiB non-parent BQ scans + minimal GCS creates: $1.189 |
| M5 | Scheduled `e2-standard-2` VM (3 h/day), 4 h `STOP` backstop, finite 14-day schedule, 60 GiB `pd-balanced` + NAT retained during stopped hours, 21-day TTL datasets/bucket, teardown at D14. | Setup ($2–$4) + 14 days × ~$0.85–$0.95/day: ~$15–$20 |
| M6 | Run Spark in Docker; use BigQuery dry-runs, partition filters, and `maximum_bytes_billed` for warehouse tests. | 10 GiB BigQuery storage + 100 GiB scans + 5 GiB GCS for 30 days: $0.936 |
| M7 | Keep Kafka, Schema Registry, Flink, and Pub/Sub exercises local; the phase map lists no cloud use. | No cloud resources modeled: $0.000 |
| M8 | Finalize soak closeout report, verify bounded restore samples on `m_soak_*`, then tear down VM, disks, NAT, schedules, secrets, and alerts. | Half-month storage/scans + 5 GiB logs + teardown: ~$2.968 |

### Forecast limits

All estimates exclude invoice taxes, credits/discounts, and any pre-existing EXTERNAL workloads in the shared project. Own-job BigQuery usage ledgers deduplicate job IDs and exclude `SCRIPT`-parent double counting while retaining failed queries. Actual GCP billing remains unverified until an invoice or billing export is inspected.
