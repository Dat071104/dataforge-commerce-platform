# M6 Cloud Preflight Summary (2026-12-08 ICT)

Read-only inventory captured before creating any M6 cloud resources, using the isolated DataForge gcloud configuration and target metadata from `docs/cloud/target.json`.

## Verified baseline state

- **Region:** `us-central1`
- **Quota headroom:**
  - `CPUS_ALL_REGIONS`: `0.0 / 48.0` used (48 vCPU free)
  - `us-central1` `CPUS`: `0.0 / 200.0`
  - `us-central1` `N2_CPUS`: `0.0 / 200.0`
  - `us-central1` `E2_CPUS`: `0.0 / 24.0`
  - `us-central1` `SSD_TOTAL_GB`: `60.0 / 500.0` (440 GiB headroom)
  - `us-central1` `IN_USE_ADDRESSES`: `0.0 / 8.0`
  - `FIREWALLS` (project): `6.0 / 100.0`
- **M6 resources (`purpose=m6-perf` / `m6_perf`):** 0 instances, 0 disks, 0 firewall rules, 0 BigQuery datasets.
- **Compute instances & disks (existing M5 and EXTERNAL resources):** 1 M5 soak VM (`TERMINATED`), 2 M5 persistent disks, 2 M5 firewall rules, 1 M5 resource policy, 1 M5 Cloud Run job, 1 M5 Artifact Registry repository, 2 M5 buckets, 3 M5 log metrics, and 3 M5 alert policies. Three EXTERNAL instances (`TERMINATED`), 3 EXTERNAL disks, and 1 EXTERNAL bucket. All were read-only inventory and excluded from M6 accounting.
- **Project metadata:** `enable-oslogin` unset; project `ssh-keys` has 2 lines (`sha256` prefix `88a2ffe3f6141bfc`), recorded as baseline to verify no mutation during M6.
- **Firewall rules (6):** 4 default VPC rules and 2 M5-tagged rules.
- **BigQuery datasets (22):** 16 legacy/baseline datasets (`dataforge_dq`, `dbt_*`, `gold*`, `ops`, `pii_safe`, `restricted_pii`, `silver`, `staging`, `weather_mini3`), `m3_dev` (`phase=m3`), `dbt_ci_pr_77` (`phase=m5`), and 4 `m_soak_*` datasets (`phase=m5`).
- **Cloud Storage buckets (7):** bronze, tfstate, cloudbuild, M3 bucket, 2 M5 soak buckets, and 1 EXTERNAL bucket.
- **Cloud Run / Artifact Registry / Monitoring / APIs:** 5 Cloud Run jobs (4 Week 5/7 + 1 M5), 3 AR repos (2 Week 5/7 + 1 M5), 0 Cloud Scheduler jobs, 2 compute resource policies (`default-schedule-1`, `m5-m5soak01-window`), 11 log-based metrics, 10 alerting policies (9 enabled, 1 disabled), 45 enabled APIs.
