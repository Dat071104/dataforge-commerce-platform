# M3 Cloud Preflight Summary (2026-12-03 ICT)

Read-only inventory captured before creating any M3 cloud resources, using the isolated DataForge gcloud configuration and target metadata from `docs/cloud/target.json`.

## Verified baseline state

- **Region:** `us-central1`
- **Existing BigQuery datasets (16, protected read-only):** `dataforge_dq`, `dbt_scd2_proof_history`, `dbt_scd2_proof_input`, `dbt_weather_mini3`, `dbt_weather_mini3_full`, `dbt_week7`, `dbt_week7_full`, `gold`, `gold_weather_mini3`, `gold_week7`, `ops`, `pii_safe`, `restricted_pii`, `silver`, `staging`, `weather_mini3`. `m3_dev` was absent at preflight.
- **Existing Cloud Storage buckets (3, protected read-only):** bronze, Terraform state, and Cloud Build buckets (`us-central1` / `US`).
- **Compute Engine / Networking / Schedules:** 0 instances, 0 persistent disks (unfiltered listing), 0 resource policies, 0 Cloud Scheduler jobs, 4 default firewall rules unchanged (`default-allow-icmp`, `default-allow-internal`, `default-allow-rdp`, `default-allow-ssh`), and `project-info` common metadata `ssh-keys` absent (`[]`). Historical M2 compute instances, disks, and tagged firewall rules confirmed absent by both unfiltered and exact-name filters.
- **Enabled APIs:** 42 services enabled, including BigQuery, BigQuery Storage, BigQuery DataPolicy, Cloud Storage, Compute Engine, IAP, and Data Catalog (`1` existing policy-tag taxonomy in `us-central1` with 4 tags).
- **Cloud Run / Artifact Registry / Monitoring:** 4 historical finite Cloud Run jobs, 2 Artifact Registry repositories, 7 alerting policies, and 8 log-based metrics unchanged.
