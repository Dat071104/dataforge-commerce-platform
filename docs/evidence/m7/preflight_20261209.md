# M7 cloud preflight — 2026-12-09

Read-only X1 inventory completed at 2026-12-09 16:26:52 UTC. No cloud resource was created or changed during preflight.

- Shared `CPUS_ALL_REGIONS`: limit 48 vCPU, usage 16, headroom 32. This exceeds the 4-vCPU M7 VM requirement.
- Project SSH metadata hash matches the expected preflight value.
- Project-level OS Login is disabled; no project metadata was changed. The approved VM will block project SSH keys and use IAP with an instance-scoped key.
- No existing M7-purpose VM, disk, bucket, Artifact Registry repository, Cloud Run job, or Cloud Run service was found.
- Both required M7 firewall rule names are free.
- The default VPC exists; the primary zone and all three approved fallback zones report `UP`.
- Read-only inventories succeeded for Compute instances, disks, firewall rules, buckets, BigQuery datasets (23), Artifact Registry repositories, Cloud Run jobs and services, Compute resource policies, Cloud Scheduler jobs, Monitoring policies, log metrics, and enabled services (45).
- Billing budget inventory was not readable from this session. No budget or API setting was changed.
- No M5/M6 resource was changed, labeled, started, stopped, or assigned IAM.

Structured sanitized receipt: [preflight_20261209.json](preflight_20261209.json). The receipt omits project identifiers, account names, IP addresses, and hostnames.
