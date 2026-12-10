# M7 X1 preflight — 2026-12-10

Read-only recheck completed after the 08:55–10:15 ICT soak window and before VM creation. No cloud resource changed during this preflight.

- Shared `CPUS_ALL_REGIONS`: limit 48 vCPU, usage 2, headroom 46; the 4-vCPU M7 VM requirement is met.
- Project SSH-key metadata hash still matches the expected value.
- No M7-purpose VM, disk, bucket, Artifact Registry repository, Cloud Run job, or Cloud Run service is present.
- The two previously approved M7 firewall rules are present and verified. IAP SSH is limited to the IAP source on TCP 22 at priority 900. The public-admin deny rule blocks TCP 22 and 3389 at priority 1000. Both target only the M7 network tag.
- The default VPC and primary/fallback zones are available.
- Read-only inventories succeeded for Compute, firewall rules, buckets, BigQuery datasets, Artifact Registry, Cloud Run, Compute resource policies, Scheduler, Monitoring, log metrics, and enabled services. Billing budget inventory remains unreadable and is optional under D1.
- The prior idle VM was deleted by the orchestrator at 16:51Z on 2026-12-09. Cumulative M7 use is 1 of 4 VM slots and about 0.13 of 12 VM-hours.
- No M5/M6 or retained/EXTERNAL resource was changed.

Sanitized structured receipt: [preflight_20261210.json](preflight_20261210.json).
