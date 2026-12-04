# M5 orchestrator architecture comparison

This note compares the three orchestration options evaluated for the DataForge 14-day production soak (M5):

1. **Scheduled-uptime VM (`e2-standard-2`, selected)** — dedicated `cloud/terraform/soak` deployment running Airflow 3.4.0 (`LocalExecutor`), dbt, and PostgreSQL 16 (metadata + OLTP commerce source) in Docker Compose on a 40 GiB persistent `pd-balanced` data disk.
2. **Always-on VM (`e2-standard-2`, 24/7)** — identical VM and disk topology without a Compute Engine instance start/stop schedule.
3. **Cloud Composer 3 / Managed Airflow** — Google-managed GKE/Airflow control plane plus separate Cloud SQL/storage for OLTP source simulation (not deployed).

## Cost and resource comparison (us-central1, 14-day soak)

| Dimension | Scheduled-uptime VM (Selected) | Always-on VM | Cloud Composer (Reference) |
|---|---|---|---|
| Compute runtime | 3 h/day (`08:15`–`11:15` ICT) + 4 h `STOP` backstop | 24 h/day | Managed environment + Cloud SQL/VM for PG16 source |
| Compute cost/day | **$0.201/day** (`3 h × $0.06701142/h`) | $1.608/day (`24 h × $0.06701142/h`) | Substantially higher regional minimum environment cost (plus separate OLTP PG16 host) |
| Persistent disk (60 GiB `pd-balanced`) | **$0.197/day** (bills 24/7 even when stopped) | $0.197/day | Managed storage + Cloud SQL disk |
| Cloud NAT + IP | **$0.154/day** + $0.045/GiB (bills 24/7 even when stopped) | $0.154/day + traffic | Managed networking / NAT |
| BigQuery + GCS + Cloud Run weather + ops | ~$0.27–$0.39/day | ~$0.27–$0.39/day | Same data plane + Composer overhead |
| **14-day soak forecast (excl. setup)** | **~$12–$13 (~$0.85–$0.95/day)** | **~$31–$33 (~$2.25–$2.35/day)** | Highest monthly floor; unjustified for one 09:00 daily DAG |

Prices follow the primary Google Cloud `us-central1` rates cited in [cost_design.md](cost_design.md). Stopping the VM eliminates ~87.5% of compute cost ($1.608/day → $0.201/day), whereas attached `pd-balanced` disks and Cloud NAT remain billed 24/7 until teardown.

## Operational and reliability trade-offs

| Criterion | Scheduled-uptime VM | Always-on VM | Cloud Composer |
|---|---|---|---|
| Daily 09:00 ICT DAG window | Starts `08:15`, runs `09:00`, SLO `10:00`, drains by `11:00`, stops `11:15` | Always awake | Always awake |
| Durable OLTP source + Airflow state | Preserved across daily stops on 40 GiB `pd-balanced` disk (`instance_termination_action = STOP`) | Preserved on local/data disk | Requires extra VM or Cloud SQL for PG16 source |
| Missed-schedule / stuck-run protection | 4-hour `max_run_duration` (`STOP`) + external Cloud Monitoring dead-man alert aligned to window | External monitoring only | Managed workers, higher idle burn |
| Network & identity posture | Private VPC, no external IP, IAP-only SSH/UI, OS Login + `block-project-ssh-keys`, attached least-privilege SA | Same | Shared managed control plane |
| Off-hours alert hygiene | M5.1 uses a 26 h absence threshold + explicit disable at E; **planned (M5.3):** window-gated dead-man alignment while VM is stopped | N/A | N/A |
| Setup & teardown speed | Single isolated Terraform root (`cloud/terraform/soak`) + `soak_backend`; fast exact-name teardown at D14 | Same | Slow environment create/delete (15–30+ min) |

## Decision

DataForge M5 uses the **scheduled-uptime `e2-standard-2` VM** with:
- A finite 14-day `google_compute_resource_policy` (`m5-<token>-window`, default `enable_schedule = false` until Stage (d) activation) granted narrowly via instance-scoped `m5ScheduleStartStop<token>` to the Compute Engine Service Agent.
- A 4-hour per-start `max_run_duration` with `instance_termination_action = "STOP"` (replacing Week 7's 120-hour `DELETE` action so PG16 and Airflow metadata survive daily stops).
- Explicit staged provisioning (`cloud/terraform/soak`): Stage (a) state backend (`PREVENT`), Stage (b) inactive foundation only (datasets, bucket, AR repo, SAs, least-privilege IAM, Secret Manager shells/versions), Stage (c) inactive runtime (`enable_vm`/`enable_weather_job` with verified non-placeholder `@sha256` digests, `enable_schedule = false`, `airflow_dag_enabled = false`, `enable_alert_policies = false`; VM `desired_status` stays unset so initial apply boots once cleanly for bounded smoke and avoids schedule drift, then stops explicitly or at the 4-hour `STOP` backstop), and Stage (d) activation (finalize T0/E/R, enable alerts, attach schedule, unpause DAG).
- `lifecycle { prevent_destroy = true }` on `m_soak_*` datasets and the 40 GiB persistent data disk plus machine-checked plan JSON guards (`scripts/m5_check_plan_safety.py`), removed only at authorized closeout after snapshot/evidence verification.
- Explicit teardown of VM, disks, NAT, schedule, secrets, and alerts at D14 (`E + closeout`), keeping only accepted TTL datasets pending M8 review.
