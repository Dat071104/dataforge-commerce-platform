# M0.2 GCP preflight

Collected: 2026-12-01 (ICT)
Project: dataforge-p7-lab-d0f725
Region: us-central1
Active project and region matched docs/cloud/target.json. The comparison source is docs/week9/evidence/af12-closeout-20261121.md and its linked read-only inventory.

## Current inventory

| Resource | Count | Names |
|---|---:|---|
| Buckets | 3 | dataforge-p7-lab-d0f725_cloudbuild, dataforge-p7-lab-d0f725-bronze, Terraform remote-state bucket (name kept private) |
| BigQuery datasets | 16 | dataforge_dq, dbt_scd2_proof_history, dbt_scd2_proof_input, dbt_weather_mini3, dbt_weather_mini3_full, dbt_week7, dbt_week7_full, gold, gold_weather_mini3, gold_week7, ops, pii_safe, restricted_pii, silver, staging, weather_mini3 |
| Cloud Run jobs | 4 | dataforge-week5-processor, dataforge-week7-dbt, dataforge-week7-weather-dbt, dataforge-week7-weather-ingest |
| Compute instances | 0 | none |
| Artifact Registry repositories | 2 | dataforge-week5, dataforge-week7 |
| Cloud Scheduler jobs (us-central1) | 0 | none |
| Alert policies | 7 | DataForge Airflow PIPELINE_DEADLINE_MISSED; DataForge Airflow PIPELINE_FAILED; DataForge W9 DQ heartbeat missing; DataForge W9 P1 DQ gate failure; DataForge W9 P1 schema drift; DataForge W9 P1 volume anomaly; DataForge Week-7 Mini3 Workflows FAILED |
| Enabled services | 42 | analyticshub.googleapis.com, artifactregistry.googleapis.com, backupdr.googleapis.com, bigquery.googleapis.com, bigqueryconnection.googleapis.com, bigquerydatapolicy.googleapis.com, bigquerydatatransfer.googleapis.com, bigquerymigration.googleapis.com, bigqueryreservation.googleapis.com, bigquerystorage.googleapis.com, billingbudgets.googleapis.com, cloudbilling.googleapis.com, cloudbuild.googleapis.com, cloudresourcemanager.googleapis.com, cloudscheduler.googleapis.com, cloudtrace.googleapis.com, compute.googleapis.com, containerregistry.googleapis.com, datacatalog.googleapis.com, dataform.googleapis.com, dataplex.googleapis.com, dataproc-control.googleapis.com, dataproc.googleapis.com, dataprocrm.googleapis.com, iam.googleapis.com, iamcredentials.googleapis.com, iap.googleapis.com, logging.googleapis.com, monitoring.googleapis.com, oslogin.googleapis.com, pubsub.googleapis.com, run.googleapis.com, secretmanager.googleapis.com, servicenetworking.googleapis.com, serviceusage.googleapis.com, storage-api.googleapis.com, storage-component.googleapis.com, storage.googleapis.com, sts.googleapis.com, telemetry.googleapis.com, workflowexecutions.googleapis.com, workflows.googleapis.com |

## Diff against AF12 close-out

| Category | Matches | Extra now | Missing now |
|---|---|---|---|
| BigQuery datasets | All 16 names match the 2026-11-21 inventory. | none | none |
| W9 alert policies | The three P1 policies are enabled; the heartbeat policy is disabled, matching close-out. | none | none |
| W9 drill and PR datasets | w9_drill and dbt_ci_pr_* remain absent, matching close-out. | none | none |
| Compute instances | 0 instances; AF10 VM remains absent. | none | none |
| Cloud Run jobs | none named in the W9 close-out baseline. | Four W5/W7 jobs are outside the close-out scope; the baseline did not list jobs, so this does not establish they were created later. | none identified by the baseline |
| Buckets | none named in the W9 close-out baseline. | Three current buckets are not enumerated in the baseline; their change date cannot be inferred. | none identified by the baseline |
| Artifact Registry repositories | none named in the W9 close-out baseline. | Two current repositories are outside its inventory; their change date cannot be inferred. | none identified by the baseline |
| Cloud Scheduler jobs | none named in the W9 close-out baseline. | Current count is 0; the baseline has no scheduler-job list, so no temporal comparison is possible. | none identified by the baseline |
| Other alert policies | none named in the W9 close-out baseline. | Three Airflow/W7 policies are outside its W9 scope. | none |
| Enabled services | no enabled-service baseline is recorded. | 42 currently enabled; the close-out does not enumerate services, so no temporal comparison is possible. | none identified by the baseline |

No differences were found in the named W9 datasets, the four retained W9 alert policies, or the documented W9 drill/PR-resource absence checks. The preflight did not query IAM bindings, service-account keys, secret values, or custom roles.

Commands: gcloud config list; gcloud services list --enabled; gcloud storage buckets list; bq ls --max_results=1000; gcloud run jobs list; gcloud compute instances list; gcloud artifacts repositories list; gcloud scheduler jobs list --location=us-central1; gcloud monitoring policies list.
Cost: 0 USD; read-only metadata listing only, no BigQuery query or resource write.
