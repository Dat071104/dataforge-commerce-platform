resource "google_service_account" "airflow" {
  count        = var.enable_foundation ? 1 : 0
  project      = var.project_id
  account_id   = "dataforge-m5-airflow-${var.run_token}"
  display_name = "DataForge M5 soak Airflow runtime"
  description  = "Attached runtime identity for the scheduled M5 soak Airflow/dbt VM."

  depends_on = [google_project_service.soak]
}

resource "google_service_account" "weather" {
  count        = var.enable_foundation ? 1 : 0
  project      = var.project_id
  account_id   = "dataforge-m5-weather-${var.run_token}"
  display_name = "DataForge M5 soak weather Cloud Run job"
  description  = "Attached runtime identity for the isolated M5 soak weather Cloud Run job."

  depends_on = [google_project_service.soak]
}

# Dataset-scoped permissions: Airflow writes all 4 m_soak_* datasets; weather writes only raw and dq.
resource "google_bigquery_dataset_iam_member" "airflow_datasets" {
  for_each   = var.enable_iam && var.enable_foundation ? local.soak_datasets : {}
  project    = var.project_id
  dataset_id = google_bigquery_dataset.soak[each.key].dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${google_service_account.airflow[0].email}"
}

resource "google_bigquery_dataset_iam_member" "weather_datasets" {
  for_each   = var.enable_iam && var.enable_foundation ? toset(["m_soak_raw", "m_soak_dq"]) : toset([])
  project    = var.project_id
  dataset_id = google_bigquery_dataset.soak[each.value].dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${google_service_account.weather[0].email}"
}

# Enumerated PR scratch datasets for verified existing W9 CI principal only.
resource "google_bigquery_dataset_iam_member" "ci_pr_datasets" {
  for_each = (
    var.enable_iam && var.enable_foundation && var.w9_ci_service_account_email != null
    ? toset(var.ci_pr_dataset_ids)
    : toset([])
  )
  project    = var.project_id
  dataset_id = google_bigquery_dataset.ci_pr[each.value].dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${var.w9_ci_service_account_email}"
}

# Bucket-scoped create-only + read object roles on the new M5 transport bucket only (no object delete/overwrite).
resource "google_storage_bucket_iam_member" "airflow_bucket_object_creator" {
  count  = var.enable_iam && var.enable_foundation ? 1 : 0
  bucket = google_storage_bucket.soak_data[0].name
  role   = "roles/storage.objectCreator"
  member = "serviceAccount:${google_service_account.airflow[0].email}"
}

resource "google_storage_bucket_iam_member" "airflow_bucket_object_viewer" {
  count  = var.enable_iam && var.enable_foundation ? 1 : 0
  bucket = google_storage_bucket.soak_data[0].name
  role   = "roles/storage.objectViewer"
  member = "serviceAccount:${google_service_account.airflow[0].email}"
}

resource "google_storage_bucket_iam_member" "weather_bucket_object_creator" {
  count  = var.enable_iam && var.enable_foundation ? 1 : 0
  bucket = google_storage_bucket.soak_data[0].name
  role   = "roles/storage.objectCreator"
  member = "serviceAccount:${google_service_account.weather[0].email}"
}

resource "google_storage_bucket_iam_member" "weather_bucket_object_viewer" {
  count  = var.enable_iam && var.enable_foundation ? 1 : 0
  bucket = google_storage_bucket.soak_data[0].name
  role   = "roles/storage.objectViewer"
  member = "serviceAccount:${google_service_account.weather[0].email}"
}

# Artifact Registry reader (plus temporary repo-scoped writer during VM image build).
resource "google_artifact_registry_repository_iam_member" "airflow_ar_reader" {
  count      = var.enable_iam && var.enable_foundation ? 1 : 0
  project    = var.project_id
  location   = var.region
  repository = google_artifact_registry_repository.soak[0].repository_id
  role       = "roles/artifactregistry.reader"
  member     = "serviceAccount:${google_service_account.airflow[0].email}"
}

resource "google_artifact_registry_repository_iam_member" "airflow_ar_temp_writer" {
  count      = var.enable_iam && var.enable_foundation && var.temporary_ar_writer_enabled ? 1 : 0
  project    = var.project_id
  location   = var.region
  repository = google_artifact_registry_repository.soak[0].repository_id
  role       = "roles/artifactregistry.writer"
  member     = "serviceAccount:${google_service_account.airflow[0].email}"
}

# Cloud Run job execution scoped strictly to the new M5 weather job (Part X.5 least privilege).
resource "google_project_iam_custom_role" "weather_job_runner" {
  count       = var.enable_iam && var.enable_weather_job ? 1 : 0
  project     = var.project_id
  role_id     = "m5WeatherRun${var.run_token}"
  title       = "DataForge M5 weather job runner"
  description = "Allows running the soak weather Cloud Run job and reading execution status only."
  permissions = concat(
    [
      "run.jobs.run",
      "run.executions.get",
      "run.executions.list",
      "run.operations.get",
    ],
    var.enable_weather_overrides_for_drill ? ["run.jobs.runWithOverrides"] : [],
  )
  stage = "GA"
}

resource "google_cloud_run_v2_job_iam_member" "airflow_run_weather" {
  count    = var.enable_iam && var.enable_weather_job ? 1 : 0
  project  = var.project_id
  location = var.region
  name     = google_cloud_run_v2_job.weather[0].name
  role     = google_project_iam_custom_role.weather_job_runner[0].name
  member   = "serviceAccount:${google_service_account.airflow[0].email}"
}

# Minimal project-scoped runtime permissions where BigQuery/Logging/Monitoring require project binding.
resource "google_project_iam_member" "airflow_job_user" {
  count   = var.enable_iam && var.enable_foundation ? 1 : 0
  project = var.project_id
  role    = "roles/bigquery.jobUser"
  member  = "serviceAccount:${google_service_account.airflow[0].email}"
}

resource "google_project_iam_member" "weather_job_user" {
  count   = var.enable_iam && var.enable_foundation ? 1 : 0
  project = var.project_id
  role    = "roles/bigquery.jobUser"
  member  = "serviceAccount:${google_service_account.weather[0].email}"
}

resource "google_project_iam_member" "airflow_log_writer" {
  count   = var.enable_iam && var.enable_foundation ? 1 : 0
  project = var.project_id
  role    = "roles/logging.logWriter"
  member  = "serviceAccount:${google_service_account.airflow[0].email}"
}

resource "google_project_iam_member" "weather_log_writer" {
  count   = var.enable_iam && var.enable_foundation ? 1 : 0
  project = var.project_id
  role    = "roles/logging.logWriter"
  member  = "serviceAccount:${google_service_account.weather[0].email}"
}

resource "google_project_iam_member" "airflow_metric_writer" {
  count   = var.enable_iam && var.enable_foundation ? 1 : 0
  project = var.project_id
  role    = "roles/monitoring.metricWriter"
  member  = "serviceAccount:${google_service_account.airflow[0].email}"
}

resource "google_project_iam_member" "weather_metric_writer" {
  count   = var.enable_iam && var.enable_foundation ? 1 : 0
  project = var.project_id
  role    = "roles/monitoring.metricWriter"
  member  = "serviceAccount:${google_service_account.weather[0].email}"
}

# Custom instance-scoped start/stop role for Compute Engine Service Agent.
resource "google_project_iam_custom_role" "schedule_start_stop" {
  count       = var.enable_iam && var.enable_vm ? 1 : 0
  project     = var.project_id
  role_id     = "m5ScheduleStartStop${var.run_token}"
  title       = "DataForge M5 schedule start/stop"
  description = "Allows Compute Engine Service Agent only to start and stop the bound M5 soak VM."
  permissions = ["compute.instances.start", "compute.instances.stop"]
  stage       = "GA"
}

resource "google_compute_instance_iam_member" "schedule_service_agent" {
  count         = var.enable_iam && var.enable_vm ? 1 : 0
  project       = var.project_id
  zone          = var.zone
  instance_name = google_compute_instance.soak_airflow[0].name
  role          = google_project_iam_custom_role.schedule_start_stop[0].name
  member        = "serviceAccount:service-${data.google_project.target.number}@compute-system.iam.gserviceaccount.com"
}
