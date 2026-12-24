resource "google_cloud_run_v2_job" "weather" {
  count               = local.weather_job_active ? 1 : 0
  project             = var.project_id
  location            = var.region
  name                = "m5-weather-${var.run_token}"
  deletion_protection = false
  labels              = local.common_labels

  template {
    task_count  = 1
    parallelism = 1

    template {
      max_retries     = 1
      timeout         = "600s"
      service_account = google_service_account.weather[0].email

      containers {
        image = var.weather_image

        env {
          name  = "DATAFORGE_SOAK_BUCKET"
          value = google_storage_bucket.soak_data[0].name
        }
        env {
          name  = "DATAFORGE_SOAK_RAW_DATASET"
          value = "m_soak_raw"
        }
        env {
          name  = "DATAFORGE_SOAK_DQ_DATASET"
          value = "m_soak_dq"
        }
        env {
          name  = "DATAFORGE_SOAK_R_TIMESTAMP"
          value = local.r_timestamp
        }
        resources {
          limits = {
            cpu    = "1"
            memory = "1Gi"
          }
        }
      }
    }
  }

  depends_on = [
    google_project_service.soak,
    google_bigquery_dataset.soak,
    google_storage_bucket.soak_data,
  ]
}
