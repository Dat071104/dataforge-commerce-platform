resource "google_storage_bucket" "soak_data" {
  count                       = local.retained_containers_active ? 1 : 0
  project                     = var.project_id
  name                        = "${var.project_id}-dataforge-m5-${var.run_token}"
  location                    = var.region
  storage_class               = "STANDARD"
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  force_destroy               = false
  labels                      = local.common_labels

  soft_delete_policy {
    retention_duration_seconds = 604800 # 7 days
  }

  lifecycle_rule {
    condition {
      age = 21
    }
    action {
      type = "Delete"
    }
  }

  depends_on = [google_project_service.soak]
}

resource "google_artifact_registry_repository" "soak" {
  count         = local.foundation_active ? 1 : 0
  project       = var.project_id
  location      = var.region
  repository_id = "dataforge-m5-${var.run_token}"
  format        = "DOCKER"
  description   = "Isolated M5 soak repository for digest-pinned Airflow/dbt/weather images."
  labels        = local.common_labels

  depends_on = [google_project_service.soak]
}
