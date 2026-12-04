locals {
  soak_secret_keys = toset([
    "fernet",
    "metadata_db_password",
    "admin_password",
    "source_db_password",
  ])
}

resource "google_secret_manager_secret" "soak" {
  for_each  = var.enable_foundation ? local.soak_secret_keys : toset([])
  project   = var.project_id
  secret_id = "m5-${var.run_token}-${replace(each.key, "_", "-")}"

  replication {
    auto {}
  }

  labels = local.common_labels

  depends_on = [google_project_service.soak]
}

resource "google_secret_manager_secret_version" "soak" {
  for_each = (
    var.enable_foundation && var.enable_secret_versions
    ? local.soak_secret_keys
    : toset([])
  )
  secret = google_secret_manager_secret.soak[each.key].id

  # Write-only payload stays out of Terraform state/output/logs.
  secret_data_wo         = var.airflow_secret_payloads[each.key]
  secret_data_wo_version = var.secret_data_version
  deletion_policy        = "DISABLE"
}

resource "google_secret_manager_secret_iam_member" "airflow_accessor" {
  for_each  = var.enable_iam && var.enable_foundation ? local.soak_secret_keys : toset([])
  project   = var.project_id
  secret_id = google_secret_manager_secret.soak[each.key].id
  role      = "roles/secretmanager.secretAccessor"
  member    = "serviceAccount:${google_service_account.airflow[0].email}"
}
