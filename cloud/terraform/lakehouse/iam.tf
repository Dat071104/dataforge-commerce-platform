resource "google_service_account" "lakehouse" {
  project      = var.project_id
  account_id   = local.service_account_id
  display_name = "DataForge Lakehouse v2 VM"
  description  = "Least-privilege runtime identity for the ephemeral lakehouse spike VM."
}

resource "google_storage_bucket_iam_member" "vm_object_admin" {
  bucket = google_storage_bucket.lakehouse.name
  role   = "roles/storage.objectAdmin"
  member = "serviceAccount:${google_service_account.lakehouse.email}"
}

resource "google_storage_bucket_iam_member" "connection_object_viewer" {
  bucket = google_storage_bucket.lakehouse.name
  role   = "roles/storage.objectViewer"
  member = "serviceAccount:${google_bigquery_connection.lakehouse.cloud_resource[0].service_account_id}"
}

resource "google_project_iam_member" "vm_bigquery_job_user" {
  project = var.project_id
  role    = "roles/bigquery.jobUser"
  member  = "serviceAccount:${google_service_account.lakehouse.email}"
}

resource "google_bigquery_dataset_iam_member" "vm_data_editor" {
  for_each   = google_bigquery_dataset.lakehouse
  project    = var.project_id
  dataset_id = each.value.dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${google_service_account.lakehouse.email}"
}

resource "google_bigquery_dataset_iam_member" "vm_data_viewer" {
  for_each   = google_bigquery_dataset.lakehouse
  project    = var.project_id
  dataset_id = each.value.dataset_id
  role       = "roles/bigquery.dataViewer"
  member     = "serviceAccount:${google_service_account.lakehouse.email}"
}

resource "google_bigquery_connection_iam_member" "vm_connection_user" {
  project       = var.project_id
  location      = var.region
  connection_id = google_bigquery_connection.lakehouse.connection_id
  role          = "roles/bigquery.connectionUser"
  member        = "serviceAccount:${google_service_account.lakehouse.email}"
}
