output "bucket_name" {
  description = "Dedicated lakehouse GCS bucket name."
  value       = google_storage_bucket.lakehouse.name
}

output "bucket_uri" {
  description = "Dedicated lakehouse GCS bucket URI."
  value       = "gs://${google_storage_bucket.lakehouse.name}"
}

output "dataset_ids" {
  description = "BigQuery datasets owned by the lakehouse spike."
  value       = [for dataset in google_bigquery_dataset.lakehouse : dataset.dataset_id]
}

output "biglake_connection_id" {
  description = "BigLake connection identifier."
  value       = google_bigquery_connection.lakehouse.connection_id
}

output "biglake_connection_service_account" {
  description = "GCP-managed service account used by the BigLake connection."
  value       = google_bigquery_connection.lakehouse.cloud_resource[0].service_account_id
}

output "vpc_name" {
  description = "Dedicated custom-mode VPC name."
  value       = google_compute_network.lakehouse.name
}

output "vm_name" {
  description = "Ephemeral lakehouse VM name."
  value       = google_compute_instance.lakehouse.name
}

output "vm_zone" {
  description = "Ephemeral lakehouse VM zone."
  value       = google_compute_instance.lakehouse.zone
}

output "vm_service_account_email" {
  description = "Least-privilege runtime service account attached to the VM."
  value       = google_service_account.lakehouse.email
}
