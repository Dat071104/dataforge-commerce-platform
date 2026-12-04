output "soak_state_bucket_name" {
  description = "Dedicated GCS bucket for isolated M5 soak Terraform state."
  value       = google_storage_bucket.soak_state.name
}
