output "soak_dataset_ids" {
  description = "Created isolated M5 soak BigQuery dataset IDs."
  value       = [for ds in google_bigquery_dataset.soak : ds.dataset_id]
}

output "soak_data_bucket" {
  description = "Isolated M5 soak transport and backup GCS bucket name."
  value       = try(google_storage_bucket.soak_data[0].name, null)
}

output "soak_ar_repository" {
  description = "Isolated M5 Artifact Registry repository ID."
  value       = try(google_artifact_registry_repository.soak[0].repository_id, null)
}

output "soak_vm_self_link" {
  description = "Scheduled M5 soak VM self link."
  value       = try(google_compute_instance.soak_airflow[0].self_link, null)
}

output "soak_vm_internal_ip" {
  description = "Private IP only; no external IP is assigned."
  value       = try(google_compute_instance.soak_airflow[0].network_interface[0].network_ip, null)
}

output "soak_data_disk_self_link" {
  description = "40 GiB persistent pd-balanced data disk self link."
  value       = try(google_compute_disk.soak_data[0].self_link, null)
}

output "soak_schedule_policy_self_link" {
  description = "Finite 14-day Compute Engine instance schedule self link."
  value       = try(google_compute_resource_policy.soak_window[0].self_link, null)
}

output "soak_weather_job_name" {
  description = "Isolated M5 soak Cloud Run v2 job name."
  value       = try(google_cloud_run_v2_job.weather[0].name, null)
}

output "soak_secret_ids" {
  description = "Secret Manager resource IDs only; payloads are never output."
  value       = [for s in google_secret_manager_secret.soak : s.secret_id]
}

output "soak_vm_mode" {
  description = "Configured M5 soak VM mode ('build' for c1 or 'runtime' for c2/d) when VM is enabled."
  value       = var.enable_vm ? var.vm_mode : null
}

output "soak_ar_temp_writer_active" {
  description = "Whether the temporary repo-scoped AR writer IAM binding is active (true only in Stage c1)."
  value       = var.enable_iam && var.enable_foundation && var.temporary_ar_writer_enabled
}
