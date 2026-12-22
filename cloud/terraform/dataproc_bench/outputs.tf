output "cluster_name" {
  description = "Name of the isolated ephemeral Dataproc benchmark cluster."
  value       = google_dataproc_cluster.skew_bench.name
}

output "region" {
  description = "Region of the ephemeral benchmark cluster."
  value       = var.region
}

output "zone" {
  description = "Zone of the ephemeral benchmark cluster."
  value       = var.zone
}

output "service_account_email" {
  description = "Least-privilege Dataproc worker service account email."
  value       = google_service_account.dataproc_worker.email
}

output "staging_bucket" {
  description = "Isolated benchmark staging bucket name."
  value       = google_storage_bucket.staging.name
}

output "staging_uri" {
  description = "Isolated benchmark staging bucket GCS URI."
  value       = "gs://${google_storage_bucket.staging.name}"
}

output "code_uri" {
  description = "GCS prefix where benchmark job modules are uploaded."
  value       = "gs://${google_storage_bucket.staging.name}/code"
}

output "input_uri" {
  description = "GCS prefix where deterministic Parquet benchmark inputs are staged."
  value       = "gs://${google_storage_bucket.staging.name}/input"
}

output "receipts_uri" {
  description = "GCS prefix where benchmark JSON receipts are written."
  value       = "gs://${google_storage_bucket.staging.name}/receipts"
}

output "idle_delete_ttl" {
  description = "Idle auto-delete TTL applied to the ephemeral Dataproc cluster."
  value       = var.idle_delete_ttl
}

output "auto_delete_ttl" {
  description = "Hard auto-delete TTL budget applied to the ephemeral Dataproc cluster."
  value       = var.auto_delete_ttl
}

output "dataproc_job_submit_hint" {
  description = "Example gcloud command shape for the distributed PySpark benchmark job."
  value       = "gcloud dataproc jobs submit pyspark gs://${google_storage_bucket.staging.name}/code/benchmark_skew.py --cluster=${google_dataproc_cluster.skew_bench.name} --region=${var.region} --py-files gs://${google_storage_bucket.staging.name}/code/metrics_collector.py,gs://${google_storage_bucket.staging.name}/code/finops_cost.py,gs://${google_storage_bucket.staging.name}/code/report_renderer.py -- --staging-root gs://${google_storage_bucket.staging.name} --receipts-uri gs://${google_storage_bucket.staging.name}/receipts/v11_receipt.json --rows 20000000 --iterations 3"
}
