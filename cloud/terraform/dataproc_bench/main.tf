locals {
  common_labels = {
    team       = "dataforge"
    phase      = "v11"
    purpose    = "dataproc-skew-bench"
    managed_by = "terraform"
  }

  staging_bucket_name = "${var.project_id}-df-v11-dataproc-bench"
  service_account_id  = "dataforge-v11-dataproc-sa"
}

# Least-privilege ephemeral identity used only by this benchmark cluster.
resource "google_service_account" "dataproc_worker" {
  project      = var.project_id
  account_id   = local.service_account_id
  display_name = "DataForge v1.1 Dataproc skew benchmark worker"
  description  = "Least-privilege ephemeral worker identity for the isolated v1.1 Dataproc skew benchmark cluster."
}

# Dedicated isolated staging/output bucket with uniform access, public access
# prevention, forced destroy, and a 7-day Delete lifecycle rule.
resource "google_storage_bucket" "staging" {
  project                     = var.project_id
  name                        = local.staging_bucket_name
  location                    = var.region
  storage_class               = "STANDARD"
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  force_destroy               = true
  labels                      = local.common_labels

  soft_delete_policy {
    retention_duration_seconds = 0
  }

  lifecycle_rule {
    condition {
      age = 7
    }
    action {
      type = "Delete"
    }
  }
}

# Bucket-scoped object administration only (never project-level storage IAM).
resource "google_storage_bucket_iam_member" "dataproc_bucket_object_admin" {
  bucket = google_storage_bucket.staging.name
  role   = "roles/storage.objectAdmin"
  member = "serviceAccount:${google_service_account.dataproc_worker.email}"
}

# Dataproc worker permissions required to run the distributed Spark job.
resource "google_project_iam_member" "dataproc_worker" {
  project = var.project_id
  role    = "roles/dataproc.worker"
  member  = "serviceAccount:${google_service_account.dataproc_worker.email}"
}

# Ephemeral Dataproc 2.2 cluster with mandatory idle + hard auto-delete TTLs,
# Spot secondary workers when requested, OS Login and SSH-key blocking.
resource "google_dataproc_cluster" "skew_bench" {
  project                       = var.project_id
  name                          = var.cluster_name
  region                        = var.region
  labels                        = local.common_labels
  graceful_decommission_timeout = "3600s"

  cluster_config {
    staging_bucket = google_storage_bucket.staging.name

    gce_cluster_config {
      zone                   = var.zone
      service_account        = google_service_account.dataproc_worker.email
      service_account_scopes = ["https://www.googleapis.com/auth/cloud-platform"]
      internal_ip_only       = false
      tags                   = ["dataforge-v11-dataproc-bench"]

      metadata = {
        "enable-oslogin"         = "TRUE"
        "block-project-ssh-keys" = "TRUE"
      }

      shielded_instance_config {
        enable_secure_boot          = true
        enable_vtpm                 = true
        enable_integrity_monitoring = true
      }
    }

    software_config {
      image_version = var.dataproc_image_version

      override_properties = {
        "dataproc:dataproc.logging.stackdriver.enable"    = "true"
        "dataproc:dataproc.monitoring.stackdriver.enable" = "true"
      }
    }

    master_config {
      num_instances = 1
      machine_type  = var.master_machine_type

      disk_config {
        boot_disk_type    = "pd-standard"
        boot_disk_size_gb = var.master_disk_size_gb
      }
    }

    worker_config {
      num_instances = var.worker_count
      machine_type  = var.worker_machine_type

      disk_config {
        boot_disk_type    = "pd-standard"
        boot_disk_size_gb = var.worker_disk_size_gb
      }
    }

    # Provider v8.9.0 / Dataproc API exposes the Spot secondary worker group as
    # preemptible_worker_config (the API's secondary workers); preemptibility =
    # "SPOT" makes it Spot-priced. The secondary group inherits the worker shape.
    dynamic "preemptible_worker_config" {
      for_each = var.spot_worker_count > 0 ? [1] : []
      content {
        num_instances  = var.spot_worker_count
        preemptibility = "SPOT"

        disk_config {
          boot_disk_type    = "pd-standard"
          boot_disk_size_gb = var.worker_disk_size_gb
        }
      }
    }

    # Impossible to leave the cluster running overnight: idle auto-delete after
    # 30 minutes idle and a hard auto-delete at most 2 hours after creation.
    # Provider v8.9.0 accepts the hard deadline as absolute auto_delete_time;
    # it is computed from the bounded auto_delete_ttl budget (<= 7200s).
    lifecycle_config {
      idle_delete_ttl  = var.idle_delete_ttl
      auto_delete_time = timeadd(timestamp(), var.auto_delete_ttl)
    }
  }

  depends_on = [
    google_project_iam_member.dataproc_worker,
    google_storage_bucket_iam_member.dataproc_bucket_object_admin,
  ]
}
