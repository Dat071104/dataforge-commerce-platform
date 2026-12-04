resource "google_storage_bucket" "soak_state" {
  project                     = var.project_id
  name                        = "${var.project_id}-dataforge-m5-state-${var.run_token}"
  location                    = var.region
  storage_class               = "STANDARD"
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  force_destroy               = false
  deletion_policy             = "PREVENT"

  versioning {
    enabled = true
  }

  # Expire only archived noncurrent versions; never expire live Terraform state.
  lifecycle_rule {
    condition {
      with_state                 = "ARCHIVED"
      days_since_noncurrent_time = 30
      num_newer_versions         = 10
    }
    action {
      type = "Delete"
    }
  }

  labels = {
    team       = "dataforge"
    project    = "dataforge"
    phase      = "m5"
    managed_by = "terraform"
    purpose    = "soak-tfstate"
    synthetic  = "true"
    ttl        = var.ttl_label
  }
}
