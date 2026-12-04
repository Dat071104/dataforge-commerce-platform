locals {
  common_labels = {
    team       = "dataforge"
    project    = "dataforge"
    phase      = "m5"
    managed_by = "terraform"
    purpose    = var.purpose_label
    synthetic  = "true"
    ttl        = var.ttl_label
  }

  # Only missing APIs named in the approved saved plan are enabled here; shared APIs are never disabled at teardown.
  soak_apis = toset([
    "compute.googleapis.com",
    "iap.googleapis.com",
    "secretmanager.googleapis.com",
    "artifactregistry.googleapis.com",
    "run.googleapis.com",
    "bigquery.googleapis.com",
    "storage.googleapis.com",
    "logging.googleapis.com",
    "monitoring.googleapis.com",
    "billingbudgets.googleapis.com",
  ])

  airflow_startup_script = (
    var.airflow_startup_script != null
    ? var.airflow_startup_script
    : file("${path.module}/../../../deploy/airflow_vm/startup.sh")
  )
}

data "google_project" "target" {
  project_id = var.project_id
}

resource "google_project_service" "soak" {
  for_each           = var.enable_apis ? local.soak_apis : toset([])
  project            = var.project_id
  service            = each.value
  disable_on_destroy = false
}
