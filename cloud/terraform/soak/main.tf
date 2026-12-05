locals {
  e_timestamp     = coalesce(var.e_timestamp, timeadd(var.t0_timestamp, "336h"))
  r_timestamp     = coalesce(var.r_timestamp, timeadd(var.t0_timestamp, "504h"))
  ttl_label       = coalesce(var.ttl_label, substr(local.r_timestamp, 0, 10))
  soak_start_date = formatdate("YYYY-MM-DD", timeadd(var.t0_timestamp, "7h"))

  _month_cum_days  = [0, 31, 59, 90, 120, 151, 181, 212, 243, 273, 304, 334]
  _t0_y            = tonumber(substr(var.t0_timestamp, 0, 4))
  _t0_m            = tonumber(substr(var.t0_timestamp, 5, 2))
  _t0_d            = tonumber(substr(var.t0_timestamp, 8, 2))
  _t0_hh           = tonumber(substr(var.t0_timestamp, 11, 2))
  _t0_mm           = tonumber(substr(var.t0_timestamp, 14, 2))
  _t0_ss           = tonumber(substr(var.t0_timestamp, 17, 2))
  _t0_leaps        = floor((local._t0_y - 1969) / 4) - floor((local._t0_y - 1901) / 100) + floor((local._t0_y - 1601) / 400)
  _t0_is_leap      = (local._t0_y % 4 == 0 && local._t0_y % 100 != 0) || (local._t0_y % 400 == 0)
  _t0_days         = (local._t0_y - 1970) * 365 + local._t0_leaps + local._month_cum_days[local._t0_m - 1] + (local._t0_m > 2 && local._t0_is_leap ? 1 : 0) + local._t0_d - 1
  t0_epoch_seconds = local._t0_days * 86400 + local._t0_hh * 3600 + local._t0_mm * 60 + local._t0_ss
  e_epoch_seconds  = local.t0_epoch_seconds + 336 * 3600

  budget_period_start_date = substr(var.t0_timestamp, 0, 10)
  budget_period_end_date   = substr(local.r_timestamp, 0, 10)

  common_labels = {
    team       = "dataforge"
    project    = "dataforge"
    phase      = "m5"
    managed_by = "terraform"
    purpose    = var.purpose_label
    synthetic  = "true"
    ttl        = local.ttl_label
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
    : file(
      var.vm_mode == "build"
      ? "${path.module}/../../../deploy/airflow_vm/m5_soak/build_images.sh"
      : "${path.module}/../../../deploy/airflow_vm/m5_soak/startup_soak.sh"
    )
  )
}

check "soak_schedule_window" {
  assert {
    condition     = local.e_timestamp == timeadd(var.t0_timestamp, "336h") && local.r_timestamp == timeadd(var.t0_timestamp, "504h")
    error_message = "Soak schedule end (E) must be exactly T0 + 14 days (336h) and cleanup cap (R) must be T0 + 21 days (504h)."
  }
}

check "c1_build_mode_guard" {
  assert {
    condition = var.vm_mode != "build" || (
      !var.enable_weather_job &&
      !var.enable_schedule &&
      !var.enable_monitoring &&
      !var.enable_alert_policies &&
      !var.enable_budget &&
      !var.airflow_dag_enabled
    )
    error_message = "Stage (c1) build mode forbids Cloud Run weather job, VM schedule, monitoring alerts/metrics, budget, and DAG activation."
  }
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
