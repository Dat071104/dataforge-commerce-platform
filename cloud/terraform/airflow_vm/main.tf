locals {
  airflow_secret_ids = toset(concat(
    [
      "fernet_key",
      "metadata_db_password",
      "admin_password",
    ],
    var.soak_mode ? ["source_db_password"] : [],
  ))
  airflow_startup_script      = var.airflow_startup_script != null ? var.airflow_startup_script : (var.soak_mode ? file("${path.module}/../../../deploy/airflow_vm/m5_soak/startup_soak.sh") : file("${path.module}/../../../deploy/airflow_vm/startup.sh"))
  airflow_runtime_iam_enabled = var.enable_runtime_iam || var.enable_vm
  vm_labels = merge(
    {
      application = "dataforge"
      phase       = var.phase_label
      destroy_by  = try(replace(substr(var.destroy_by, 0, 10), "-", "_"), "unset")
    },
    var.extra_labels,
  )
}

data "google_project" "target" {
  count      = var.grant_compute_service_agent_schedule_role ? 1 : 0
  project_id = var.project_id
}

resource "google_project_service" "compute" {
  count   = var.enable_vm ? 1 : 0
  project = var.project_id
  service = "compute.googleapis.com"

  disable_on_destroy = false
}

resource "google_project_service" "iap" {
  count   = var.enable_vm ? 1 : 0
  project = var.project_id
  service = "iap.googleapis.com"

  disable_on_destroy = false
}

resource "google_project_service" "secretmanager" {
  count   = var.enable_secrets ? 1 : 0
  project = var.project_id
  service = "secretmanager.googleapis.com"

  disable_on_destroy = false
}

resource "google_project_iam_member" "airflow_vm_logging_writer" {
  count   = local.airflow_runtime_iam_enabled ? 1 : 0
  project = var.project_id
  role    = "roles/logging.logWriter"
  member  = "serviceAccount:${var.airflow_service_account_email}"
}

resource "google_project_iam_member" "airflow_vm_metric_writer" {
  count   = local.airflow_runtime_iam_enabled ? 1 : 0
  project = var.project_id
  role    = "roles/monitoring.metricWriter"
  member  = "serviceAccount:${var.airflow_service_account_email}"
}

resource "google_artifact_registry_repository_iam_member" "airflow_vm_reader" {
  count      = local.airflow_runtime_iam_enabled ? 1 : 0
  project    = var.project_id
  location   = var.region
  repository = var.artifact_repository
  role       = "roles/artifactregistry.reader"
  member     = "serviceAccount:${var.airflow_service_account_email}"
}

resource "google_compute_network" "airflow" {
  count                   = var.enable_vm ? 1 : 0
  project                 = var.project_id
  name                    = var.resource_prefix
  auto_create_subnetworks = false
  routing_mode            = "REGIONAL"

  depends_on = [google_project_service.compute]
}

resource "google_compute_subnetwork" "airflow" {
  count                    = var.enable_vm ? 1 : 0
  project                  = var.project_id
  name                     = var.resource_prefix
  region                   = var.region
  network                  = google_compute_network.airflow[0].id
  ip_cidr_range            = var.subnet_cidr
  private_ip_google_access = true
}

resource "google_compute_router" "airflow" {
  count   = var.enable_vm ? 1 : 0
  project = var.project_id
  name    = var.resource_prefix
  region  = var.region
  network = google_compute_network.airflow[0].id

  bgp {
    asn = 64514
  }
}

resource "google_compute_router_nat" "airflow" {
  count                              = var.enable_vm ? 1 : 0
  project                            = var.project_id
  name                               = "${var.resource_prefix}-egress"
  router                             = google_compute_router.airflow[0].name
  region                             = var.region
  nat_ip_allocate_option             = "AUTO_ONLY"
  source_subnetwork_ip_ranges_to_nat = "LIST_OF_SUBNETWORKS"

  subnetwork {
    name                    = google_compute_subnetwork.airflow[0].id
    source_ip_ranges_to_nat = ["ALL_IP_RANGES"]
  }

  log_config {
    enable = true
    filter = "ERRORS_ONLY"
  }
}

resource "google_compute_firewall" "airflow_iap" {
  count       = var.enable_vm ? 1 : 0
  project     = var.project_id
  name        = "${var.resource_prefix}-iap"
  network     = google_compute_network.airflow[0].name
  description = "Only IAP TCP forwarding can reach Airflow SSH and UI ports."
  direction   = "INGRESS"
  priority    = 1000
  source_ranges = [
    "35.235.240.0/20",
  ]
  target_tags = [var.resource_prefix]

  allow {
    protocol = "tcp"
    ports    = ["22", "8080"]
  }
}

resource "google_compute_firewall" "airflow_deny_public_admin" {
  count         = var.enable_vm && var.deny_public_admin_firewall ? 1 : 0
  project       = var.project_id
  name          = "${var.resource_prefix}-deny-public-admin"
  network       = google_compute_network.airflow[0].name
  description   = "Explicitly deny public SSH, UI, and RDP access below IAP allow priority."
  direction     = "INGRESS"
  priority      = 2000
  source_ranges = ["0.0.0.0/0"]
  target_tags   = [var.resource_prefix]

  deny {
    protocol = "tcp"
    ports    = ["22", "8080", "3389"]
  }
}

resource "google_compute_disk" "airflow_data" {
  count   = var.enable_vm && var.data_disk_size_gb > 0 ? 1 : 0
  project = var.project_id
  name    = "${var.resource_prefix}-data"
  zone    = var.zone
  type    = var.data_disk_type
  size    = var.data_disk_size_gb
  labels  = local.vm_labels
}

resource "google_compute_resource_policy" "airflow_schedule" {
  count       = var.enable_vm && var.enable_schedule ? 1 : 0
  project     = var.project_id
  name        = coalesce(var.schedule_policy_name, "${var.resource_prefix}-window")
  region      = var.region
  description = "Finite daily start/stop window for the scheduled DataForge soak VM."

  instance_schedule_policy {
    vm_start_schedule {
      schedule = var.schedule_vm_start_cron
    }
    vm_stop_schedule {
      schedule = var.schedule_vm_stop_cron
    }
    time_zone       = var.schedule_time_zone
    start_time      = var.schedule_start_time
    expiration_time = var.schedule_expiration_time
  }
}

resource "google_compute_instance" "airflow" {
  count                     = var.enable_vm ? 1 : 0
  project                   = var.project_id
  name                      = var.resource_prefix
  zone                      = var.zone
  machine_type              = var.machine_type
  allow_stopping_for_update = var.soak_mode
  deletion_protection       = false
  tags                      = [var.resource_prefix]

  labels = local.vm_labels

  boot_disk {
    auto_delete = true
    initialize_params {
      image = var.boot_image
      size  = var.boot_disk_size_gb
      type  = var.boot_disk_type
    }
  }

  dynamic "attached_disk" {
    for_each = google_compute_disk.airflow_data
    content {
      source      = attached_disk.value.self_link
      device_name = "dataforge-soak-data"
    }
  }

  network_interface {
    subnetwork = google_compute_subnetwork.airflow[0].id
    # Deliberately no access_config: the VM has no external IP.
  }

  service_account {
    email  = var.airflow_service_account_email
    scopes = ["cloud-platform"]
  }

  metadata = merge(
    {
      enable-oslogin                  = "TRUE"
      block-project-ssh-keys          = "TRUE"
      dataforge-airflow-image         = var.airflow_image
      dataforge-weather-cloud-enabled = tostring(var.weather_cloud_enabled)
      destroy_by                      = var.destroy_by
    },
    var.soak_token != null ? {
      dataforge-soak-token      = var.soak_token
      dataforge-soak-start-date = var.schedule_start_time != null ? formatdate("YYYY-MM-DD", timeadd(var.schedule_start_time, "7h")) : "2026-12-05"
    } : {},
  )

  metadata_startup_script = local.airflow_startup_script
  resource_policies       = var.enable_schedule ? [google_compute_resource_policy.airflow_schedule[0].self_link] : []

  scheduling {
    automatic_restart           = true
    on_host_maintenance         = "MIGRATE"
    instance_termination_action = var.termination_action

    max_run_duration {
      seconds = var.max_run_duration_seconds
    }
  }

  shielded_instance_config {
    enable_secure_boot          = true
    enable_vtpm                 = true
    enable_integrity_monitoring = true
  }

  lifecycle {
    precondition {
      condition     = var.soak_mode || contains(["e2-micro", "e2-small", "e2-medium"], var.machine_type)
      error_message = "e2-standard-2 is permitted only when soak_mode = true."
    }
    precondition {
      condition = var.soak_mode || (
        var.termination_action == "DELETE" &&
        can(regex("^${var.region}-docker\\.pkg\\.dev/${var.project_id}/dataforge-week7/airflow@sha256:[0-9a-f]{64}$", var.airflow_image))
      )
      error_message = "Week-7 mode requires termination_action = DELETE and an image in dataforge-week7/airflow."
    }
    precondition {
      condition = var.soak_mode || (
        timecmp(var.destroy_by, timestamp()) > 0 &&
        timecmp(var.destroy_by, timeadd(timestamp(), "120h")) <= 0
      )
      error_message = "destroy_by must be in the future and no more than the approved 120-hour VM lifetime."
    }
    precondition {
      condition = !var.soak_mode || (
        var.termination_action == "STOP" &&
        var.max_run_duration_seconds <= 14400 &&
        var.enable_schedule &&
        var.data_disk_size_gb > 0 &&
        var.deny_public_admin_firewall &&
        var.soak_token != null &&
        can(regex("^${var.region}-docker\\.pkg\\.dev/${var.project_id}/${var.artifact_repository}/[a-z0-9-]+@sha256:[0-9a-f]{64}$", var.airflow_image)) &&
        lookup(local.vm_labels, "team", "") == "dataforge" &&
        lookup(local.vm_labels, "project", "") == "dataforge" &&
        lookup(local.vm_labels, "phase", "") == "m5" &&
        contains(keys(local.vm_labels), "ttl")
      )
      error_message = "soak_mode requires STOP + <=14400s backstop, enable_schedule=true, data_disk_size_gb>0, deny_public_admin_firewall=true, soak_token, M5 repo image, and G7 labels (team, project, phase=m5, ttl)."
    }
    precondition {
      condition     = !var.enable_schedule || (var.schedule_start_time != null && var.schedule_expiration_time != null)
      error_message = "enable_schedule requires explicit schedule_start_time and schedule_expiration_time."
    }
  }

  depends_on = [
    google_compute_router_nat.airflow,
    google_compute_firewall.airflow_iap,
    google_project_iam_member.airflow_vm_logging_writer,
    google_project_iam_member.airflow_vm_metric_writer,
    google_artifact_registry_repository_iam_member.airflow_vm_reader,
    google_secret_manager_secret_version.airflow,
  ]
}

resource "google_project_iam_custom_role" "schedule_start_stop" {
  count       = var.enable_vm && var.grant_compute_service_agent_schedule_role ? 1 : 0
  project     = var.project_id
  role_id     = var.schedule_role_id
  title       = "DataForge Compute schedule start/stop"
  description = "Least-privilege role allowing Compute Engine Service Agent to start and stop only the bound Airflow VM."
  permissions = ["compute.instances.start", "compute.instances.stop"]
  stage       = "GA"
}

resource "google_compute_instance_iam_member" "schedule_service_agent" {
  count         = var.enable_vm && var.grant_compute_service_agent_schedule_role ? 1 : 0
  project       = var.project_id
  zone          = var.zone
  instance_name = google_compute_instance.airflow[0].name
  role          = google_project_iam_custom_role.schedule_start_stop[0].name
  member        = "serviceAccount:service-${data.google_project.target[0].number}@compute-system.iam.gserviceaccount.com"
}
