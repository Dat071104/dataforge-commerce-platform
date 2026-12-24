resource "google_compute_network" "soak" {
  count                   = local.vm_active ? 1 : 0
  project                 = var.project_id
  name                    = "dataforge-m5-${var.run_token}"
  auto_create_subnetworks = false
  routing_mode            = "REGIONAL"

  depends_on = [google_project_service.soak]
}

resource "google_compute_subnetwork" "soak" {
  count                    = local.vm_active ? 1 : 0
  project                  = var.project_id
  name                     = "dataforge-m5-${var.run_token}"
  region                   = var.region
  network                  = google_compute_network.soak[0].id
  ip_cidr_range            = var.subnet_cidr
  private_ip_google_access = true
}

resource "google_compute_router" "soak" {
  count   = local.vm_active ? 1 : 0
  project = var.project_id
  name    = "dataforge-m5-${var.run_token}"
  region  = var.region
  network = google_compute_network.soak[0].id

  bgp {
    asn = 64515
  }
}

resource "google_compute_router_nat" "soak" {
  count                              = local.vm_active ? 1 : 0
  project                            = var.project_id
  name                               = "dataforge-m5-${var.run_token}"
  router                             = google_compute_router.soak[0].name
  region                             = var.region
  nat_ip_allocate_option             = "AUTO_ONLY"
  source_subnetwork_ip_ranges_to_nat = "LIST_OF_SUBNETWORKS"

  subnetwork {
    name                    = google_compute_subnetwork.soak[0].id
    source_ip_ranges_to_nat = ["ALL_IP_RANGES"]
  }

  log_config {
    enable = true
    filter = "ERRORS_ONLY"
  }
}

resource "google_compute_firewall" "allow_iap" {
  count       = local.vm_active ? 1 : 0
  project     = var.project_id
  name        = "m5-${var.run_token}-allow-iap"
  network     = google_compute_network.soak[0].name
  description = "Only IAP TCP forwarding can reach soak Airflow SSH and UI ports."
  direction   = "INGRESS"
  priority    = 800
  source_ranges = [
    "35.235.240.0/20",
  ]
  target_tags = ["dataforge-m5-${var.run_token}"]

  allow {
    protocol = "tcp"
    ports    = ["22", "8080"]
  }
}

resource "google_compute_firewall" "deny_public_admin" {
  count         = local.vm_active ? 1 : 0
  project       = var.project_id
  name          = "m5-${var.run_token}-deny-public-admin"
  network       = google_compute_network.soak[0].name
  description   = "Explicitly deny public SSH, UI, and RDP access below IAP allow priority."
  direction     = "INGRESS"
  priority      = 2000
  source_ranges = ["0.0.0.0/0"]
  target_tags   = ["dataforge-m5-${var.run_token}"]

  deny {
    protocol = "tcp"
    ports    = ["22", "8080", "3389"]
  }
}

resource "google_compute_disk" "soak_data" {
  # Closeout default keeps this disk (count=1) behind the static prevent_destroy
  # lifecycle below. Setting closeout_destroy_soak_data_disk=true reduces count
  # to 0, which Terraform intentionally refuses until a separately owner-approved
  # lifecycle change removes prevent_destroy.
  count   = local.data_disk_active ? 1 : 0
  project = var.project_id
  name    = "dataforge-m5-data-${var.run_token}"
  zone    = var.zone
  type    = "pd-balanced"
  size    = 40
  labels  = local.common_labels

  lifecycle {
    prevent_destroy = true
  }

  depends_on = [google_project_service.soak]
}

resource "google_compute_resource_policy" "soak_window" {
  count       = local.schedule_active ? 1 : 0
  project     = var.project_id
  name        = "m5-${var.run_token}-window"
  region      = var.region
  description = "Finite 14-day daily start/stop schedule for the M5 soak VM."

  instance_schedule_policy {
    vm_start_schedule {
      schedule = var.schedule_vm_start_cron
    }
    vm_stop_schedule {
      schedule = var.schedule_vm_stop_cron
    }
    time_zone       = var.schedule_time_zone
    start_time      = var.t0_timestamp
    expiration_time = local.e_timestamp
  }

  depends_on = [google_project_service.soak]
}

# Note on desired_status and Stage (c) first boot:
# Do not rely on desired_status = "TERMINATED" to block initial create-time boot or fight Compute Engine
# schedule state transitions. When Stage (c) creates this VM (enable_schedule=false, airflow_dag_enabled=false,
# DAG is_paused_upon_creation=True), the instance boots once with real verified AR images, initializes the 40 GiB
# data disk and PG16/Airflow runtime for bounded smoke, and stops explicitly or via the 4h (14400s) STOP backstop.
resource "google_compute_instance" "soak_airflow" {
  count                     = local.vm_active ? 1 : 0
  project                   = var.project_id
  name                      = "dataforge-m5-airflow-${var.run_token}"
  zone                      = var.zone
  machine_type              = "e2-standard-2"
  allow_stopping_for_update = true
  deletion_protection       = false
  tags                      = ["dataforge-m5-${var.run_token}"]
  labels                    = local.common_labels

  boot_disk {
    auto_delete = true
    initialize_params {
      image  = var.boot_image
      size   = 20
      type   = "pd-balanced"
      labels = local.common_labels
    }
  }

  attached_disk {
    source      = google_compute_disk.soak_data[0].self_link
    device_name = "dataforge-soak-data"
  }

  network_interface {
    subnetwork = google_compute_subnetwork.soak[0].id
    # Deliberately no access_config: IAP-only, no external IP.
  }

  service_account {
    email  = google_service_account.airflow[0].email
    scopes = ["cloud-platform"]
  }

  metadata = {
    for k, v in {
      enable-oslogin         = "TRUE"
      block-project-ssh-keys = "TRUE"
      # Enable GCE serial port logging to Cloud Logging on this VM only (both build and runtime modes)
      # so boot/build/runtime diagnostics survive shutdown cleanly and c1->c2 updates stay in-place.
      serial-port-logging-enable      = "TRUE"
      startup-script                  = local.airflow_startup_script
      dataforge-vm-mode               = var.vm_mode
      dataforge-airflow-image         = var.vm_mode == "runtime" ? var.airflow_image : null
      dataforge-head-sha              = var.vm_mode == "runtime" ? var.build_commit_sha : null
      dataforge-weather-cloud-enabled = var.vm_mode == "runtime" ? tostring(var.airflow_dag_enabled) : null
      dataforge-soak-live-schedule    = var.vm_mode == "runtime" ? (var.airflow_dag_enabled ? "enabled" : "disabled") : null
      dataforge-build-bundle-uri      = var.vm_mode == "build" ? var.build_bundle_gcs_uri : null
      dataforge-build-bundle-sha256   = var.vm_mode == "build" ? var.build_bundle_sha256 : null
      dataforge-build-commit          = var.vm_mode == "build" ? var.build_commit_sha : null
      dataforge-build-receipt-uri     = var.vm_mode == "build" ? coalesce(var.build_receipt_gcs_uri, "gs://${var.project_id}-dataforge-m5-${var.run_token}/build_receipts/${var.build_commit_sha}.json") : null
      dataforge-soak-token            = var.run_token
      dataforge-soak-start-date       = local.soak_start_date
      soak-e-timestamp                = local.e_timestamp
      soak-r-timestamp                = local.r_timestamp
    } : k => v if v != null
  }

  resource_policies = local.schedule_active ? [google_compute_resource_policy.soak_window[0].self_link] : []

  scheduling {
    automatic_restart           = true
    on_host_maintenance         = "MIGRATE"
    instance_termination_action = "STOP"

    # Four-hour per-start runtime backstop so a missed stop event stops instead of deleting persistent PG/Airflow state.
    max_run_duration {
      seconds = 14400
    }
  }

  shielded_instance_config {
    enable_secure_boot          = true
    enable_vtpm                 = true
    enable_integrity_monitoring = true
  }

  depends_on = [
    google_compute_router_nat.soak,
    google_compute_firewall.allow_iap,
    google_compute_firewall.deny_public_admin,
    google_project_iam_member.airflow_job_user,
    google_project_iam_member.airflow_log_writer,
    google_project_iam_member.airflow_metric_writer,
    google_artifact_registry_repository_iam_member.airflow_ar_reader,
    google_artifact_registry_repository_iam_member.airflow_ar_temp_writer,
    google_secret_manager_secret_version.soak,
  ]
}
