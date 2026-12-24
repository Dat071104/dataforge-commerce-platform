locals {
  bucket_name        = "${var.project_id}-dataforge-lakehouse-v2"
  vpc_name           = "dataforge-lakehouse-vpc"
  subnet_name        = "dataforge-lakehouse-subnet"
  firewall_name      = "dataforge-lakehouse-allow-iap"
  vm_name            = "dataforge-lakehouse-v2"
  vm_tag             = "dataforge-lakehouse-v2"
  service_account_id = "dataforge-lakehouse-v2"
  connection_id      = "dataforge_lakehouse_v2"
  datasets           = toset(["lakehouse_bronze", "lakehouse_silver", "lakehouse_analytics"])

  common_labels = {
    app       = "dataforge"
    component = "lakehouse"
    version   = "v2"
    lifecycle = "ephemeral"
  }
}

data "google_compute_image" "lakehouse" {
  project = "ubuntu-os-cloud"
  family  = "ubuntu-2204-lts"
}

resource "google_storage_bucket" "lakehouse" {
  project                     = var.project_id
  name                        = local.bucket_name
  location                    = var.region
  storage_class               = "STANDARD"
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  force_destroy               = true
  labels                      = local.common_labels

  lifecycle_rule {
    condition {
      age = 7
    }

    action {
      type = "Delete"
    }
  }
}

resource "google_bigquery_dataset" "lakehouse" {
  for_each                    = local.datasets
  project                     = var.project_id
  dataset_id                  = each.value
  location                    = var.region
  default_table_expiration_ms = 604800000
  delete_contents_on_destroy  = true
  labels                      = local.common_labels
}

resource "google_bigquery_connection" "lakehouse" {
  project       = var.project_id
  location      = var.region
  connection_id = local.connection_id
  friendly_name = "DataForge Lakehouse v2"
  description   = "BigLake connection for Delta Lake external tables in the dedicated lakehouse bucket."

  cloud_resource {}
}

resource "google_compute_network" "lakehouse" {
  project                 = var.project_id
  name                    = local.vpc_name
  description             = "Dedicated custom-mode VPC for isolated DataForge lakehouse spike resources."
  auto_create_subnetworks = false
  routing_mode            = "REGIONAL"
}

resource "google_compute_subnetwork" "lakehouse" {
  project                  = var.project_id
  name                     = local.subnet_name
  region                   = var.region
  network                  = google_compute_network.lakehouse.id
  ip_cidr_range            = "10.200.0.0/24"
  private_ip_google_access = true
}

resource "google_compute_firewall" "lakehouse_allow_iap" {
  project       = var.project_id
  name          = local.firewall_name
  network       = google_compute_network.lakehouse.name
  description   = "IAP TCP forwarding to SSH only; no public ingress is permitted."
  direction     = "INGRESS"
  priority      = 1000
  source_ranges = ["35.235.240.0/20"]
  target_tags   = [local.vm_tag]

  allow {
    protocol = "tcp"
    ports    = ["22"]
  }
}

resource "google_compute_instance" "lakehouse" {
  project                   = var.project_id
  name                      = local.vm_name
  zone                      = var.zone
  machine_type              = "e2-standard-4"
  labels                    = local.common_labels
  tags                      = [local.vm_tag]
  deletion_protection       = false
  allow_stopping_for_update = true

  boot_disk {
    auto_delete = true

    initialize_params {
      image = data.google_compute_image.lakehouse.self_link
      size  = 50
      type  = "pd-balanced"
    }
  }

  network_interface {
    network    = google_compute_network.lakehouse.id
    subnetwork = google_compute_subnetwork.lakehouse.id
    access_config {}
  }

  service_account {
    email  = google_service_account.lakehouse.email
    scopes = ["cloud-platform"]
  }

  metadata = {
    "block-project-ssh-keys" = "TRUE"
    "enable-oslogin"         = "TRUE"
    "startup-script"         = file("${path.module}/userdata/lakehouse_bootstrap.sh")
  }

  depends_on = [google_compute_firewall.lakehouse_allow_iap]
}
