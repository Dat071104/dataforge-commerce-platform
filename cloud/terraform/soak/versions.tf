terraform {
  required_version = "= 1.17.1"

  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "= 8.9.0"
    }
  }

  # Dedicated M5 soak state bucket created by cloud/terraform/soak_backend.
  # Never share or overwrite the retained week9_dataops/week7 state.
  backend "gcs" {}
}

provider "google" {
  project               = var.project_id
  region                = var.region
  billing_project       = var.project_id
  user_project_override = true
}
