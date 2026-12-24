variable "project_id" {
  description = "Existing isolated GCP project that hosts the ephemeral lakehouse spike resources."
  type        = string

  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{4,28}[a-z0-9]$", var.project_id))
    error_message = "project_id must be a valid lowercase GCP project identifier."
  }
}

variable "region" {
  description = "Region for the dedicated lakehouse network, bucket, datasets and connection."
  type        = string
  default     = "us-central1"

  validation {
    condition     = var.region == "us-central1"
    error_message = "Lakehouse spike resources are pinned to us-central1."
  }
}

variable "zone" {
  description = "Zone for the ephemeral lakehouse VM."
  type        = string
  default     = "us-central1-a"

  validation {
    condition     = var.zone == "us-central1-a"
    error_message = "The lakehouse spike VM is pinned to us-central1-a."
  }
}
