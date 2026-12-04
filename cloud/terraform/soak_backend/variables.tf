variable "project_id" {
  description = "Approved DataForge GCP project ID."
  type        = string

  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{4,28}[a-z0-9]$", var.project_id))
    error_message = "project_id must be an explicit lowercase GCP project ID."
  }
}

variable "region" {
  description = "Regional GCS location matching existing DataForge resources."
  type        = string
  default     = "us-central1"
}

variable "run_token" {
  description = "Eight-character lowercase alphanumeric M5 run token."
  type        = string

  validation {
    condition     = can(regex("^[a-z0-9]{8}$", var.run_token))
    error_message = "run_token must be exactly 8 lowercase alphanumeric characters."
  }
}

variable "ttl_label" {
  description = "Resource TTL date label (YYYY-MM-DD), separate from active state retention."
  type        = string

  validation {
    condition     = can(regex("^[0-9]{4}-[0-9]{2}-[0-9]{2}$", var.ttl_label))
    error_message = "ttl_label must use YYYY-MM-DD format."
  }
}
