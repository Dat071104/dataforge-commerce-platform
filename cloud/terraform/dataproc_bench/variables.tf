variable "project_id" {
  description = "Approved GCP project ID that owns the ephemeral v1.1 Dataproc benchmark resources."
  type        = string

  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{4,28}[a-z0-9]$", var.project_id))
    error_message = "project_id must be an explicit lowercase GCP project ID."
  }
}

variable "region" {
  description = "GCP region for the ephemeral benchmark cluster and isolated staging bucket."
  type        = string
  default     = "us-central1"

  validation {
    condition     = contains(["us-central1"], var.region)
    error_message = "region must remain us-central1 for the approved FinOps rate card."
  }
}

variable "zone" {
  description = "Single GCP zone for the ephemeral Dataproc cluster."
  type        = string
  default     = "us-central1-a"

  validation {
    condition     = startswith(var.zone, "${var.region}-")
    error_message = "zone must belong to the configured region."
  }
}

variable "cluster_name" {
  description = "Isolated ephemeral Dataproc cluster name."
  type        = string
  default     = "dataforge-v11-skew-bench"

  validation {
    condition     = can(regex("^dataforge-v11-[a-z0-9-]{1,30}$", var.cluster_name))
    error_message = "cluster_name must start with dataforge-v11- and contain lowercase letters, digits or hyphens."
  }
}

variable "dataproc_image_version" {
  description = "Pinned Dataproc 2.2 Debian 12 image (Spark 3.5)."
  type        = string
  default     = "2.2-debian12"

  validation {
    condition     = var.dataproc_image_version == "2.2-debian12"
    error_message = "dataproc_image_version must be the approved 2.2-debian12 image."
  }
}

variable "master_machine_type" {
  description = "Machine type for the single Dataproc master node."
  type        = string
  default     = "n2-standard-4"

  validation {
    condition     = contains(["n2-standard-4", "e2-standard-4"], var.master_machine_type)
    error_message = "master_machine_type must be one of the allowlisted benchmark machine types."
  }
}

variable "worker_machine_type" {
  description = "Machine type for primary on-demand Dataproc workers."
  type        = string
  default     = "n2-standard-4"

  validation {
    condition     = contains(["n2-standard-4", "e2-standard-4"], var.worker_machine_type)
    error_message = "worker_machine_type must be one of the allowlisted benchmark machine types."
  }
}

variable "worker_count" {
  description = "Number of primary on-demand Dataproc workers (capped at 4)."
  type        = number
  default     = 2

  validation {
    condition     = var.worker_count >= 0 && var.worker_count <= 4 && floor(var.worker_count) == var.worker_count
    error_message = "worker_count must be an integer between 0 and 4."
  }
}

variable "spot_worker_count" {
  description = "Number of Spot secondary Dataproc workers (capped at 4)."
  type        = number
  default     = 0

  validation {
    condition     = var.spot_worker_count >= 0 && var.spot_worker_count <= 4 && floor(var.spot_worker_count) == var.spot_worker_count
    error_message = "spot_worker_count must be an integer between 0 and 4."
  }

  validation {
    condition     = var.worker_count + var.spot_worker_count >= 1 && var.worker_count + var.spot_worker_count <= 6
    error_message = "worker_count + spot_worker_count must be between 1 and the hard FinOps cap of 6 workers."
  }
}

variable "master_disk_size_gb" {
  description = "pd-standard boot disk size in GiB for the master node."
  type        = number
  default     = 50

  validation {
    condition     = var.master_disk_size_gb >= 50 && var.master_disk_size_gb <= 200
    error_message = "master_disk_size_gb must be between 50 and 200 GiB."
  }
}

variable "worker_disk_size_gb" {
  description = "pd-standard boot disk size in GiB for each worker node."
  type        = number
  default     = 50

  validation {
    condition     = var.worker_disk_size_gb >= 50 && var.worker_disk_size_gb <= 200
    error_message = "worker_disk_size_gb must be between 50 and 200 GiB."
  }
}

variable "idle_delete_ttl" {
  description = "Dataproc idle auto-delete TTL in seconds (hard maximum 3600s)."
  type        = string
  default     = "1800s"

  validation {
    condition = try(
      can(regex("^[0-9]{1,5}s$", var.idle_delete_ttl)) &&
      tonumber(trimsuffix(var.idle_delete_ttl, "s")) >= 60 &&
      tonumber(trimsuffix(var.idle_delete_ttl, "s")) <= 3600,
      false
    )
    error_message = "idle_delete_ttl must be a seconds value such as 1800s between 60s and 3600s."
  }
}

variable "auto_delete_ttl" {
  description = "Dataproc hard auto-delete TTL in seconds (hard maximum 7200s)."
  type        = string
  default     = "7200s"

  validation {
    condition = try(
      can(regex("^[0-9]{1,5}s$", var.auto_delete_ttl)) &&
      tonumber(trimsuffix(var.auto_delete_ttl, "s")) >= 60 &&
      tonumber(trimsuffix(var.auto_delete_ttl, "s")) <= 7200,
      false
    )
    error_message = "auto_delete_ttl must be a seconds value such as 7200s between 60s and 7200s."
  }

  validation {
    condition = try(
      tonumber(trimsuffix(var.auto_delete_ttl, "s")) >= tonumber(trimsuffix(var.idle_delete_ttl, "s")),
      false
    )
    error_message = "auto_delete_ttl must be greater than or equal to idle_delete_ttl."
  }
}
