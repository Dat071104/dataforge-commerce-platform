variable "project_id" {
  description = "The approved DataForge project. No default project is inferred."
  type        = string

  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{4,28}[a-z0-9]$", var.project_id))
    error_message = "project_id must be an explicit lowercase Google Cloud project ID."
  }
}

variable "region" {
  description = "Approved deployment region."
  type        = string
  default     = "us-central1"
}

variable "zone" {
  description = "Single zone for the short-lived Airflow VM."
  type        = string
  default     = "us-central1-a"

  validation {
    condition     = startswith(var.zone, "${var.region}-")
    error_message = "zone must be in the configured region."
  }
}

variable "subnet_cidr" {
  description = "A CIDR verified against the project's current VPC inventory before apply."
  type        = string
  default     = null
  nullable    = true

  validation {
    condition     = var.subnet_cidr == null || can(cidrhost(var.subnet_cidr, 0))
    error_message = "subnet_cidr must be an explicit, valid IPv4 CIDR when the VM is enabled."
  }
}

variable "enable_vm" {
  description = "Create the short-lived, IAP-only Airflow VM. Defaults off."
  type        = bool
  default     = false

  validation {
    condition = !var.enable_vm || (
      var.enable_secrets &&
      var.airflow_service_account_email != null &&
      var.airflow_image != null &&
      var.subnet_cidr != null &&
      var.destroy_by != null
    )
    error_message = "VM creation requires the VM secrets, existing scoped service account, digest-pinned image, verified subnet CIDR, and destroy_by."
  }
}

variable "enable_secrets" {
  description = "Create the three VM-only Secret Manager values. Defaults off; may be applied before the VM."
  type        = bool
  default     = false

  validation {
    condition     = !var.enable_secrets || var.airflow_service_account_email != null
    error_message = "C8 secrets require the verified existing VM service account."
  }
}

variable "enable_runtime_iam" {
  description = "Create only the approved VM runtime IAM bindings before secrets and VM apply."
  type        = bool
  default     = false

  validation {
    condition     = !var.enable_runtime_iam || var.airflow_service_account_email != null
    error_message = "VM runtime IAM requires the explicitly verified Airflow service account."
  }
}

variable "airflow_service_account_email" {
  description = "The explicitly verified existing least-privilege Airflow service account. Do not create a key."
  type        = string
  default     = null
  nullable    = true

  validation {
    condition = var.airflow_service_account_email == null || can(regex(
      "^[a-z][a-z0-9-]*@${var.project_id}\\.iam\\.gserviceaccount\\.com$",
      var.airflow_service_account_email
    ))
    error_message = "airflow_service_account_email must belong to the explicit project."
  }
}

variable "airflow_image" {
  description = "CI-built Airflow runtime image, pinned by digest in the approved private Artifact Registry repository."
  type        = string
  default     = null
  nullable    = true

  validation {
    condition = var.airflow_image == null || can(regex(
      "^${var.region}-docker\\.pkg\\.dev/${var.project_id}/[a-z0-9-]+/[a-z0-9-]+@sha256:[0-9a-f]{64}$",
      var.airflow_image
    ))
    error_message = "airflow_image must be a digest-pinned image in the approved project's Artifact Registry."
  }
}

variable "airflow_startup_script" {
  description = "Optional startup script override. Defaults to the script bundled with the reviewed Airflow runtime image source."
  type        = string
  default     = null
  nullable    = true

  validation {
    condition     = var.airflow_startup_script == null || length(trimspace(var.airflow_startup_script)) > 0
    error_message = "airflow_startup_script must be non-empty when explicitly overridden."
  }
}

variable "weather_cloud_enabled" {
  description = "Explicit Airflow cloud execution gate; keep false until the C5 schedule preflight is complete."
  type        = bool
  default     = false
}

variable "destroy_by" {
  description = "UTC RFC3339 deadline no more than 120 hours after VM creation; copied to the VM destroy_by label."
  type        = string
  default     = null
  nullable    = true

  validation {
    condition     = var.destroy_by == null || can(regex("^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z$", var.destroy_by))
    error_message = "destroy_by must be a UTC RFC3339 timestamp ending in Z."
  }
}

variable "machine_type" {
  description = "VM shape. Week-7 default is e2-medium; soak_mode allows e2-standard-2."
  type        = string
  default     = "e2-medium"

  validation {
    condition     = contains(["e2-micro", "e2-small", "e2-medium", "e2-standard-2"], var.machine_type)
    error_message = "Choose e2-micro, e2-small, e2-medium, or (in soak_mode) e2-standard-2."
  }
}

variable "boot_disk_size_gb" {
  description = "C4-authorized boot disk size."
  type        = number
  default     = 30

  validation {
    condition     = var.boot_disk_size_gb >= 20 && var.boot_disk_size_gb <= 30 && floor(var.boot_disk_size_gb) == var.boot_disk_size_gb
    error_message = "The boot disk must be a whole number of GiB between 20 and 30."
  }
}

variable "boot_image" {
  description = "Google-maintained Debian image family for the VM host."
  type        = string
  default     = "projects/debian-cloud/global/images/family/debian-12"
}

variable "airflow_secret_payloads" {
  description = "Ephemeral one-time generated secret payloads keyed by the approved secret IDs. Values use provider write-only secret_data_wo and never enter state or saved plan files."
  type        = map(string)
  default     = {}
  sensitive   = true
  ephemeral   = true
}

variable "airflow_secret_data_version" {
  description = "Increment to add a new write-only version for each managed VM secret."
  type        = number
  default     = 1

  validation {
    condition     = var.airflow_secret_data_version >= 1
    error_message = "airflow_secret_data_version must be a positive integer."
  }
}

variable "soak_mode" {
  description = "Opt-in M5 soak options (allows e2-standard-2, persistent data disk, schedule, and 4h STOP backstop). Keeps Week-7 defaults when false."
  type        = bool
  default     = false
}

variable "soak_token" {
  description = "Eight-character lowercase alphanumeric soak token when soak_mode = true."
  type        = string
  default     = null
  nullable    = true

  validation {
    condition     = var.soak_token == null || can(regex("^[a-z0-9]{8}$", var.soak_token))
    error_message = "soak_token must be exactly 8 lowercase alphanumeric characters."
  }
}

variable "resource_prefix" {
  description = "Name prefix for network, firewall, disk, and VM resources. Preserves Week-7 default."
  type        = string
  default     = "dataforge-week7-airflow"

  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{2,40}[a-z0-9]$", var.resource_prefix))
    error_message = "resource_prefix must be a lowercase GCP resource prefix."
  }
}

variable "artifact_repository" {
  description = "Artifact Registry repository ID holding the digest-pinned Airflow image."
  type        = string
  default     = "dataforge-week7"
}

variable "secret_prefix" {
  description = "Secret Manager secret ID prefix. Week-7 default is 'airflow'."
  type        = string
  default     = "airflow"
}

variable "phase_label" {
  description = "Phase label applied to VM and Secret Manager resources."
  type        = string
  default     = "week7"
}

variable "extra_labels" {
  description = "Optional additional labels (for example G7 soak labels) merged onto VM/disk/secret resources."
  type        = map(string)
  default     = {}
}

variable "boot_disk_type" {
  description = "Boot disk type. Week-7 default is pd-standard; M5 soak uses pd-balanced."
  type        = string
  default     = "pd-standard"

  validation {
    condition     = contains(["pd-standard", "pd-balanced", "pd-ssd"], var.boot_disk_type)
    error_message = "boot_disk_type must be pd-standard, pd-balanced, or pd-ssd."
  }
}

variable "data_disk_size_gb" {
  description = "Optional persistent data disk size in GiB (0 disables attachment, preserving Week-7 default)."
  type        = number
  default     = 0

  validation {
    condition     = var.data_disk_size_gb == 0 || (var.data_disk_size_gb >= 10 && var.data_disk_size_gb <= 100 && floor(var.data_disk_size_gb) == var.data_disk_size_gb)
    error_message = "data_disk_size_gb must be 0 or an integer in 10..100 GiB."
  }
}

variable "data_disk_type" {
  description = "Persistent data disk type when data_disk_size_gb > 0."
  type        = string
  default     = "pd-balanced"
}

variable "termination_action" {
  description = "Instance termination action at max_run_duration. Week-7 uses DELETE; M5 soak uses STOP."
  type        = string
  default     = "DELETE"

  validation {
    condition     = contains(["DELETE", "STOP"], var.termination_action)
    error_message = "termination_action must be DELETE or STOP."
  }
}

variable "max_run_duration_seconds" {
  description = "Per-start/lifetime runtime backstop in seconds. Week-7 default is 432000 (120h); M5 soak uses 14400 (4h)."
  type        = number
  default     = 432000

  validation {
    condition     = var.max_run_duration_seconds >= 3600 && var.max_run_duration_seconds <= 432000
    error_message = "max_run_duration_seconds must be between 3600 and 432000."
  }
}

variable "deny_public_admin_firewall" {
  description = "When true, creates an explicit 0.0.0.0/0 deny rule for TCP 22/8080/3389 below IAP allow (priority 2000)."
  type        = bool
  default     = false
}

variable "enable_schedule" {
  description = "Attach a finite Compute Engine instance start/stop schedule policy. Defaults false for Week 7."
  type        = bool
  default     = false
}

variable "schedule_policy_name" {
  description = "Name of the Compute Engine instance schedule policy when enable_schedule is true."
  type        = string
  default     = null
  nullable    = true
}

variable "schedule_vm_start_cron" {
  description = "Cron schedule for VM start in schedule_time_zone."
  type        = string
  default     = "15 8 * * *"
}

variable "schedule_vm_stop_cron" {
  description = "Cron schedule for VM stop in schedule_time_zone."
  type        = string
  default     = "15 11 * * *"
}

variable "schedule_time_zone" {
  description = "IANA time zone for the Compute Engine instance schedule."
  type        = string
  default     = "Asia/Ho_Chi_Minh"
}

variable "schedule_start_time" {
  description = "RFC3339 UTC timestamp for schedule initiation (T0)."
  type        = string
  default     = null
  nullable    = true
}

variable "schedule_expiration_time" {
  description = "RFC3339 UTC timestamp for schedule expiration (E)."
  type        = string
  default     = null
  nullable    = true
}

variable "grant_compute_service_agent_schedule_role" {
  description = "Grant compute.instances.start/stop on this VM to the Compute Engine Service Agent."
  type        = bool
  default     = false
}

variable "schedule_role_id" {
  description = "Custom role ID for instance-scoped Compute Engine schedule start/stop permissions."
  type        = string
  default     = "m5ScheduleStartStop"
}
