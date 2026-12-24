variable "project_id" {
  description = "Approved DataForge GCP project ID."
  type        = string

  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{4,28}[a-z0-9]$", var.project_id))
    error_message = "project_id must be an explicit lowercase GCP project ID."
  }
}

variable "region" {
  description = "Approved GCP region matching existing DataForge data."
  type        = string
  default     = "us-central1"
}

variable "zone" {
  description = "Approved single GCP zone for the soak VM and persistent data disk."
  type        = string
  default     = "us-central1-a"

  validation {
    condition     = startswith(var.zone, "${var.region}-")
    error_message = "zone must belong to the configured region."
  }
}

variable "run_token" {
  description = "Eight-character lowercase alphanumeric M5 run token (U)."
  type        = string

  validation {
    condition     = can(regex("^[a-z0-9]{8}$", var.run_token))
    error_message = "run_token must be exactly 8 lowercase alphanumeric characters."
  }
}

variable "t0_timestamp" {
  description = "Frozen UTC RFC3339 timestamp for soak initiation (T0)."
  type        = string

  validation {
    condition     = can(regex("^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z$", var.t0_timestamp))
    error_message = "t0_timestamp must be UTC RFC3339 ending in Z."
  }
}

variable "e_timestamp" {
  description = "Optional UTC RFC3339 timestamp for soak schedule end (must equal T0 + 336h when set)."
  type        = string
  default     = null
  nullable    = true

  validation {
    condition     = var.e_timestamp == null || can(regex("^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z$", var.e_timestamp))
    error_message = "e_timestamp must be UTC RFC3339 ending in Z."
  }
  validation {
    condition     = var.e_timestamp == null || var.e_timestamp == timeadd(var.t0_timestamp, "336h")
    error_message = "e_timestamp must equal t0_timestamp + 336h (14 exact daily soak windows)."
  }
}

variable "r_timestamp" {
  description = "Required absolute UTC RFC3339 timestamp for final soak cleanup cap (T0 + 504h)."
  type        = string
  nullable    = false

  validation {
    condition     = can(regex("^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z$", var.r_timestamp))
    error_message = "r_timestamp must be UTC RFC3339 ending in Z."
  }
  validation {
    condition     = var.r_timestamp == timeadd(var.t0_timestamp, "504h")
    error_message = "r_timestamp must equal t0_timestamp + 504h (21 days from T0)."
  }
}

variable "ttl_label" {
  description = "Optional G7 TTL date label (derived from R = T0 + 504h when omitted)."
  type        = string
  default     = null
  nullable    = true

  validation {
    condition     = var.ttl_label == null || can(regex("^[0-9]{4}-[0-9]{2}-[0-9]{2}$", var.ttl_label))
    error_message = "ttl_label must use YYYY-MM-DD format."
  }
  validation {
    condition     = var.ttl_label == null || var.ttl_label == substr(timeadd(var.t0_timestamp, "504h"), 0, 10)
    error_message = "ttl_label must match the date of T0 + 504h (R)."
  }
}

variable "purpose_label" {
  description = "G7 purpose label applied across isolated M5 soak resources."
  type        = string
  default     = "soak"
}

variable "enable_apis" {
  description = "Enable only missing M5 GCP APIs named in the approved plan."
  type        = bool
  default     = false
}

variable "enable_closeout" {
  description = "M8.3 closeout mode: retain only accepted soak datasets, the transport bucket, CI scratch datasets and (by default) the protected data disk; retire all approved M5 runtime/IAM/observability resources; never create resources."
  type        = bool
  default     = false
}

variable "closeout_destroy_soak_data_disk" {
  description = "M8.3 closeout only: request destruction of the 40 GiB data disk only after a separate owner-approved disk-destruction decision and verified durable backup. Requires enable_closeout=true; static lifecycle prevent_destroy=true remains and will reject the destroy until a separately reviewed lifecycle change removes it."
  type        = bool
  default     = false

  validation {
    condition     = !var.closeout_destroy_soak_data_disk || var.enable_closeout
    error_message = "closeout_destroy_soak_data_disk requires enable_closeout=true."
  }
}

variable "enable_foundation" {
  description = "Create isolated soak datasets, transport bucket, AR repo, service accounts, and Secret Manager shells."
  type        = bool
  default     = false
}

variable "enable_iam" {
  description = "Create least-privilege M5 IAM bindings scoped to soak resources only."
  type        = bool
  default     = false
}

variable "temporary_ar_writer_enabled" {
  description = "Grant temporary repo-scoped AR writer to Airflow SA during VM image build; disable before soak activation."
  type        = bool
  default     = false
}

variable "enable_weather_job" {
  description = "Create the isolated M5 Cloud Run v2 weather job."
  type        = bool
  default     = false

  validation {
    condition = !var.enable_weather_job || (
      var.enable_foundation &&
      var.weather_image != null &&
      (
        var.vm_mode != "build" ||
        (
          var.temporary_ar_writer_enabled &&
          var.build_bundle_gcs_uri != null &&
          var.build_bundle_sha256 != null &&
          var.build_commit_sha != null
        )
      )
    )
    error_message = "enable_weather_job requires enable_foundation=true and a digest-pinned weather_image; vm_mode='build' additionally requires temporary_ar_writer_enabled=true and build bundle inputs."
  }
}

variable "enable_secret_versions" {
  description = "Write Secret Manager versions from airflow_secret_payloads (write-only)."
  type        = bool
  default     = false
}

variable "vm_mode" {
  description = "M5 VM operating mode: 'build' for Stage (c1) bounded image build/push only, or 'runtime' for Stage (c2)/(d) Airflow soak."
  type        = string
  default     = "runtime"

  validation {
    condition     = contains(["build", "runtime"], var.vm_mode)
    error_message = "vm_mode must be 'build' (Stage c1) or 'runtime' (Stage c2/d)."
  }
}

variable "enable_vm" {
  description = "Create the isolated scheduled-uptime soak VM, private VPC/NAT, firewalls, and 40 GiB persistent data disk."
  type        = bool
  default     = false

  validation {
    condition = !var.enable_vm || (
      var.enable_foundation &&
      var.enable_secret_versions &&
      var.subnet_cidr != null &&
      (
        (
          var.vm_mode == "runtime" &&
          var.airflow_image != null &&
          var.build_commit_sha != null &&
          !var.temporary_ar_writer_enabled
        ) ||
        (
          var.vm_mode == "build" &&
          var.temporary_ar_writer_enabled &&
          var.build_bundle_gcs_uri != null &&
          var.build_bundle_sha256 != null &&
          var.build_commit_sha != null
        )
      )
    )
    error_message = "enable_vm requires foundation, secrets, and subnet_cidr; runtime mode requires digest-pinned airflow_image, build_commit_sha provenance, and temporary_ar_writer_enabled=false; build mode requires temporary_ar_writer_enabled=true and build bundle inputs."
  }
}

variable "enable_schedule" {
  description = "Attach the finite 14-day Compute Engine start/stop schedule to the soak VM."
  type        = bool
  default     = false

  validation {
    condition     = !var.enable_schedule || (var.enable_vm && var.vm_mode != "build")
    error_message = "enable_schedule requires enable_vm=true and vm_mode != 'build'."
  }
}

variable "enable_monitoring" {
  description = "Create M5 log-based metrics, alert policies, and SLO dashboard."
  type        = bool
  default     = false

  validation {
    condition = !var.enable_monitoring || (
      var.c9_email_notification_channel_name != null &&
      (
        var.vm_mode != "build" ||
        (
          var.temporary_ar_writer_enabled &&
          var.build_bundle_gcs_uri != null &&
          var.build_bundle_sha256 != null &&
          var.build_commit_sha != null
        )
      )
    )
    error_message = "enable_monitoring requires the existing C9 email notification channel name; vm_mode='build' additionally requires temporary_ar_writer_enabled=true and build bundle inputs."
  }
}

variable "enable_alert_policies" {
  description = "Enable alert policy notifications (keep false during inactive runtime; set true only at Part D activation)."
  type        = bool
  default     = false

  validation {
    condition     = !var.enable_alert_policies || (var.enable_monitoring && var.vm_mode != "build")
    error_message = "enable_alert_policies requires enable_monitoring=true and vm_mode != 'build'."
  }
}

variable "enable_budget" {
  description = "Create the informational USD 25 M5-filtered alerts-only budget when billing permissions permit."
  type        = bool
  default     = false

  validation {
    condition     = !var.enable_budget || (var.billing_account_id != null && var.c9_email_notification_channel_name != null && var.vm_mode != "build")
    error_message = "enable_budget requires billing_account_id, c9_email_notification_channel_name, and vm_mode != 'build'."
  }
}

variable "subnet_cidr" {
  description = "Privately frozen non-overlapping IPv4 CIDR for the soak VPC subnet."
  type        = string
  default     = null
  nullable    = true

  validation {
    condition     = var.subnet_cidr == null || can(cidrhost(var.subnet_cidr, 0))
    error_message = "subnet_cidr must be a valid IPv4 CIDR."
  }
}

variable "boot_image" {
  description = "Google-maintained Debian image family for the soak VM."
  type        = string
  default     = "projects/debian-cloud/global/images/family/debian-12"
}

variable "airflow_image" {
  description = "Digest-pinned Airflow/dbt image inside the M5 Artifact Registry repository."
  type        = string
  default     = null
  nullable    = true

  validation {
    condition = var.airflow_image == null || (
      can(regex(
        "^${var.region}-docker\\.pkg\\.dev/${var.project_id}/dataforge-m5-${var.run_token}/[a-z0-9-]+@sha256:[0-9a-f]{64}$",
        var.airflow_image
      ))
      && length(toset(split("", split("@sha256:", var.airflow_image)[1]))) > 1
    )
    error_message = "airflow_image must use a real non-placeholder @sha256 digest inside dataforge-m5-<run_token>."
  }
}

variable "weather_image" {
  description = "Digest-pinned soak weather job image inside the M5 Artifact Registry repository."
  type        = string
  default     = null
  nullable    = true

  validation {
    condition = var.weather_image == null || (
      can(regex(
        "^${var.region}-docker\\.pkg\\.dev/${var.project_id}/dataforge-m5-${var.run_token}/[a-z0-9-]+@sha256:[0-9a-f]{64}$",
        var.weather_image
      ))
      && length(toset(split("", split("@sha256:", var.weather_image)[1]))) > 1
    )
    error_message = "weather_image must use a real non-placeholder @sha256 digest inside dataforge-m5-<run_token>."
  }
}

variable "airflow_startup_script" {
  description = "Optional startup script override. Defaults to deploy/airflow_vm/startup.sh."
  type        = string
  default     = null
  nullable    = true
}

variable "airflow_dag_enabled" {
  description = "Keep false until Part D activation; controls DAG cloud execution metadata flag."
  type        = bool
  default     = false

  validation {
    condition     = !var.airflow_dag_enabled || var.vm_mode != "build"
    error_message = "airflow_dag_enabled must remain false when vm_mode='build'."
  }
}

variable "build_bundle_gcs_uri" {
  description = "Stage (c1) exact GCS URI inside the M5 transport bucket for the verified git bundle."
  type        = string
  default     = null
  nullable    = true

  validation {
    condition = var.build_bundle_gcs_uri == null || can(regex(
      "^gs://${var.project_id}-dataforge-m5-${var.run_token}/[A-Za-z0-9._/-]+\\.bundle$",
      var.build_bundle_gcs_uri
    ))
    error_message = "build_bundle_gcs_uri must reside inside gs://<project_id>-dataforge-m5-<run_token>/ and end with .bundle."
  }
}

variable "build_bundle_sha256" {
  description = "Stage (c1) expected lowercase SHA-256 hex digest of build_bundle_gcs_uri."
  type        = string
  default     = null
  nullable    = true

  validation {
    condition     = var.build_bundle_sha256 == null || can(regex("^[0-9a-f]{64}$", var.build_bundle_sha256))
    error_message = "build_bundle_sha256 must be a 64-character lowercase hex SHA-256 digest."
  }
}

variable "build_commit_sha" {
  description = "Exact 40-char source commit SHA built from the M5 bundle and retained as runtime provenance."
  type        = string
  default     = null
  nullable    = true

  validation {
    condition     = var.build_commit_sha == null || can(regex("^[0-9a-f]{40}$", var.build_commit_sha))
    error_message = "build_commit_sha must be a 40-character lowercase hex commit SHA."
  }
}

variable "build_receipt_gcs_uri" {
  description = "Optional Stage (c1) GCS URI in the M5 transport bucket for the image digest receipt JSON."
  type        = string
  default     = null
  nullable    = true

  validation {
    condition = var.build_receipt_gcs_uri == null || can(regex(
      "^gs://${var.project_id}-dataforge-m5-${var.run_token}/build_receipts/[A-Za-z0-9._/-]+\\.json$",
      var.build_receipt_gcs_uri
    ))
    error_message = "build_receipt_gcs_uri must reside inside gs://<project_id>-dataforge-m5-<run_token>/build_receipts/ and end with .json."
  }
}

variable "airflow_secret_payloads" {
  description = "Ephemeral write-only secret payloads for fernet, metadata_db_password, admin_password, source_db_password. Never stored in state or saved plan files."
  type        = map(string)
  default     = {}
  sensitive   = true
  ephemeral   = true
}

variable "secret_data_version" {
  description = "Increment only for an approved write-only secret rotation."
  type        = number
  default     = 1

  validation {
    condition     = var.secret_data_version >= 1
    error_message = "secret_data_version must be >= 1."
  }
}

variable "schedule_vm_start_cron" {
  description = "Proposed O3 daily VM start cron in Asia/Ho_Chi_Minh."
  type        = string
  default     = "15 8 * * *"
}

variable "schedule_vm_stop_cron" {
  description = "Proposed O3 daily VM stop cron in Asia/Ho_Chi_Minh."
  type        = string
  default     = "15 11 * * *"
}

variable "schedule_time_zone" {
  description = "IANA timezone for the finite soak schedule."
  type        = string
  default     = "Asia/Ho_Chi_Minh"
}

variable "ci_pr_dataset_ids" {
  description = "Explicitly enumerated PR scratch dataset IDs (dbt_ci_pr_<number>) for M5 CI."
  type        = list(string)
  default     = []

  validation {
    condition     = alltrue([for id in var.ci_pr_dataset_ids : can(regex("^dbt_ci_pr_[0-9]+$", id))])
    error_message = "ci_pr_dataset_ids may contain only explicit dbt_ci_pr_<number> datasets."
  }
}

variable "w9_ci_service_account_email" {
  description = "Existing verified W9 CI service account email granted editor only on enumerated ci_pr_dataset_ids."
  type        = string
  default     = null
  nullable    = true
}

variable "c9_email_notification_channel_name" {
  description = "Existing C9 email notification channel resource name; never replaced or edited."
  type        = string
  default     = null
  nullable    = true
}

variable "billing_account_id" {
  description = "Linked Cloud Billing account ID when enable_budget is true."
  type        = string
  default     = null
  nullable    = true
}

variable "budget_amount_units" {
  description = "Informational alerts-only budget amount in currency units (default USD 25)."
  type        = string
  default     = "25"
}

variable "budget_currency_code" {
  description = "ISO currency code for the alerts-only budget (e.g. USD or VND equivalent)."
  type        = string
  default     = "USD"
}
