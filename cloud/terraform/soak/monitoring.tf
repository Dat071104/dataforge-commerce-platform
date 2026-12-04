locals {
  soak_log_metrics = {
    dq_failure = {
      name        = "m5_${var.run_token}_dq_failure"
      event_type  = "DQ_GATE_FAILED"
      description = "Counts M5 soak P1/P2 DQ gate failures."
    }
    heartbeat = {
      name        = "m5_${var.run_token}_heartbeat"
      event_type  = "SOAK_HEARTBEAT"
      description = "Counts M5 soak daily DAG completion heartbeats."
    }
    cost = {
      name        = "m5_${var.run_token}_cost"
      event_type  = "SOAK_COST_EVENT"
      description = "Counts M5 soak daily cost warning events."
    }
    freshness = {
      name        = "m5_${var.run_token}_freshness_breach"
      event_type  = "FRESHNESS_BREACH"
      description = "Counts M5 soak P1 freshness breaches aligned to the 10:00 ICT SLO window."
    }
  }
}

resource "google_logging_metric" "soak" {
  for_each = var.enable_monitoring ? local.soak_log_metrics : {}

  project     = var.project_id
  name        = each.value.name
  description = each.value.description
  filter      = <<-EOT
    logName="projects/${var.project_id}/logs/dataforge-m5-${var.run_token}"
    AND jsonPayload.event_type="${each.value.event_type}"
    AND jsonPayload.phase="m5"
  EOT

  metric_descriptor {
    metric_kind  = "DELTA"
    value_type   = "INT64"
    unit         = "1"
    display_name = "DataForge M5 ${each.key}"

    labels {
      key         = "severity"
      value_type  = "STRING"
      description = "Structured event severity."
    }
  }

  label_extractors = {
    severity = "EXTRACT(jsonPayload.severity)"
  }

  depends_on = [google_project_service.soak]
}

resource "google_monitoring_alert_policy" "dq_p1" {
  count        = var.enable_monitoring ? 1 : 0
  project      = var.project_id
  display_name = "m5-${var.run_token}-dq-p1"
  combiner     = "OR"
  enabled      = var.enable_alert_policies
  severity     = "ERROR"

  notification_channels = [var.c9_email_notification_channel_name]

  documentation {
    content   = <<-EOT
      M5 soak P1 data-quality failure detected on isolated m_soak_* datasets.
      Runbook: https://github.com/Dat071104/dataforge-commerce-platform/blob/main/docs/week9/runbooks/DQ_GATE_FAILED.md
    EOT
    mime_type = "text/markdown"
  }

  conditions {
    display_name = "M5 P1 DQ failure"

    condition_threshold {
      filter          = "metric.type=\"logging.googleapis.com/user/${google_logging_metric.soak["dq_failure"].name}\" AND metric.label.severity=\"P1\""
      comparison      = "COMPARISON_GT"
      threshold_value = 0
      duration        = "0s"

      aggregations {
        alignment_period     = "60s"
        per_series_aligner   = "ALIGN_DELTA"
        cross_series_reducer = "REDUCE_SUM"
      }

      trigger {
        count = 1
      }
    }
  }

  alert_strategy {
    auto_close           = "3600s"
    notification_prompts = ["OPENED"]
  }

  user_labels = local.common_labels
}

resource "google_monitoring_alert_policy" "deadman" {
  count        = var.enable_monitoring ? 1 : 0
  project      = var.project_id
  display_name = "m5-${var.run_token}-deadman"
  combiner     = "OR"
  enabled      = var.enable_alert_policies
  severity     = "WARNING"

  notification_channels = [var.c9_email_notification_channel_name]

  documentation {
    content   = <<-EOT
      No M5 soak completion heartbeat observed within 26 hours across the daily 08:15-11:15 Asia/Ho_Chi_Minh window (24h cadence + 2h jitter buffer, avoiding off-hours false alerts).
      Verify VM schedule start/stop, Airflow scheduler health, and soak run_metadata.
      Keep enable_alert_policies=false before T0 and after schedule expiration E (or use a bounded Cloud Monitoring snooze during maintenance).
      Runbook: https://github.com/Dat071104/dataforge-commerce-platform/blob/main/docs/week9/runbooks/DQ_HEARTBEAT.md
    EOT
    mime_type = "text/markdown"
  }

  conditions {
    display_name = "Missing M5 soak heartbeat for 26h"

    condition_absent {
      filter   = "metric.type=\"logging.googleapis.com/user/${google_logging_metric.soak["heartbeat"].name}\""
      duration = "93600s"

      aggregations {
        alignment_period     = "60s"
        per_series_aligner   = "ALIGN_DELTA"
        cross_series_reducer = "REDUCE_SUM"
      }

      trigger {
        count = 1
      }
    }
  }

  alert_strategy {
    auto_close           = "3600s"
    notification_prompts = ["OPENED"]
  }

  user_labels = local.common_labels
}

resource "google_monitoring_alert_policy" "freshness" {
  count        = var.enable_monitoring ? 1 : 0
  project      = var.project_id
  display_name = "m5-${var.run_token}-freshness-slo"
  combiner     = "OR"
  enabled      = var.enable_alert_policies
  severity     = "ERROR"

  notification_channels = [var.c9_email_notification_channel_name]

  documentation {
    content   = <<-EOT
      M5 soak missed the 10:00 Asia/Ho_Chi_Minh publication SLO deadline during an active scheduled window (08:15-11:15 ICT).
      Evaluated only when enable_alert_policies=true inside [T0, E] so off-hours/stopped windows emit zero false alerts.
      Runbook: https://github.com/Dat071104/dataforge-commerce-platform/blob/main/docs/week9/runbooks/FRESHNESS_BREACH.md
    EOT
    mime_type = "text/markdown"
  }

  conditions {
    display_name = "M5 P1 10:00 ICT SLO freshness breach"

    condition_threshold {
      filter          = "metric.type=\"logging.googleapis.com/user/${google_logging_metric.soak["freshness"].name}\" AND metric.label.severity=\"P1\""
      comparison      = "COMPARISON_GT"
      threshold_value = 0
      duration        = "0s"

      aggregations {
        alignment_period     = "60s"
        per_series_aligner   = "ALIGN_DELTA"
        cross_series_reducer = "REDUCE_SUM"
      }

      trigger {
        count = 1
      }
    }
  }

  alert_strategy {
    auto_close           = "3600s"
    notification_prompts = ["OPENED"]
  }

  user_labels = local.common_labels
}

resource "google_monitoring_alert_policy" "cost_warning" {
  count        = var.enable_monitoring ? 1 : 0
  project      = var.project_id
  display_name = "m5-${var.run_token}-cost-warning"
  combiner     = "OR"
  enabled      = var.enable_alert_policies
  severity     = "WARNING"

  notification_channels = [var.c9_email_notification_channel_name]

  documentation {
    content   = <<-EOT
      M5 soak daily cost-warning log event observed; inspect BigQuery job bytes billed and VM uptime.
    EOT
    mime_type = "text/markdown"
  }

  conditions {
    display_name = "M5 soak cost warning emitted"

    condition_threshold {
      filter          = "metric.type=\"logging.googleapis.com/user/${google_logging_metric.soak["cost"].name}\""
      comparison      = "COMPARISON_GT"
      threshold_value = 0
      duration        = "0s"

      aggregations {
        alignment_period     = "60s"
        per_series_aligner   = "ALIGN_DELTA"
        cross_series_reducer = "REDUCE_SUM"
      }

      trigger {
        count = 1
      }
    }
  }

  alert_strategy {
    auto_close           = "3600s"
    notification_prompts = ["OPENED"]
  }

  user_labels = local.common_labels
}

resource "google_monitoring_dashboard" "soak_slo" {
  count   = var.enable_monitoring ? 1 : 0
  project = var.project_id

  dashboard_json = jsonencode({
    displayName = "m5-${var.run_token}-slo"
    mosaicLayout = {
      columns = 12
      tiles = [
        {
          width  = 6
          height = 4
          widget = {
            title = "M5 Soak Heartbeats"
            xyChart = {
              dataSets = [
                {
                  timeSeriesQuery = {
                    timeSeriesFilter = {
                      filter = "metric.type=\"logging.googleapis.com/user/${google_logging_metric.soak["heartbeat"].name}\""
                    }
                  }
                }
              ]
            }
          }
        },
        {
          xPos   = 6
          width  = 6
          height = 4
          widget = {
            title = "M5 Soak DQ Failures"
            xyChart = {
              dataSets = [
                {
                  timeSeriesQuery = {
                    timeSeriesFilter = {
                      filter = "metric.type=\"logging.googleapis.com/user/${google_logging_metric.soak["dq_failure"].name}\""
                    }
                  }
                }
              ]
            }
          }
        }
      ]
    }
  })

  depends_on = [google_project_service.soak]
}
