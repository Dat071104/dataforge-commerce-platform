locals {
  soak_log_metrics = {
    dq_failure = {
      name        = "m5_${var.run_token}_dq_failure"
      filter_expr = "(jsonPayload.event_type=\"DQ_GATE_FAILED\" OR jsonPayload.event_type=\"SOAK_DEADLINE_MISSED\")"
      description = "Counts M5 soak P1/P2 DQ gate failures and m5.2 SOAK_DEADLINE_MISSED SLO breaches."
    }
    heartbeat = {
      name        = "m5_${var.run_token}_heartbeat"
      filter_expr = "jsonPayload.event_type=\"SOAK_HEARTBEAT\""
      description = "Counts M5 soak daily DAG completion heartbeats."
    }
    cost = {
      name        = "m5_${var.run_token}_cost"
      filter_expr = "jsonPayload.event_type=\"SOAK_COST_EVENT\""
      description = "Counts M5 soak daily cost warning events."
    }
  }
}

resource "google_logging_metric" "soak" {
  for_each = local.monitoring_active ? local.soak_log_metrics : {}

  project     = var.project_id
  name        = each.value.name
  description = each.value.description
  filter      = <<-EOT
    logName="projects/${var.project_id}/logs/dataforge-m5-${var.run_token}"
    AND ${each.value.filter_expr}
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

    labels {
      key         = "event_type"
      value_type  = "STRING"
      description = "Structured M5 event type."
    }
  }

  label_extractors = {
    severity   = "EXTRACT(jsonPayload.severity)"
    event_type = "EXTRACT(jsonPayload.event_type)"
  }

  depends_on = [google_project_service.soak]
}

resource "google_monitoring_alert_policy" "dq_p1" {
  count        = local.monitoring_active ? 1 : 0
  project      = var.project_id
  display_name = "m5-${var.run_token}-dq-p1"
  combiner     = "OR"
  enabled      = var.enable_alert_policies
  severity     = "ERROR"

  notification_channels = [var.c9_email_notification_channel_name]

  documentation {
    content   = <<-EOT
      M5 soak P1 data-quality failure or 10:00 Asia/Ho_Chi_Minh publication SLO deadline miss (SOAK_DEADLINE_MISSED) detected on isolated m_soak_* datasets.
      Runbooks: https://github.com/Dat071104/dataforge-commerce-platform/blob/main/docs/week9/runbooks/DQ_GATE_FAILED.md and https://github.com/Dat071104/dataforge-commerce-platform/blob/main/docs/week9/runbooks/FRESHNESS_BREACH.md
    EOT
    mime_type = "text/markdown"
  }

  conditions {
    display_name = "M5 P1 DQ failure"

    condition_threshold {
      filter          = "metric.type=\"logging.googleapis.com/user/${google_logging_metric.soak["dq_failure"].name}\" AND resource.type=\"global\" AND metric.label.severity=\"P1\" AND metric.label.event_type=\"DQ_GATE_FAILED\""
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

  conditions {
    display_name = "M5 10:00 ICT SLO deadline missed (SOAK_DEADLINE_MISSED)"

    condition_threshold {
      filter          = "metric.type=\"logging.googleapis.com/user/${google_logging_metric.soak["dq_failure"].name}\" AND resource.type=\"global\" AND metric.label.event_type=\"SOAK_DEADLINE_MISSED\""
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
  count        = local.monitoring_active ? 1 : 0
  project      = var.project_id
  display_name = "m5-${var.run_token}-deadman"
  combiner     = "OR"
  enabled      = var.enable_alert_policies
  severity     = "WARNING"

  notification_channels = [var.c9_email_notification_channel_name]

  documentation {
    content   = <<-EOT
      Window-gated M5 soak dead-man alert: evaluates strictly during 10:05-10:59 Asia/Ho_Chi_Minh (03:05-03:59 UTC) inside the active finite window [T0, E) (${var.t0_timestamp} .. ${local.e_timestamp}).
      Fires if no SOAK_HEARTBEAT arrived in the trailing 4-hour daily run window (06:05-10:59 ICT), remains quiet outside the window, and becomes auto-inert at E without manual intervention.
      Offline CI tests Terraform validation and simulated VM-off/window/post-E PromQL logic; live Cloud Monitoring PromQL evaluation with the VM off remains UNVERIFIED until Stage c2/d live test.
      Runbook: https://github.com/Dat071104/dataforge-commerce-platform/blob/main/docs/week9/runbooks/DQ_HEARTBEAT.md
    EOT
    mime_type = "text/markdown"
  }

  conditions {
    display_name = "Missing M5 soak heartbeat during 10:05-10:59 ICT window inside [T0, E)"

    condition_prometheus_query_language {
      query                     = "absent_over_time(logging_googleapis_com:user_${google_logging_metric.soak["heartbeat"].name}{monitored_resource=\"global\"}[4h]) and on() (hour(vector(time())) == 3 and minute(vector(time())) >= 5 and vector(time()) >= ${local.t0_epoch_seconds} and vector(time()) < ${local.e_epoch_seconds})"
      duration                  = "300s"
      evaluation_interval       = "60s"
      disable_metric_validation = true
    }
  }

  alert_strategy {
    auto_close           = "3600s"
    notification_prompts = ["OPENED"]
  }

  user_labels = local.common_labels
}

resource "google_monitoring_alert_policy" "cost_warning" {
  count        = local.monitoring_active ? 1 : 0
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
      filter          = "metric.type=\"logging.googleapis.com/user/${google_logging_metric.soak["cost"].name}\" AND resource.type=\"global\""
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
  count   = local.monitoring_active ? 1 : 0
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
