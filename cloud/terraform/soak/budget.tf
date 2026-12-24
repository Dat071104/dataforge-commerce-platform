locals {
  budget_start_parts = split("-", local.budget_period_start_date)
  budget_end_parts   = split("-", local.budget_period_end_date)
}

resource "google_billing_budget" "soak_forecast" {
  count           = local.budget_active ? 1 : 0
  billing_account = var.billing_account_id
  display_name    = "m5-${var.run_token}-forecast"

  budget_filter {
    projects               = [format("projects/%s", data.google_project.target.number)]
    credit_types_treatment = "EXCLUDE_ALL_CREDITS"
    labels = {
      phase = "m5"
    }

    custom_period {
      start_date {
        year  = tonumber(local.budget_start_parts[0])
        month = tonumber(local.budget_start_parts[1])
        day   = tonumber(local.budget_start_parts[2])
      }
      end_date {
        year  = tonumber(local.budget_end_parts[0])
        month = tonumber(local.budget_end_parts[1])
        day   = tonumber(local.budget_end_parts[2])
      }
    }
  }

  amount {
    specified_amount {
      currency_code = var.budget_currency_code
      units         = var.budget_amount_units
    }
  }

  threshold_rules {
    threshold_percent = 0.5
  }
  threshold_rules {
    threshold_percent = 0.9
  }
  threshold_rules {
    threshold_percent = 1.0
  }

  all_updates_rule {
    monitoring_notification_channels = [
      var.c9_email_notification_channel_name,
    ]
    disable_default_iam_recipients = true
  }

  depends_on = [google_project_service.soak]
}
