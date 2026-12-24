locals {
  soak_datasets = {
    m_soak_raw   = "Isolated M5 soak raw/landing dataset; synthetic data only."
    m_soak_core  = "Isolated M5 soak core dimensional/fact candidates; synthetic data only."
    m_soak_marts = "Isolated M5 soak versioned Gold marts and WAP publication views; synthetic data only."
    m_soak_dq    = "Isolated M5 soak dq_results, quarantine, run_metadata, and failure tables."
  }
}

resource "google_bigquery_dataset" "soak" {
  for_each = local.retained_containers_active ? local.soak_datasets : {}

  project                     = var.project_id
  dataset_id                  = each.key
  location                    = var.region
  default_table_expiration_ms = 1814400000 # 21 days; every object also capped at explicit R.
  delete_contents_on_destroy  = false
  labels                      = local.common_labels
  description                 = each.value

  lifecycle {
    prevent_destroy = true
  }

  depends_on = [google_project_service.soak]
}

resource "google_bigquery_dataset" "ci_pr" {
  for_each = local.retained_containers_active ? toset(var.ci_pr_dataset_ids) : toset([])

  project                     = var.project_id
  dataset_id                  = each.value
  location                    = var.region
  default_table_expiration_ms = 86400000 # 24 hours max for PR scratch datasets.
  delete_contents_on_destroy  = true
  labels                      = merge(local.common_labels, { purpose = "ci-pr-scratch" })
  description                 = "Enumerated M5 PR scratch dataset; 24-hour table TTL and reconciled cleanup."

  depends_on = [google_project_service.soak]
}
