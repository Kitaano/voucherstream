terraform {
  required_version = ">= 1.5"
  required_providers {
    google = {
      source  = "hashicorp/google"
      version = ">= 6.0"
    }
  }
}

provider "google" {
  project = var.project_id
  region  = var.region
}

# 1. Turn on the APIs this project needs
resource "google_project_service" "apis" {
  for_each           = toset(["bigquery.googleapis.com", "bigquerystorage.googleapis.com", "iam.googleapis.com"])
  service            = each.value
  disable_on_destroy = false
}

# 2. A service account for Spark, with only the roles it needs
resource "google_service_account" "pipeline" {
  account_id   = "voucherstream-pipeline"
  display_name = "VoucherStream Spark writer"
  depends_on   = [google_project_service.apis]
}

resource "google_project_iam_member" "pipeline_roles" {
  for_each = toset(["roles/bigquery.dataEditor", "roles/bigquery.jobUser"])
  project  = var.project_id
  role     = each.value
  member   = "serviceAccount:${google_service_account.pipeline.email}"
}

# 3. One dataset per layer
resource "google_bigquery_dataset" "layers" {
  for_each                   = toset(["voucher_raw", "voucher_clean", "voucher_marts"])
  dataset_id                 = each.value
  location                   = var.bq_location
  delete_contents_on_destroy = true
  depends_on                 = [google_project_service.apis]
}

# 4. Raw landing table: one row per CDC event
resource "google_bigquery_table" "cdc_events" {
  dataset_id          = google_bigquery_dataset.layers["voucher_raw"].dataset_id
  table_id            = "cdc_events"
  deletion_protection = false
  clustering          = ["table_name"]

  time_partitioning {
    type  = "DAY"
    field = "ingested_at"
  }

  schema = jsonencode([
    { name = "topic", type = "STRING" },
    { name = "kafka_partition", type = "INT64" },
    { name = "kafka_offset", type = "INT64" },
    { name = "kafka_ts", type = "TIMESTAMP" },
    { name = "table_name", type = "STRING" },
    { name = "op", type = "STRING" },
    { name = "lsn", type = "INT64" },
    { name = "debezium_ts_ms", type = "INT64" },
    { name = "before_json", type = "STRING" },
    { name = "after_json", type = "STRING" },
    { name = "ingested_at", type = "TIMESTAMP" },
  ])
}

# 5. Fraud alerts written by Spark
resource "google_bigquery_table" "fraud_alerts" {
  dataset_id          = google_bigquery_dataset.layers["voucher_marts"].dataset_id
  table_id            = "fraud_alerts"
  deletion_protection = false

  time_partitioning {
    type  = "DAY"
    field = "window_start"
  }

  schema = jsonencode([
    { name = "window_start", type = "TIMESTAMP" },
    { name = "window_end", type = "TIMESTAMP" },
    { name = "user_id", type = "INT64" },
    { name = "rule", type = "STRING" },
    { name = "payment_count", type = "INT64" },
    { name = "failed_count", type = "INT64" },
    { name = "total_amount", type = "NUMERIC" },
    { name = "detected_at", type = "TIMESTAMP" },
  ])
}

# 6. Clean layer: typed, deduplicated views over the raw events
resource "google_bigquery_table" "clean" {
  for_each            = toset(["orders", "payments", "redemptions", "users", "brands"])
  dataset_id          = google_bigquery_dataset.layers["voucher_clean"].dataset_id
  table_id            = each.value
  deletion_protection = false

  view {
    query          = templatefile("${path.module}/sql/clean_${each.value}.sql", { project = var.project_id })
    use_legacy_sql = false
  }
  depends_on = [google_bigquery_table.cdc_events]
}

# 7. Marts: business-ready views for the dashboard
resource "google_bigquery_table" "marts" {
  for_each            = toset(["gmv_by_brand_hourly", "payment_success_hourly", "payment_failure_reasons", "redemption_by_brand", "high_value_first_orders"])
  dataset_id          = google_bigquery_dataset.layers["voucher_marts"].dataset_id
  table_id            = each.value
  deletion_protection = false

  view {
    query          = templatefile("${path.module}/sql/mart_${each.value}.sql", { project = var.project_id })
    use_legacy_sql = false
  }
  depends_on = [google_bigquery_table.clean]
}

output "service_account_email" {
  value = google_service_account.pipeline.email
}
