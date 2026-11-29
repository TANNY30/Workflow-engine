# --- Cloud Function (2nd Gen): Scheduled Health & Ledger Balance Conservation Reconciler ---

resource "google_storage_bucket" "fn_source_bucket" {
  name                        = "${var.gcp_project}-chronos-fn-src"
  location                    = var.gcp_region
  uniform_bucket_level_access = true
  force_destroy               = true
  labels                      = local.common_labels
  depends_on                  = [google_project_service.enabled_apis]
}

data "archive_file" "reconciler_zip" {
  type        = "zip"
  source_dir  = "${path.module}/../cloud_function"
  output_path = "${path.module}/reconciler_fn.zip"
}

resource "google_storage_bucket_object" "reconciler_zip" {
  name   = "reconciler-${data.archive_file.reconciler_zip.output_md5}.zip"
  bucket = google_storage_bucket.fn_source_bucket.name
  source = data.archive_file.reconciler_zip.output_path
}

resource "google_cloudfunctions2_function" "reconciler" {
  name        = "chronos-ledger-reconciler"
  location    = var.gcp_region
  description = "Audits Chronos workflow server readiness and verifies double-entry ledger invariants"
  labels      = local.common_labels

  build_config {
    runtime         = "python311"
    entry_point     = "reconcile_ledger"
    service_account = "projects/${var.gcp_project}/serviceAccounts/${var.service_account_email}"
    source {
      storage_source {
        bucket = google_storage_bucket.fn_source_bucket.name
        object = google_storage_bucket_object.reconciler_zip.name
      }
    }
  }

  service_config {
    max_instance_count    = 2
    available_memory      = "256M"
    timeout_seconds       = 60
    service_account_email = var.service_account_email

    environment_variables = {
      CHRONOS_SERVER_URL = google_cloud_run_v2_service.chronos_server.uri
    }

    secret_environment_variables {
      key        = "CHRONOS_API_KEY"
      project_id = var.gcp_project
      secret     = google_secret_manager_secret.api_key.secret_id
      version    = "latest"
    }
  }

  depends_on = [
    google_cloud_run_v2_service.chronos_server,
    google_project_iam_member.service_account_roles,
  ]
}

resource "google_cloud_scheduler_job" "reconciler_schedule" {
  name        = "chronos-ledger-reconciler-hourly"
  description = "Runs the Chronos ledger reconciliation Cloud Function every hour"
  region      = var.gcp_region
  schedule    = "0 * * * *"
  time_zone   = "UTC"

  http_target {
    http_method = "GET"
    uri         = google_cloudfunctions2_function.reconciler.service_config[0].uri
    oidc_token {
      service_account_email = var.service_account_email
    }
  }

  depends_on = [google_cloudfunctions2_function.reconciler]
}
