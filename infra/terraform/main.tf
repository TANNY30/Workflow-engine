locals {
  common_labels = {
    app             = "chronos-workflow-engine"
    managed_by      = "terraform"
    service_account = replace(lower(split("@", var.service_account_email)[0]), "/[^a-z0-9_-]/", "-")
    owner           = replace(lower(split("@", var.gcp_user)[0]), "/[^a-z0-9_-]/", "-")
  }

  required_apis = toset([
    "run.googleapis.com",
    "sqladmin.googleapis.com",
    "cloudfunctions.googleapis.com",
    "cloudbuild.googleapis.com",
    "artifactregistry.googleapis.com",
    "secretmanager.googleapis.com",
    "cloudscheduler.googleapis.com",
    "eventarc.googleapis.com",
    "logging.googleapis.com",
    "monitoring.googleapis.com",
    "iam.googleapis.com",
  ])

  image_prefix = "${var.gcp_region}-docker.pkg.dev/${var.gcp_project}/${var.artifact_registry_repo}"
}

# Enable all required GCP APIs (including Cloud SQL Postgres, Cloud Run, Cloud Functions, Cloud Build)
resource "google_project_service" "enabled_apis" {
  for_each           = local.required_apis
  project            = var.gcp_project
  service            = each.value
  disable_on_destroy = false
}

# Artifact Registry repository for Server, Ledger Worker, and A2A Worker images
resource "google_artifact_registry_repository" "chronos" {
  location      = var.gcp_region
  repository_id = var.artifact_registry_repo
  description   = "Container images for Chronos Durable Workflow Engine and Demo Workers"
  format        = "DOCKER"
  labels        = local.common_labels
  depends_on    = [google_project_service.enabled_apis]
}

# --- Secret Manager (zero hardcoded credentials) ---
resource "random_password" "db_password" {
  length           = 28
  special          = true
  override_special = "!#$%&*()-_=+[]{}<>:?"
}

resource "random_password" "chronos_api_key" {
  length  = 40
  special = false
}

resource "google_secret_manager_secret" "db_password" {
  secret_id = "chronos-db-password"
  labels    = local.common_labels
  replication {
    auto {}
  }
  depends_on = [google_project_service.enabled_apis]
}

resource "google_secret_manager_secret_version" "db_password" {
  secret      = google_secret_manager_secret.db_password.id
  secret_data = random_password.db_password.result
}

resource "google_secret_manager_secret" "api_key" {
  secret_id = "chronos-api-key"
  labels    = local.common_labels
  replication {
    auto {}
  }
  depends_on = [google_project_service.enabled_apis]
}

resource "google_secret_manager_secret_version" "api_key" {
  secret      = google_secret_manager_secret.api_key.id
  secret_data = random_password.chronos_api_key.result
}

# --- Cloud SQL for PostgreSQL 16 (with Automated Backups & 7-Day Point-in-Time Recovery) ---
resource "google_sql_database_instance" "postgres" {
  name                = var.cloud_sql_instance
  database_version    = "POSTGRES_16"
  region              = var.gcp_region
  deletion_protection = false

  settings {
    tier              = var.cloud_sql_tier
    availability_type = "ZONAL"
    disk_autoresize   = true
    disk_size         = 10
    user_labels       = local.common_labels

    backup_configuration {
      enabled                        = true
      point_in_time_recovery_enabled = true
      start_time                     = "03:00"
      transaction_log_retention_days = 7
      backup_retention_settings {
        retained_backups = 7
      }
    }

    ip_configuration {
      ipv4_enabled = true
    }
  }

  depends_on = [google_project_service.enabled_apis]
}

resource "google_sql_database" "chronos_db" {
  name     = var.cloud_sql_db_name
  instance = google_sql_database_instance.postgres.name
}

resource "google_sql_user" "chronos_user" {
  name     = var.cloud_sql_user
  instance = google_sql_database_instance.postgres.name
  password = random_password.db_password.result
}
