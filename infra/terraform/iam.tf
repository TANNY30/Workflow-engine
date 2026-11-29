# Least-privilege IAM grants for the designated service account (var.service_account_email from .env)

locals {
  sa_member = "serviceAccount:${var.service_account_email}"
  sa_roles = toset([
    "roles/cloudsql.client",
    "roles/secretmanager.secretAccessor",
    "roles/artifactregistry.reader",
    "roles/artifactregistry.writer",
    "roles/logging.logWriter",
    "roles/monitoring.metricWriter",
    "roles/run.invoker",
  ])
}

resource "google_project_iam_member" "service_account_roles" {
  for_each   = local.sa_roles
  project    = var.gcp_project
  role       = each.value
  member     = local.sa_member
  depends_on = [google_project_service.enabled_apis]
}
