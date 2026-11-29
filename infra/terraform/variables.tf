variable "gcp_project" {
  description = "Target GCP project ID (loaded from .env via TF_VAR_gcp_project)"
  type        = string
}

variable "gcp_region" {
  description = "GCP region for Cloud Run, Cloud SQL, Cloud Functions, and Artifact Registry"
  type        = string
  default     = "us-central1"
}

variable "gcp_user" {
  description = "Owner / operator email used for resource labels and audit metadata"
  type        = string
}

variable "service_account_email" {
  description = "GCP Service Account email attached to all Cloud Run, Cloud Function, and Cloud Build resources"
  type        = string
}

variable "artifact_registry_repo" {
  description = "Artifact Registry Docker repository ID"
  type        = string
  default     = "chronos-repo"
}

variable "cloud_sql_instance" {
  description = "Cloud SQL PostgreSQL instance name"
  type        = string
  default     = "chronos-postgres"
}

variable "cloud_sql_tier" {
  description = "Cloud SQL machine tier"
  type        = string
  default     = "db-f1-micro"
}

variable "cloud_sql_db_name" {
  description = "PostgreSQL database name"
  type        = string
  default     = "chronos"
}

variable "cloud_sql_user" {
  description = "PostgreSQL application user"
  type        = string
  default     = "chronos_app"
}

variable "image_tag" {
  description = "Container image tag built by Cloud Build"
  type        = string
  default     = "latest"
}
