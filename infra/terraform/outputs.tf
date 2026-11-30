output "chronos_server_url" {
  description = "Cloud Run URL for the Kotlin Chronos Workflow Server"
  value       = google_cloud_run_v2_service.chronos_server.uri
}

output "ledger_worker_url" {
  description = "Cloud Run URL for the Ledger Money-Transfer Saga Worker"
  value       = google_cloud_run_v2_service.ledger_worker.uri
}

output "a2a_worker_url" {
  description = "Cloud Run URL for the A2A Durable Multi-Agent Orchestrator Worker"
  value       = google_cloud_run_v2_service.a2a_worker.uri
}

output "a2a_research_agent_url" {
  description = "Cloud Run URL for the standalone Remote Research A2A Agent (/.well-known/agent.json)"
  value       = google_cloud_run_v2_service.a2a_research_agent.uri
}

output "a2a_risk_agent_url" {
  description = "Cloud Run URL for the standalone Remote Risk-Compliance A2A Agent (/.well-known/agent.json)"
  value       = google_cloud_run_v2_service.a2a_risk_agent.uri
}

output "a2a_reviewer_agent_url" {
  description = "Cloud Run URL for the standalone Remote Reviewer A2A Agent (/.well-known/agent.json)"
  value       = google_cloud_run_v2_service.a2a_reviewer_agent.uri
}

output "reconciler_function_url" {
  description = "Cloud Function (2nd Gen) URL for Ledger Reconciliation"
  value       = google_cloudfunctions2_function.reconciler.service_config[0].uri
}

output "cloud_sql_connection_name" {
  description = "Cloud SQL PostgreSQL 16 connection name"
  value       = google_sql_database_instance.postgres.connection_name
}

output "artifact_registry_repository" {
  description = "Artifact Registry Docker repository URL"
  value       = "${var.gcp_region}-docker.pkg.dev/${var.gcp_project}/${var.artifact_registry_repo}"
}
