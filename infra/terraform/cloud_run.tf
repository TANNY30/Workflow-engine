# --- Cloud Run v2 Services (All tagged & executed as var.service_account_email) ---

resource "google_cloud_run_v2_service" "chronos_server" {
  name     = "chronos-workflow-server"
  location = var.gcp_region
  labels   = local.common_labels

  template {
    service_account = var.service_account_email

    scaling {
      min_instance_count = 1
      max_instance_count = 5
    }

    volumes {
      name = "cloudsql"
      cloud_sql_instance {
        instances = [google_sql_database_instance.postgres.connection_name]
      }
    }

    containers {
      image = "${local.image_prefix}/chronos-server:${var.image_tag}"

      ports {
        container_port = 8080
      }

      volume_mounts {
        name       = "cloudsql"
        mount_path = "/cloudsql"
      }

      env {
        name  = "DATABASE_URL"
        value = "jdbc:postgresql:///${var.cloud_sql_db_name}?cloudSqlInstance=${google_sql_database_instance.postgres.connection_name}&socketFactory=com.google.cloud.sql.postgres.SocketFactory"
      }
      env {
        name  = "POSTGRES_USER"
        value = var.cloud_sql_user
      }
      env {
        name = "POSTGRES_PASSWORD"
        value_source {
          secret_key_ref {
            secret  = google_secret_manager_secret.db_password.secret_id
            version = "latest"
          }
        }
      }
      env {
        name = "CHRONOS_API_KEY"
        value_source {
          secret_key_ref {
            secret  = google_secret_manager_secret.api_key.secret_id
            version = "latest"
          }
        }
      }
      env {
        name  = "CHRONOS_NUM_SHARDS"
        value = "64"
      }

      startup_probe {
        http_get {
          path = "/healthz"
        }
        initial_delay_seconds = 5
        period_seconds        = 5
        failure_threshold     = 24
      }

      liveness_probe {
        http_get {
          path = "/healthz"
        }
        period_seconds = 15
      }

      resources {
        limits = {
          cpu    = "2"
          memory = "1Gi"
        }
      }
    }
  }

  depends_on = [
    google_project_iam_member.service_account_roles,
    google_secret_manager_secret_version.db_password,
    google_secret_manager_secret_version.api_key,
    google_sql_database.chronos_db,
    google_sql_user.chronos_user,
  ]
}

resource "google_cloud_run_v2_service" "ledger_worker" {
  name     = "chronos-ledger-worker"
  location = var.gcp_region
  labels   = local.common_labels

  template {
    service_account = var.service_account_email

    scaling {
      min_instance_count = 1
      max_instance_count = 4
    }

    containers {
      image = "${local.image_prefix}/chronos-ledger-worker:${var.image_tag}"

      ports {
        container_port = 8080
      }

      env {
        name  = "CHRONOS_SERVER_URL"
        value = google_cloud_run_v2_service.chronos_server.uri
      }
      env {
        name  = "LEDGER_TASK_QUEUE"
        value = "ledger-saga-queue"
      }
      env {
        name  = "WORKER_CONCURRENCY"
        value = "8"
      }
      env {
        name = "CHRONOS_API_KEY"
        value_source {
          secret_key_ref {
            secret  = google_secret_manager_secret.api_key.secret_id
            version = "latest"
          }
        }
      }

      resources {
        limits = {
          cpu    = "1"
          memory = "512Mi"
        }
      }
    }
  }

  depends_on = [google_cloud_run_v2_service.chronos_server]
}

# --- Independent Remote A2A Protocol Agent Services (GET /.well-known/agent.json + JSON-RPC 2.0) ---

resource "google_cloud_run_v2_service" "a2a_research_agent" {
  name     = "chronos-a2a-research-agent"
  location = var.gcp_region
  labels   = local.common_labels

  template {
    service_account = var.service_account_email

    scaling {
      min_instance_count = 0
      max_instance_count = 3
    }

    containers {
      image = "${local.image_prefix}/chronos-a2a-agent:${var.image_tag}"
      ports { container_port = 8080 }

      env {
        name  = "AGENT_NAME"
        value = "research-agent"
      }

      resources {
        cpu_idle = true
        limits = {
          cpu    = "1"
          memory = "512Mi"
        }
      }
    }
  }

  depends_on = [google_project_iam_member.service_account_roles]
}

resource "google_cloud_run_v2_service" "a2a_risk_agent" {
  name     = "chronos-a2a-risk-agent"
  location = var.gcp_region
  labels   = local.common_labels

  template {
    service_account = var.service_account_email

    scaling {
      min_instance_count = 0
      max_instance_count = 3
    }

    containers {
      image = "${local.image_prefix}/chronos-a2a-agent:${var.image_tag}"
      ports { container_port = 8080 }

      env {
        name  = "AGENT_NAME"
        value = "risk-compliance-agent"
      }

      resources {
        cpu_idle = true
        limits = {
          cpu    = "1"
          memory = "512Mi"
        }
      }
    }
  }

  depends_on = [google_project_iam_member.service_account_roles]
}

resource "google_cloud_run_v2_service" "a2a_reviewer_agent" {
  name     = "chronos-a2a-reviewer-agent"
  location = var.gcp_region
  labels   = local.common_labels

  template {
    service_account = var.service_account_email

    scaling {
      min_instance_count = 0
      max_instance_count = 3
    }

    containers {
      image = "${local.image_prefix}/chronos-a2a-agent:${var.image_tag}"
      ports { container_port = 8080 }

      env {
        name  = "AGENT_NAME"
        value = "reviewer-agent"
      }

      resources {
        cpu_idle = true
        limits = {
          cpu    = "1"
          memory = "512Mi"
        }
      }
    }
  }

  depends_on = [google_project_iam_member.service_account_roles]
}

resource "google_cloud_run_v2_service" "a2a_worker" {
  name     = "chronos-a2a-worker"
  location = var.gcp_region
  labels   = local.common_labels

  template {
    service_account = var.service_account_email

    scaling {
      min_instance_count = 1
      max_instance_count = 4
    }

    containers {
      image = "${local.image_prefix}/chronos-a2a-worker:${var.image_tag}"

      ports {
        container_port = 8080
      }

      env {
        name  = "CHRONOS_SERVER_URL"
        value = google_cloud_run_v2_service.chronos_server.uri
      }
      env {
        name  = "A2A_TASK_QUEUE"
        value = "a2a-runner-queue"
      }
      env {
        name  = "WORKER_CONCURRENCY"
        value = "8"
      }
      env {
        name  = "A2A_RESEARCH_AGENT_URL"
        value = google_cloud_run_v2_service.a2a_research_agent.uri
      }
      env {
        name  = "A2A_RISK_AGENT_URL"
        value = google_cloud_run_v2_service.a2a_risk_agent.uri
      }
      env {
        name  = "A2A_REVIEWER_AGENT_URL"
        value = google_cloud_run_v2_service.a2a_reviewer_agent.uri
      }
      env {
        name = "CHRONOS_API_KEY"
        value_source {
          secret_key_ref {
            secret  = google_secret_manager_secret.api_key.secret_id
            version = "latest"
          }
        }
      }

      resources {
        limits = {
          cpu    = "1"
          memory = "512Mi"
        }
      }
    }
  }

  depends_on = [
    google_cloud_run_v2_service.chronos_server,
    google_cloud_run_v2_service.a2a_research_agent,
    google_cloud_run_v2_service.a2a_risk_agent,
    google_cloud_run_v2_service.a2a_reviewer_agent,
  ]
}
