#!/usr/bin/env bash
# ==============================================================================
# Chronos Durable Workflow Engine — Tear Down GCP Resources (Stop Cloud Billing)
#
# Destroys Terraform-managed GCP infrastructure for the project configured in .env:
#   - Cloud Run v2 services (chronos-workflow-server, ledger-worker, a2a-worker)
#   - Cloud SQL PostgreSQL 16 instance
#   - Cloud Function (2nd Gen) reconciler & Cloud Scheduler job
#   - Artifact Registry repository & Cloud Function source bucket
#   - Secret Manager secrets & IAM bindings
#
# Usage:
#   ./scripts/teardown_gcp.sh                 # Interactive confirmation (recommended)
#   ./scripts/teardown_gcp.sh --auto-approve  # Non-interactive teardown
# ==============================================================================
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
source "$ROOT_DIR/scripts/load_env.sh"

AUTO_APPROVE_FLAG=""
if [[ "${1:-}" == "--auto-approve" ]]; then
  AUTO_APPROVE_FLAG="-auto-approve"
fi

echo "=============================================================================="
echo "  TEAR DOWN — Destroying GCP Resources to Stop Billing"
echo "  Project         : $GCP_PROJECT"
echo "  Region          : $GCP_REGION"
echo "  Service Account : $GCP_SERVICE_ACCOUNT"
echo "=============================================================================="

for bin in gcloud terraform; do
  if ! command -v "$bin" >/dev/null 2>&1; then
    echo "[ERROR] Required CLI '$bin' not found on PATH." >&2
    exit 1
  fi
done

gcloud config set project "$GCP_PROJECT" >/dev/null

export TF_VAR_gcp_project="$GCP_PROJECT"
export TF_VAR_gcp_region="$GCP_REGION"
export TF_VAR_gcp_user="$GCP_USER"
export TF_VAR_service_account_email="$GCP_SERVICE_ACCOUNT"
export TF_VAR_artifact_registry_repo="${ARTIFACT_REGISTRY_REPO:-chronos-repo}"
export TF_VAR_cloud_sql_instance="${CLOUD_SQL_INSTANCE:-chronos-postgres}"
export TF_VAR_cloud_sql_tier="${CLOUD_SQL_TIER:-db-f1-micro}"
export TF_VAR_cloud_sql_db_name="${CLOUD_SQL_DB_NAME:-chronos}"
export TF_VAR_cloud_sql_user="${CLOUD_SQL_USER:-chronos_app}"

(
  cd "$ROOT_DIR/infra/terraform"
  terraform init -input=false >/dev/null
  # shellcheck disable=SC2086
  terraform destroy $AUTO_APPROVE_FLAG
)

echo "=============================================================================="
echo "  GCP TEARDOWN COMPLETE — Cloud SQL, Cloud Run, and Cloud Functions removed."
echo "=============================================================================="
