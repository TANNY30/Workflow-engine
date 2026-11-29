#!/usr/bin/env bash
# ==============================================================================
# Chronos Durable Workflow Engine — Unified GCP Deploy-Everything Command
# Deploys ALL infrastructure & services using .env + Cloud Build + Terraform:
#   - Enables required GCP APIs (including Cloud SQL PostgreSQL, Cloud Run,
#     Cloud Functions, Cloud Build, Artifact Registry, Secret Manager)
#   - Provisions Artifact Registry & Cloud SQL PostgreSQL 16 (with PITR)
#   - Builds & pushes Kotlin Server, Ledger Worker, and A2A Worker via Cloud Build
#     using the service account configured via GCP_SERVICE_ACCOUNT in .env
#   - Deploys Cloud Run v2 services + Cloud Function (2nd Gen) + Cloud Scheduler via Terraform
#   - Verifies live /healthz and /readyz on the deployed Cloud Run URL
# ==============================================================================
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
source "$ROOT_DIR/scripts/load_env.sh"

IMAGE_TAG="${IMAGE_TAG:-$(git -C "$ROOT_DIR" rev-parse --short HEAD 2>/dev/null || date +%Y%m%d%H%M%S)}"

echo "=============================================================================="
echo "  Deploying Chronos Durable Workflow Engine to GCP"
echo "  Project         : $GCP_PROJECT"
echo "  Region          : $GCP_REGION"
echo "  Operator        : $GCP_USER"
echo "  Service Account : $GCP_SERVICE_ACCOUNT"
echo "  Image Tag       : $IMAGE_TAG"
echo "=============================================================================="

for bin in gcloud terraform; do
  if ! command -v "$bin" >/dev/null 2>&1; then
    echo "[ERROR] Required CLI '$bin' not found on PATH." >&2
    exit 1
  fi
done

echo "[1/6] Configuring gcloud active project & verifying authentication..."
gcloud config set project "$GCP_PROJECT" >/dev/null
ACTIVE_ACCOUNT="$(gcloud auth list --filter=status:ACTIVE --format='value(account)' | head -n 1 || true)"
if [[ -z "$ACTIVE_ACCOUNT" ]]; then
  echo "[ERROR] No active gcloud account found. Run: gcloud auth login $GCP_USER" >&2
  exit 1
fi
echo "      Authenticated as: $ACTIVE_ACCOUNT"

echo "[2/6] Enabling required GCP APIs (including Cloud SQL Postgres, Cloud Run, Cloud Build, Cloud Functions)..."
gcloud services enable \
  run.googleapis.com \
  sqladmin.googleapis.com \
  cloudfunctions.googleapis.com \
  cloudbuild.googleapis.com \
  artifactregistry.googleapis.com \
  secretmanager.googleapis.com \
  cloudscheduler.googleapis.com \
  eventarc.googleapis.com \
  logging.googleapis.com \
  monitoring.googleapis.com \
  iam.googleapis.com \
  --project="$GCP_PROJECT"

# Export Terraform variables directly from .env (zero hardcoded secrets)
export TF_VAR_gcp_project="$GCP_PROJECT"
export TF_VAR_gcp_region="$GCP_REGION"
export TF_VAR_gcp_user="$GCP_USER"
export TF_VAR_service_account_email="$GCP_SERVICE_ACCOUNT"
export TF_VAR_artifact_registry_repo="${ARTIFACT_REGISTRY_REPO:-chronos-repo}"
export TF_VAR_cloud_sql_instance="${CLOUD_SQL_INSTANCE:-chronos-postgres}"
export TF_VAR_cloud_sql_tier="${CLOUD_SQL_TIER:-db-f1-micro}"
export TF_VAR_cloud_sql_db_name="${CLOUD_SQL_DB_NAME:-chronos}"
export TF_VAR_cloud_sql_user="${CLOUD_SQL_USER:-chronos_app}"
export TF_VAR_image_tag="$IMAGE_TAG"

echo "[3/6] Initializing Terraform & ensuring Artifact Registry repository exists..."
(
  cd "$ROOT_DIR/infra/terraform"
  terraform init -input=false
  terraform apply -auto-approve \
    -target=google_project_service.enabled_apis \
    -target=google_artifact_registry_repository.chronos \
    -target=google_project_iam_member.service_account_roles
)

echo "[4/6] Building & pushing Server, Ledger Worker, and A2A Worker images via Cloud Build..."
gcloud builds submit "$ROOT_DIR" \
  --project="$GCP_PROJECT" \
  --region="$GCP_REGION" \
  --config="$ROOT_DIR/infra/cloudbuild/cloudbuild.yaml" \
  --substitutions="_GCP_PROJECT=$GCP_PROJECT,_GCP_REGION=$GCP_REGION,_ARTIFACT_REGISTRY_REPO=${ARTIFACT_REGISTRY_REPO:-chronos-repo},_SERVICE_ACCOUNT=$GCP_SERVICE_ACCOUNT,_IMAGE_TAG=$IMAGE_TAG"

echo "[5/6] Applying full Terraform stack (Cloud SQL Postgres, Secret Manager, Cloud Run, Cloud Function, Scheduler)..."
(
  cd "$ROOT_DIR/infra/terraform"
  terraform apply -auto-approve
  terraform output
)

echo "[6/6] Running post-deploy readiness smoke check..."
SERVER_URL="$(cd "$ROOT_DIR/infra/terraform" && terraform output -raw chronos_server_url)"
ID_TOKEN="$(gcloud auth print-identity-token 2>/dev/null || true)"
if [[ -n "$ID_TOKEN" ]]; then
  curl -fsSL -H "Authorization: Bearer $ID_TOKEN" "$SERVER_URL/readyz" && echo ""
else
  curl -fsSL "$SERVER_URL/healthz" && echo ""
fi

echo "=============================================================================="
echo "  DEPLOYMENT COMPLETE!"
echo "  Chronos Server URL : $SERVER_URL"
echo "=============================================================================="
