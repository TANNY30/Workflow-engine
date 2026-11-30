#!/usr/bin/env bash
# ==============================================================================
# Chronos Durable Workflow Engine — All-in-One Local Run, Test & GCP Deploy Script
#
# Modes:
#   ./scripts/run_and_deploy.sh                 # Local demo -> Full 7-stage tests -> GCP deploy
#   ./scripts/run_and_deploy.sh --local-only    # Local demo only (starts server + workers, runs sample workflows)
#   ./scripts/run_and_deploy.sh --deploy-only   # GCP deploy & live verification only
# ==============================================================================
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
source "$ROOT_DIR/scripts/load_env.sh"

MODE="all"
if [[ "${1:-}" == "--local-only" ]]; then
  MODE="local"
elif [[ "${1:-}" == "--deploy-only" ]]; then
  MODE="deploy"
fi

SERVER_PID=""
LEDGER_WORKER_PID=""
A2A_WORKER_PID=""
A2A_RESEARCH_PID=""
A2A_RISK_PID=""
A2A_REVIEWER_PID=""

cleanup_local() {
  for pid in "$A2A_WORKER_PID" "$LEDGER_WORKER_PID" "$A2A_REVIEWER_PID" "$A2A_RISK_PID" "$A2A_RESEARCH_PID" "$SERVER_PID"; do
    if [[ -n "$pid" ]] && kill -0 "$pid" 2>/dev/null; then
      kill "$pid" 2>/dev/null || true
      wait "$pid" 2>/dev/null || true
    fi
  done
  SERVER_PID=""
  LEDGER_WORKER_PID=""
  A2A_WORKER_PID=""
  A2A_RESEARCH_PID=""
  A2A_RISK_PID=""
  A2A_REVIEWER_PID=""
}
trap cleanup_local EXIT

banner() {
  echo ""
  echo "=============================================================================="
  echo "  $1"
  echo "=============================================================================="
}

# ==============================================================================
# PART 1: LOCAL RUN (Postgres + Kotlin Server + Workers + Sample Workflows)
# ==============================================================================
if [[ "$MODE" == "all" || "$MODE" == "local" ]]; then
  banner "PART 1 — Starting Local Chronos Stack & Running Sample Demo Workflows"

  # Ensure PostgreSQL 16 is running
  if command -v pg_isready >/dev/null 2>&1; then
    if ! pg_isready -h "$POSTGRES_HOST" -p "$POSTGRES_PORT" -q; then
      echo "[INFO] Starting local PostgreSQL 16 via Homebrew..."
      brew services start postgresql@16
      sleep 2
    fi
  fi

  # Ensure fatJar exists
  FAT_JAR="$ROOT_DIR/server/build/libs/chronos-server-1.0.0-all.jar"
  if [[ ! -f "$FAT_JAR" ]]; then
    echo "[INFO] Building Kotlin server fatJar..."
    (cd "$ROOT_DIR/server" && gradle fatJar --no-daemon)
  fi

  # Ensure Python venv exists
  if [[ ! -x "$ROOT_DIR/.venv/bin/python" ]]; then
    echo "[INFO] Setting up Python virtual environment..."
    python3 -m venv "$ROOT_DIR/.venv"
    "$ROOT_DIR/.venv/bin/pip" install -e "$ROOT_DIR/sdk/python[dev]"
  fi

  mkdir -p "$ROOT_DIR/reports"
  LOCAL_URL="http://127.0.0.1:${SERVER_PORT:-8080}"

  echo "[1/4] Starting Kotlin Workflow Server at $LOCAL_URL ..."
  java -Xmx512m -jar "$FAT_JAR" > "$ROOT_DIR/reports/local_server.log" 2>&1 &
  SERVER_PID=$!

  READY=0
  for _ in $(seq 1 60); do
    if curl -fsS "$LOCAL_URL/readyz" >/dev/null 2>&1; then
      READY=1
      break
    fi
    sleep 0.5
  done
  if [[ "$READY" -ne 1 ]]; then
    echo "[ERROR] Chronos server failed to become ready. Check $ROOT_DIR/reports/local_server.log" >&2
    exit 1
  fi
  echo "      Server ready! Web Inspector UI: $LOCAL_URL"

  echo "[2/4] Starting 3 Remote A2A Agent Servers (9001..9003) + Ledger & A2A Workers..."
  PYTHONPATH="$ROOT_DIR" AGENT_NAME="research-agent" PORT="9001" AGENT_PUBLIC_URL="http://127.0.0.1:9001" \
    "$ROOT_DIR/.venv/bin/python" -m demos.a2a_runner.agent_server > "$ROOT_DIR/reports/local_a2a_research.log" 2>&1 &
  A2A_RESEARCH_PID=$!

  PYTHONPATH="$ROOT_DIR" AGENT_NAME="risk-compliance-agent" PORT="9002" AGENT_PUBLIC_URL="http://127.0.0.1:9002" \
    "$ROOT_DIR/.venv/bin/python" -m demos.a2a_runner.agent_server > "$ROOT_DIR/reports/local_a2a_risk.log" 2>&1 &
  A2A_RISK_PID=$!

  PYTHONPATH="$ROOT_DIR" AGENT_NAME="reviewer-agent" PORT="9003" AGENT_PUBLIC_URL="http://127.0.0.1:9003" \
    "$ROOT_DIR/.venv/bin/python" -m demos.a2a_runner.agent_server > "$ROOT_DIR/reports/local_a2a_reviewer.log" 2>&1 &
  A2A_REVIEWER_PID=$!

  PYTHONPATH="$ROOT_DIR" CHRONOS_SERVER_URL="$LOCAL_URL" \
    "$ROOT_DIR/.venv/bin/python" -m demos.ledger_saga.worker > "$ROOT_DIR/reports/local_ledger_worker.log" 2>&1 &
  LEDGER_WORKER_PID=$!

  PYTHONPATH="$ROOT_DIR" CHRONOS_SERVER_URL="$LOCAL_URL" \
    A2A_RESEARCH_AGENT_URL="http://127.0.0.1:9001" \
    A2A_RISK_AGENT_URL="http://127.0.0.1:9002" \
    A2A_REVIEWER_AGENT_URL="http://127.0.0.1:9003" \
    "$ROOT_DIR/.venv/bin/python" -m demos.a2a_runner.worker > "$ROOT_DIR/reports/local_a2a_worker.log" 2>&1 &
  A2A_WORKER_PID=$!
  sleep 1

  RUN_SUFFIX="$(date +%s)"
  ALICE_ID="alice-demo-${RUN_SUFFIX}"
  BOB_ID="bob-demo-${RUN_SUFFIX}"
  TX_WF_ID="demo-transfer-${RUN_SUFFIX}"
  A2A_WF_ID="demo-a2a-${RUN_SUFFIX}"

  echo "[3/4] Seeding ledger accounts & triggering Money-Transfer Saga + A2A Multi-Agent workflows..."
  curl -fsS -X POST "$LOCAL_URL/api/v1/ledger/accounts" \
    -H "Authorization: Bearer $CHRONOS_API_KEY" -H "Content-Type: application/json" \
    -d "{\"accountId\":\"$ALICE_ID\",\"ownerName\":\"Alice\",\"initialBalanceCents\":20000}" >/dev/null

  curl -fsS -X POST "$LOCAL_URL/api/v1/ledger/accounts" \
    -H "Authorization: Bearer $CHRONOS_API_KEY" -H "Content-Type: application/json" \
    -d "{\"accountId\":\"$BOB_ID\",\"ownerName\":\"Bob\",\"initialBalanceCents\":20000}" >/dev/null

  curl -fsS -X POST "$LOCAL_URL/api/v1/workflows" \
    -H "Authorization: Bearer $CHRONOS_API_KEY" -H "Content-Type: application/json" \
    -d "{
      \"workflowId\": \"$TX_WF_ID\",
      \"workflowType\": \"MoneyTransferSagaWorkflow\",
      \"taskQueue\": \"$LEDGER_TASK_QUEUE\",
      \"input\": {
        \"transfer_id\": \"tx-$RUN_SUFFIX\",
        \"from_account_id\": \"$ALICE_ID\",
        \"to_account_id\": \"$BOB_ID\",
        \"amount_cents\": 5000,
        \"settlement_delay_s\": 0.5
      }
    }" >/dev/null

  curl -fsS -X POST "$LOCAL_URL/api/v1/workflows" \
    -H "Authorization: Bearer $CHRONOS_API_KEY" -H "Content-Type: application/json" \
    -d "{
      \"workflowId\": \"$A2A_WF_ID\",
      \"workflowType\": \"DurableMultiAgentWorkflow\",
      \"taskQueue\": \"$A2A_TASK_QUEUE\",
      \"input\": {
        \"goal\": \"Audit cross-border settlement reliability\",
        \"specialists\": [\"research-agent\", \"risk-compliance-agent\"]
      }
    }" >/dev/null

  echo "[4/4] Waiting for both demo workflows to complete..."
  for wf in "$TX_WF_ID" "$A2A_WF_ID"; do
    for _ in $(seq 1 40); do
      STATUS="$(curl -fsS -H "Authorization: Bearer $CHRONOS_API_KEY" "$LOCAL_URL/api/v1/workflows/$wf" \
        | "$ROOT_DIR/.venv/bin/python" -c "import sys,json; print(json.load(sys.stdin)['status'])")"
      if [[ "$STATUS" == "COMPLETED" ]]; then
        echo "      Workflow $wf -> COMPLETED"
        break
      elif [[ "$STATUS" == "FAILED" || "$STATUS" == "TIMED_OUT" || "$STATUS" == "CANCELED" ]]; then
        echo "[ERROR] Workflow $wf ended in status: $STATUS" >&2
        exit 1
      fi
      sleep 0.25
    done
  done

  echo "      Alice final balance: $(curl -fsS -H "Authorization: Bearer $CHRONOS_API_KEY" "$LOCAL_URL/api/v1/ledger/accounts/$ALICE_ID")"
  echo "      Bob final balance  : $(curl -fsS -H "Authorization: Bearer $CHRONOS_API_KEY" "$LOCAL_URL/api/v1/ledger/accounts/$BOB_ID")"

  # Stop temporary local demo processes before running isolated test suite / GCP deploy
  cleanup_local
fi

# ==============================================================================
# PART 2: FULL 7-STAGE TEST SUITE
# ==============================================================================
if [[ "$MODE" == "all" ]]; then
  banner "PART 2 — Running Complete 7-Stage Test Suite (./scripts/test_all.sh)"
  "$ROOT_DIR/scripts/test_all.sh"
fi

# ==============================================================================
# PART 3: DEPLOY EVERYTHING TO GCP ($GCP_PROJECT from .env)
# ==============================================================================
if [[ "$MODE" == "all" || "$MODE" == "deploy" ]]; then
  banner "PART 3 — Deploying Everything to GCP ($GCP_PROJECT)"

  # Check gcloud user login
  ACTIVE_ACCOUNT="$(gcloud auth list --filter=status:ACTIVE --format='value(account)' | head -n 1 || true)"
  if [[ -z "$ACTIVE_ACCOUNT" ]]; then
    echo "[INFO] Logging into gcloud as $GCP_USER ..."
    gcloud auth login "$GCP_USER"
  fi

  # Check Terraform Application Default Credentials (ADC)
  if ! gcloud auth application-default print-access-token >/dev/null 2>&1; then
    echo "[INFO] Configuring Application Default Credentials for Terraform..."
    gcloud auth application-default login
  fi

  gcloud config set project "$GCP_PROJECT" >/dev/null

  # Deploy Cloud SQL Postgres, Artifact Registry, Cloud Build images, Cloud Run & Cloud Function
  "$ROOT_DIR/scripts/deploy_all.sh"

  echo "[INFO] Verifying deployed Cloud Run API using Secret Manager API key..."
  PROD_API_KEY="$(gcloud secrets versions access latest --secret=chronos-api-key --project="$GCP_PROJECT")"
  SERVER_URL="$(cd "$ROOT_DIR/infra/terraform" && terraform output -raw chronos_server_url)"
  ID_TOKEN="$(gcloud auth print-identity-token 2>/dev/null || true)"

  echo "      Deployed Chronos Server URL: $SERVER_URL"
  if [[ -n "$ID_TOKEN" ]]; then
    curl -fsSL -H "Authorization: Bearer $ID_TOKEN" -H "X-API-Key: $PROD_API_KEY" "$SERVER_URL/api/v1/workflows" | head -c 300
    echo ""
  else
    curl -fsSL -H "Authorization: Bearer $PROD_API_KEY" "$SERVER_URL/api/v1/workflows" | head -c 300
    echo ""
  fi
fi

# ==============================================================================
# PART 4: TEAR DOWN GCP RESOURCES (COMMENTED OUT — UNCOMMENT TO STOP BILLING)
# ==============================================================================
# Uncomment the block below whenever you want to destroy all GCP resources
# provisioned by Terraform (Cloud Run, Cloud SQL, Cloud Function, Scheduler,
# Artifact Registry, Secret Manager) to stop ongoing cloud billing:
#
# banner "TEAR DOWN — Destroying GCP Resources in $GCP_PROJECT"
# export TF_VAR_gcp_project="$GCP_PROJECT"
# export TF_VAR_gcp_region="$GCP_REGION"
# export TF_VAR_gcp_user="$GCP_USER"
# export TF_VAR_service_account_email="$GCP_SERVICE_ACCOUNT"
# export TF_VAR_artifact_registry_repo="${ARTIFACT_REGISTRY_REPO:-chronos-repo}"
# export TF_VAR_cloud_sql_instance="${CLOUD_SQL_INSTANCE:-chronos-postgres}"
# export TF_VAR_cloud_sql_tier="${CLOUD_SQL_TIER:-db-f1-micro}"
# export TF_VAR_cloud_sql_db_name="${CLOUD_SQL_DB_NAME:-chronos}"
# export TF_VAR_cloud_sql_user="${CLOUD_SQL_USER:-chronos_app}"
# (cd "$ROOT_DIR/infra/terraform" && terraform destroy)

banner "ALL REQUESTED STEPS COMPLETED SUCCESSFULLY"
