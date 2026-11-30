#!/usr/bin/env bash
# ==============================================================================
# Live GCP Demo: Exercises deployed Cloud Run Server, Ledger Saga Worker,
# A2A Multi-Agent Worker, Cloud SQL Postgres, and Cloud Function Reconciler.
# ==============================================================================
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
source "$ROOT_DIR/scripts/load_env.sh"

SERVER_URL="$(cd "$ROOT_DIR/infra/terraform" && terraform output -raw chronos_server_url)"
FN_URL="$(cd "$ROOT_DIR/infra/terraform" && terraform output -raw reconciler_function_url)"
ID_TOKEN="$(gcloud auth print-identity-token)"
PROD_API_KEY="$(gcloud secrets versions access latest --secret=chronos-api-key --project="$GCP_PROJECT")"

SUFFIX="$(date +%s)"
ALICE_ID="alice-gcp-${SUFFIX}"
BOB_ID="bob-gcp-${SUFFIX}"
TX_OK_ID="tx-gcp-ok-${SUFFIX}"
TX_COMP_ID="tx-gcp-comp-${SUFFIX}"
WF_OK_ID="gcp-saga-ok-${SUFFIX}"
WF_COMP_ID="gcp-saga-comp-${SUFFIX}"
WF_A2A_ID="gcp-a2a-${SUFFIX}"

echo "=============================================================================="
echo "  Live GCP Chronos Demo"
echo "  Server URL   : $SERVER_URL"
echo "  Function URL : $FN_URL"
echo "=============================================================================="

echo ""
echo "[1/6] Creating Alice (\$500.00) and Bob (\$500.00) ledger accounts..."
curl -fsS -X POST "$SERVER_URL/api/v1/ledger/accounts" \
  -H "Authorization: Bearer $ID_TOKEN" -H "X-API-Key: $PROD_API_KEY" -H "Content-Type: application/json" \
  -d "{\"accountId\":\"$ALICE_ID\",\"ownerName\":\"Alice\",\"initialBalanceCents\":50000}" | python3 -m json.tool

curl -fsS -X POST "$SERVER_URL/api/v1/ledger/accounts" \
  -H "Authorization: Bearer $ID_TOKEN" -H "X-API-Key: $PROD_API_KEY" -H "Content-Type: application/json" \
  -d "{\"accountId\":\"$BOB_ID\",\"ownerName\":\"Bob\",\"initialBalanceCents\":50000}" | python3 -m json.tool

echo ""
echo "[2/6] Starting Transfer #1 (Happy path: \$75.00 Alice -> Bob + 2s durable timer)..."
curl -fsS -X POST "$SERVER_URL/api/v1/workflows" \
  -H "Authorization: Bearer $ID_TOKEN" -H "X-API-Key: $PROD_API_KEY" -H "Content-Type: application/json" \
  -d "{
    \"workflowId\": \"$WF_OK_ID\",
    \"workflowType\": \"MoneyTransferSagaWorkflow\",
    \"taskQueue\": \"ledger-saga-queue\",
    \"input\": {
      \"transfer_id\": \"$TX_OK_ID\",
      \"from_account_id\": \"$ALICE_ID\",
      \"to_account_id\": \"$BOB_ID\",
      \"amount_cents\": 7500,
      \"settlement_delay_s\": 2.0
    }
  }" | python3 -m json.tool

echo ""
echo "[3/6] Starting Transfer #2 (Forced credit failure -> automatic Saga refund rollback)..."
curl -fsS -X POST "$SERVER_URL/api/v1/workflows" \
  -H "Authorization: Bearer $ID_TOKEN" -H "X-API-Key: $PROD_API_KEY" -H "Content-Type: application/json" \
  -d "{
    \"workflowId\": \"$WF_COMP_ID\",
    \"workflowType\": \"MoneyTransferSagaWorkflow\",
    \"taskQueue\": \"ledger-saga-queue\",
    \"input\": {
      \"transfer_id\": \"$TX_COMP_ID\",
      \"from_account_id\": \"$ALICE_ID\",
      \"to_account_id\": \"$BOB_ID\",
      \"amount_cents\": 10000,
      \"simulate_credit_failure\": true
    }
  }" | python3 -m json.tool

echo ""
echo "[4/6] Starting A2A Durable Multi-Agent Workflow (Planner -> Research + Risk -> Reviewer)..."
curl -fsS -X POST "$SERVER_URL/api/v1/workflows" \
  -H "Authorization: Bearer $ID_TOKEN" -H "X-API-Key: $PROD_API_KEY" -H "Content-Type: application/json" \
  -d "{
    \"workflowId\": \"$WF_A2A_ID\",
    \"workflowType\": \"DurableMultiAgentWorkflow\",
    \"taskQueue\": \"a2a-runner-queue\",
    \"input\": {
      \"goal\": \"Verify GCP multi-service ledger reliability\",
      \"specialists\": [\"research-agent\", \"risk-compliance-agent\"]
    }
  }" | python3 -m json.tool

echo ""
echo "[5/6] Waiting for Cloud Run workers to finish all 3 workflows..."
for wf in "$WF_OK_ID" "$WF_COMP_ID" "$WF_A2A_ID"; do
  for _ in $(seq 1 60); do
    STATUS="$(curl -fsS "$SERVER_URL/api/v1/workflows/$wf" \
      -H "Authorization: Bearer $ID_TOKEN" -H "X-API-Key: $PROD_API_KEY" \
      | python3 -c "import sys,json; print(json.load(sys.stdin)['status'])")"
    if [[ "$STATUS" == "COMPLETED" ]]; then
      echo "      $wf -> COMPLETED"
      break
    elif [[ "$STATUS" == "FAILED" || "$STATUS" == "TIMED_OUT" || "$STATUS" == "CANCELED" ]]; then
      echo "[ERROR] $wf ended in status: $STATUS" >&2
      exit 1
    fi
    sleep 0.5
  done
done

echo ""
echo "--- Alice Final Account (Expected: 42500 cents / \$425.00) ---"
curl -fsS "$SERVER_URL/api/v1/ledger/accounts/$ALICE_ID" \
  -H "Authorization: Bearer $ID_TOKEN" -H "X-API-Key: $PROD_API_KEY" | python3 -m json.tool

echo "--- Bob Final Account (Expected: 57500 cents / \$575.00) ---"
curl -fsS "$SERVER_URL/api/v1/ledger/accounts/$BOB_ID" \
  -H "Authorization: Bearer $ID_TOKEN" -H "X-API-Key: $PROD_API_KEY" | python3 -m json.tool

echo "--- Transfer #1 Status (Expected: COMPLETED) ---"
curl -fsS "$SERVER_URL/api/v1/ledger/transfers/$TX_OK_ID" \
  -H "Authorization: Bearer $ID_TOKEN" -H "X-API-Key: $PROD_API_KEY" | python3 -m json.tool

echo "--- Transfer #2 Status (Expected: COMPENSATED) ---"
curl -fsS "$SERVER_URL/api/v1/ledger/transfers/$TX_COMP_ID" \
  -H "Authorization: Bearer $ID_TOKEN" -H "X-API-Key: $PROD_API_KEY" | python3 -m json.tool

echo "--- Event History for Compensated Saga ($WF_COMP_ID) ---"
curl -fsS "$SERVER_URL/api/v1/workflows/$WF_COMP_ID/history" \
  -H "Authorization: Bearer $ID_TOKEN" -H "X-API-Key: $PROD_API_KEY" | python3 -m json.tool

echo ""
echo "[6/6] Inspecting Remote A2A Agent Card & Calling Cloud Function Ledger Reconciler..."
RESEARCH_URL="$(cd "$ROOT_DIR/infra/terraform" && terraform output -raw a2a_research_agent_url 2>/dev/null || true)"
if [[ -n "$RESEARCH_URL" ]]; then
  echo "--- Remote Research Agent Card ($RESEARCH_URL/.well-known/agent.json) ---"
  curl -fsS "$RESEARCH_URL/.well-known/agent.json" -H "Authorization: Bearer $ID_TOKEN" | python3 -m json.tool
fi
echo "--- Cloud Function Ledger Reconciler ---"
curl -fsS "$FN_URL" -H "Authorization: Bearer $ID_TOKEN" | python3 -m json.tool
