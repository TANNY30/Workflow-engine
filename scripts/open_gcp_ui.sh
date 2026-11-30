#!/usr/bin/env bash
# ==============================================================================
# Chronos Durable Workflow Engine — Push Interactive UI to GCP & Open in Chrome
#
# Automatically injects GCP IAM OIDC tokens AND the Secret Manager X-API-Key
# inside the local proxy (127.0.0.1) so Chrome connects immediately with zero
# copy-pasting and without ever exposing the real API key to browser JS.
#
# Usage:
#   ./scripts/open_gcp_ui.sh                # Redeploys updated UI to Cloud Run, starts proxy, opens Chrome
#   ./scripts/open_gcp_ui.sh --skip-deploy  # Skips redeploy; starts proxy & opens Chrome immediately
# ==============================================================================
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
source "$ROOT_DIR/scripts/load_env.sh"

SKIP_DEPLOY=0
if [[ "${1:-}" == "--skip-deploy" ]]; then
  SKIP_DEPLOY=1
fi

PROXY_PORT="${UI_PROXY_PORT:-8080}"
PROXY_URL="http://127.0.0.1:${PROXY_PORT}"
PROXY_PID=""

cleanup() {
  if [[ -n "$PROXY_PID" ]] && kill -0 "$PROXY_PID" 2>/dev/null; then
    echo ""
    echo "[INFO] Stopping local Cloud Run IAM proxy (PID $PROXY_PID)..."
    kill "$PROXY_PID" 2>/dev/null || true
    wait "$PROXY_PID" 2>/dev/null || true
  fi
}
trap cleanup EXIT INT TERM

if [[ "$SKIP_DEPLOY" -eq 0 ]]; then
  echo "=============================================================================="
  echo "  [1/3] Pushing updated Interactive UI & services to GCP ($GCP_PROJECT)"
  echo "=============================================================================="
  "$ROOT_DIR/scripts/run_and_deploy.sh" --deploy-only
else
  echo "[1/3] Skipping redeploy (--skip-deploy)."
fi

echo ""
echo "=============================================================================="
echo "  [2/3] Fetching Cloud Run URL & Secret Manager X-API-Key (proxy-managed)"
echo "=============================================================================="
SERVER_URL="$(cd "$ROOT_DIR/infra/terraform" && terraform output -raw chronos_server_url)"
PROD_API_KEY="$(gcloud secrets versions access latest --secret=chronos-api-key --project="$GCP_PROJECT")"
echo "  Proxy will attach both GCP IAM OIDC token and X-API-Key automatically."

echo ""
echo "=============================================================================="
echo "  [3/3] Starting Authenticated Proxy at $PROXY_URL -> $SERVER_URL"
echo "=============================================================================="
CHRONOS_SERVER_URL="$SERVER_URL" CHRONOS_PROXY_API_KEY="$PROD_API_KEY" UI_PROXY_PORT="$PROXY_PORT" \
  "$ROOT_DIR/.venv/bin/python" "$ROOT_DIR/scripts/gcp_ui_proxy.py" &
PROXY_PID=$!

READY=0
for _ in $(seq 1 30); do
  STATUS="$(curl -s -o /dev/null -w '%{http_code}' "$PROXY_URL/readyz" || echo "000")"
  if [[ "$STATUS" == "200" ]]; then
    READY=1
    break
  fi
  sleep 0.3
done

if [[ "$READY" -ne 1 ]]; then
  echo "[ERROR] Proxy at $PROXY_URL returned HTTP $STATUS for /readyz" >&2
  curl -i -s "$PROXY_URL/readyz" | head -n 15 >&2 || true
  exit 1
fi

if [[ -d "/Applications/Google Chrome.app" ]]; then
  open -a "Google Chrome" "$PROXY_URL"
else
  open "$PROXY_URL"
fi

echo ""
echo "  Interactive UI is live and auto-authenticated at: $PROXY_URL"
echo "  No API key copy-paste required! Press Ctrl+C here to stop the proxy when finished."
echo ""
wait "$PROXY_PID"
