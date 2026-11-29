#!/usr/bin/env bash
# ==============================================================================
# Chronos Durable Workflow Engine — Push Interactive UI to GCP & Open in Chrome
#
# Usage:
#   ./scripts/open_gcp_ui.sh                # Redeploys updated UI to Cloud Run, starts proxy, opens Chrome
#   ./scripts/open_gcp_ui.sh --skip-deploy  # Skips redeploy; just starts Cloud Run proxy & opens Chrome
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
    echo "[INFO] Stopping Cloud Run proxy (PID $PROXY_PID)..."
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
echo "  [2/3] Retrieving production X-API-Key from Secret Manager"
echo "=============================================================================="
PROD_API_KEY="$(gcloud secrets versions access latest --secret=chronos-api-key --project="$GCP_PROJECT")"
if command -v pbcopy >/dev/null 2>&1; then
  printf '%s' "$PROD_API_KEY" | pbcopy
  echo "  Production X-API-Key copied to your macOS clipboard (Cmd+V in the top-right UI box)."
else
  echo "  Retrieve key anytime with:"
  echo "    gcloud secrets versions access latest --secret=chronos-api-key --project=$GCP_PROJECT"
fi

echo ""
echo "=============================================================================="
echo "  [3/3] Starting Cloud Run Proxy at $PROXY_URL & opening Chrome"
echo "=============================================================================="
gcloud run services proxy chronos-workflow-server \
  --project="$GCP_PROJECT" \
  --region="$GCP_REGION" \
  --port="$PROXY_PORT" &
PROXY_PID=$!

READY=0
for _ in $(seq 1 40); do
  if curl -fsS "$PROXY_URL/healthz" >/dev/null 2>&1; then
    READY=1
    break
  fi
  sleep 0.5
done

if [[ "$READY" -ne 1 ]]; then
  echo "[ERROR] Cloud Run proxy did not become ready at $PROXY_URL" >&2
  exit 1
fi

if [[ -d "/Applications/Google Chrome.app" ]]; then
  open -a "Google Chrome" "$PROXY_URL"
else
  open "$PROXY_URL"
fi

echo ""
echo "  UI is live at: $PROXY_URL"
echo "  Paste your X-API-Key (Cmd+V) in the top-right input and click 'Connect'."
echo "  Press Ctrl+C in this terminal to close the Cloud Run proxy when finished."
echo ""
wait "$PROXY_PID"
