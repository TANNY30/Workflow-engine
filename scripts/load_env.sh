#!/usr/bin/env bash
# Safely loads .env from the repository root and validates required variables.
set -euo pipefail

if [[ -n "${BASH_SOURCE[0]:-}" ]]; then
  _LOAD_ENV_SRC="${BASH_SOURCE[0]}"
else
  # zsh compatibility when sourced interactively
  _LOAD_ENV_SRC="${(%):-%x}"
fi
ROOT_DIR="$(cd "$(dirname "$_LOAD_ENV_SRC")/.." && pwd)"
ENV_FILE="${ENV_FILE:-$ROOT_DIR/.env}"

if [[ ! -f "$ENV_FILE" ]]; then
  echo "[ERROR] Environment file not found at $ENV_FILE. Copy .env.example to .env first." >&2
  exit 1
fi

set -a
# shellcheck disable=SC1090
source "$ENV_FILE"
set +a

# Ensure common macOS tool locations are on PATH
export PATH="/opt/homebrew/opt/postgresql@16/bin:/opt/homebrew/bin:/usr/local/bin:${JAVA_HOME:-/Library/Java/JavaVirtualMachines/jdk-17.jdk/Contents/Home}/bin:$HOME/google-cloud-sdk/bin:$PATH"

REQUIRED_VARS=(
  "GCP_PROJECT"
  "GCP_REGION"
  "GCP_USER"
  "GCP_SERVICE_ACCOUNT"
  "CHRONOS_API_KEY"
)

for var in "${REQUIRED_VARS[@]}"; do
  if [[ -z "${!var:-}" ]]; then
    echo "[ERROR] Required environment variable '$var' is empty in $ENV_FILE" >&2
    exit 1
  fi
done
