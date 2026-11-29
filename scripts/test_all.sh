#!/usr/bin/env bash
# ==============================================================================
# Chronos Durable Workflow Engine — Unified Complete Test Suite Runner
# Runs:
#   1. Kotlin Server Unit + PostgreSQL Integration Tests + FatJar Build
#   2. Python SDK Unit & Deterministic Replay Tests
#   3. API Security, Input Validation, Web UI, Metrics & Cloud Function Tests
#   4. Demo Workloads E2E Tests (Ledger Money-Transfer Saga & A2A Multi-Agent)
#   5. Chaos Engineering Suite (Random Worker & Server SIGKILL Durability)
#   6. Benchmark Suite (WPS, p50/p95/p99 Latency, Crash Recovery Time)
#   7. Terraform Configuration Format & Validation Checks
#
# Usage:
#   ./scripts/test_all.sh                    # Run EVERYTHING
#   ./scripts/test_all.sh --only <stage>     # server|sdk|security|demos|chaos|benchmarks|terraform
# ==============================================================================
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
source "$ROOT_DIR/scripts/load_env.sh"

ONLY_STAGE=""
if [[ "${1:-}" == "--only" && -n "${2:-}" ]]; then
  ONLY_STAGE="$2"
fi

PYTHON_BIN="$ROOT_DIR/.venv/bin/python"
PYTEST_BIN="$ROOT_DIR/.venv/bin/pytest"
if [[ ! -x "$PYTEST_BIN" ]]; then
  echo "[INFO] Creating Python virtual environment and installing chronos-sdk..."
  python3 -m venv "$ROOT_DIR/.venv"
  "$ROOT_DIR/.venv/bin/pip" install -e "$ROOT_DIR/sdk/python[dev]"
fi

export PYTHONPATH="$ROOT_DIR"

should_run() {
  [[ -z "$ONLY_STAGE" || "$ONLY_STAGE" == "$1" ]]
}

banner() {
  echo ""
  echo "=============================================================================="
  echo "  $1"
  echo "=============================================================================="
}

# Verify PostgreSQL is reachable before running DB-backed suites
check_postgres() {
  if command -v pg_isready >/dev/null 2>&1; then
    if ! pg_isready -h "$POSTGRES_HOST" -p "$POSTGRES_PORT" -q; then
      echo "[ERROR] PostgreSQL is not reachable at $POSTGRES_HOST:$POSTGRES_PORT." >&2
      echo "[REMEDY] Start local Postgres with: brew services start postgresql@16  (or: docker compose up -d postgres)" >&2
      exit 1
    fi
  fi
}

if should_run "server"; then
  banner "STAGE 1/7 — Kotlin Server Unit, PostgreSQL Integration Tests & FatJar"
  check_postgres
  (cd "$ROOT_DIR/server" && gradle test fatJar --no-daemon)
fi

if should_run "sdk"; then
  banner "STAGE 2/7 — Python SDK & Deterministic Replay Unit Tests"
  "$PYTEST_BIN" "$ROOT_DIR/sdk/python/tests" -v
fi

if should_run "security"; then
  banner "STAGE 3/7 — API Security, Validation, Web UI, Metrics & Cloud Function Tests"
  check_postgres
  "$PYTEST_BIN" "$ROOT_DIR/tests/test_api_and_security.py" -v
fi

if should_run "demos"; then
  banner "STAGE 4/7 — Demo Workloads E2E (Ledger Saga + A2A Multi-Agent Runner)"
  check_postgres
  "$PYTEST_BIN" "$ROOT_DIR/tests/test_demos_e2e.py" -v
fi

if should_run "chaos"; then
  banner "STAGE 5/7 — Chaos Tests (Random Worker & Server SIGKILL Exactly-Once Proof)"
  check_postgres
  "$PYTEST_BIN" "$ROOT_DIR/tests/chaos/test_chaos_durability.py" -v
fi

if should_run "benchmarks"; then
  banner "STAGE 6/7 — Performance Benchmarks (WPS, p99 Latency, Crash Recovery Time)"
  check_postgres
  "$PYTEST_BIN" "$ROOT_DIR/tests/benchmarks/test_benchmarks.py" -v -s
fi

if should_run "terraform"; then
  banner "STAGE 7/7 — Terraform Formatting & Configuration Validation"
  if ! command -v terraform >/dev/null 2>&1; then
    echo "[ERROR] terraform CLI not found on PATH." >&2
    exit 1
  fi
  (
    cd "$ROOT_DIR/infra/terraform"
    terraform fmt -check -recursive
    terraform init -backend=false -input=false >/dev/null
    terraform validate
  )
fi

banner "ALL REQUESTED TEST SUITES PASSED SUCCESSFULLY"
if [[ -f "$ROOT_DIR/reports/benchmark_results.json" ]]; then
  echo "Latest benchmark report ($ROOT_DIR/reports/benchmark_results.json):"
  cat "$ROOT_DIR/reports/benchmark_results.json"
fi
