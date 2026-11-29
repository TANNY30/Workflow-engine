# Chronos — Durable Workflow Engine (Mini Temporal)

**Chronos** is an event-sourced, crash-proof durable workflow engine built with a **Kotlin (Ktor + PostgreSQL + Flyway)** server and a **Python SDK** featuring **deterministic event-history replay**. Developers write multi-step business logic as ordinary `async def` Python code, and Chronos guarantees every workflow completes reliably even when workers or the workflow server are hard-killed (`SIGKILL`) mid-execution.

---

## Architecture Overview

```text
┌───────────────────────────┐       ┌──────────────────────────────────────────────────┐
│ Callers & Web Inspector UI│──────▶│      Kotlin Workflow Server (Ktor + Netty)       │
│  - Python ChronosClient   │ HTTP  │  - API Key / Bearer Auth + Namespace RBAC        │
│  - Accessible SPA at `/`  │ JSON  │  - HistoryService (OCC + 64-Shard Consistent Hash)│
└───────────────────────────┘       │  - MatchingService (SKIP LOCKED Task Queues)     │
                                    │  - TimerProcessor (Durable Timers + Lease Reaper)│
                                    │  - Double-Entry Ledger & A2A Checkpoint APIs     │
                                    └────────────────────────┬─────────────────────────┘
                                                             │ HikariCP + Flyway (V1..V4)
                                                             ▼
                                    ┌──────────────────────────────────────────────────┐
                                    │             PostgreSQL 16 / Cloud SQL            │
                                    │  workflow_executions | history_events (append-only)
                                    │  task_queues         | timers                    │
                                    │  ledger_accounts / ledger_transfers / entries    │
                                    │  a2a_tasks           | api_keys / audit_logs     │
                                    └────────────────────────▲─────────────────────────┘
                                                             │ Long-Poll + Heartbeat + Complete
                                    ┌────────────────────────┴─────────────────────────┐
                                    │          Python SDK Workers (Replay Engine)      │
                                    │  - Ledger Money-Transfer Saga Worker             │
                                    │  - A2A Durable Multi-Agent Task Runner Worker    │
                                    └──────────────────────────────────────────────────┘
```

### Core Capabilities
- **Kotlin Durable Workflow Server (`server/`)**: Persists immutable append-only event histories in PostgreSQL with optimistic concurrency control (`next_event_id` + row locking), deterministic sharding (`ShardRouter`, 64 shards), `FOR UPDATE SKIP LOCKED` task queues, durable timers, exponential backoff retries, lease timeouts with zombie-worker fencing, and Prometheus `/metrics`.
- **Python SDK (`sdk/python/`)**: Decorators (`@workflow.defn`, `@workflow.run`, `@workflow.signal`, `@activity.defn`), deterministic replay engine with `NonDeterminismError` detection, `asyncio.gather()` parallel fan-out support, deterministic `workflow.now()` and `workflow.uuid4()`, reusable LIFO `Saga` compensation helper, and resilient auto-retrying `ChronosClient` + `Worker`.
- **Accessible Web Inspector UI (`server/src/main/resources/static/`)**: Served directly at `/` for inspecting workflow executions, append-only event history timelines, double-entry ledger balances, and A2A checkpoints (keyboard-navigable, ARIA landmarks, loading/error/empty states).
- **Demo Workload 1 — Ledger Money-Transfer Saga (`demos/ledger_saga/`)**: Multi-step double-entry transfer (`initiate` → `debit` → durable settlement timer → `credit` → `finalize`) with LIFO Saga compensations (`reverse_credit` → `refund_debit`) and `UNIQUE(idempotency_key)` guaranteeing exact balance conservation under retries and crashes.
- **Demo Workload 2 — A2A Durable Multi-Agent Task Runner (`demos/a2a_runner/`)**: Planner → parallel fan-out across Specialist Agents (`research-agent`, `risk-compliance-agent`) with heartbeats → durable review cooldown → Reviewer synthesis, with idempotent Postgres checkpoints.
- **Chaos Tests (`tests/chaos/`)**: Randomly `SIGKILL`s live worker OS processes and hard-kills/restarts the Kotlin server JVM mid-flight, proving 100% completion and exact-once financial conservation.
- **Benchmarks (`tests/benchmarks/`)**: Measures sustained Workflows/sec (WPS), p50/p95/p99 latency, and cold-restart server crash recovery time.
  - Latest verified local run (macOS + PostgreSQL 16.16, 40 concurrent 2-activity workflows): **4.91 WPS**, **p99 = 8,145.73 ms** (full batch burst), and **cold JVM `SIGKILL` crash recovery = 1,460.84 ms** (`reports/benchmark_results.json`).
- **GCP Infrastructure (`infra/terraform/`, `infra/cloudbuild/`, `infra/cloud_function/`)**: Deploys Cloud Run v2 (Server + Ledger Worker + A2A Worker), Cloud SQL for PostgreSQL 16 (with PITR), Cloud Function (2nd Gen) Ledger Reconciler + Cloud Scheduler, Artifact Registry, and Secret Manager — all driven by `.env` (`$GCP_PROJECT`, `$GCP_USER`, `$GCP_SERVICE_ACCOUNT`).

---

## Quickstart (Local)

### 1. Configure `.env`
```bash
cp .env.example .env
# Review GCP_PROJECT, GCP_USER, GCP_SERVICE_ACCOUNT, and local Postgres settings.
```

### 2. Start PostgreSQL 16
Using Homebrew PostgreSQL:
```bash
brew services start postgresql@16
```
Or using Docker Compose (full stack):
```bash
docker compose up --build
```

### 3. Run the Complete Test Suite (One Command)
```bash
./scripts/test_all.sh
# or: make test-all
```
See [HOW_TO_TEST.md](HOW_TO_TEST.md) for every stage, docstring contract, expected outcome, and failure remediation.

### 4. Deploy Everything to GCP (One Command)
```bash
./scripts/deploy_all.sh
# or all-in-one (local demo -> full tests -> GCP deploy):
./scripts/run_and_deploy.sh
# or GCP deploy only:
./scripts/run_and_deploy.sh --deploy-only
```
This loads `.env`, enables all required GCP APIs (including `sqladmin.googleapis.com` for Cloud SQL PostgreSQL, Cloud Run, Cloud Build, Cloud Functions, Artifact Registry, and Secret Manager), builds and pushes all 3 container images via **Cloud Build**, applies the **Terraform** stack, and runs a post-deploy `/readyz` smoke verification.

---

## Live GCP Demo & Verification

### Run the Live End-to-End GCP Demo
Once deployed, run the live demo script against your deployed Cloud Run services, Cloud SQL Postgres, and Cloud Function reconciler:
```bash
cd /Users/tanmayupadhyay/Downloads/ledger && ./scripts/demo_gcp_live.sh
```
This verifies the full live GCP deployment end-to-end:
- **Cloud Run Kotlin Server + Cloud SQL PostgreSQL 16**: Persists append-only event histories across consistent shards.
- **Cloud Run Ledger Saga Worker**:
  - Executes a happy-path `$75.00` transfer across a 2-second durable timer (`COMPLETED`).
  - Executes a forced-failure `$100.00` transfer (`DestinationRejectedError`), automatically triggering `compensate_refund_debit` with a deterministic idempotency key to restore Alice's exact balance (`COMPENSATED`).
- **Cloud Run A2A Worker**: Executes `DurableMultiAgentWorkflow` (Planner → parallel Research & Risk-Compliance → Reviewer).
- **Cloud Function (2nd Gen) Reconciler**: Verifies `server_ready: true`, exact total balance conservation (`total_balance_cents`), zero negative accounts, and `invariant_ok: true`.

---

## A2A Multi-Agent Runner — Architecture & Live Inspection

### 1. Why Is A2A Here & What Is Its Relationship to the Ledger?
**A2A does not touch ledger balances.** It is a **second, independent demo workload** running on the same Chronos durable workflow engine:
- **Platform (`chronos-workflow-server` + Cloud SQL Postgres)**: General-purpose durable workflow engine (like Temporal).
- **Workload #1 (`chronos-ledger-worker`)**: Sequential **Money-Transfer Sagas** (debit → durable timer → credit → LIFO refund rollback on failure).
- **Workload #2 (`chronos-a2a-worker`)**: **Durable Multi-Agent (A2A) Orchestration** (parallel fan-out/fan-in + heartbeats + crash-proof checkpoints).

Running both on one platform demonstrates that Chronos handles both financial transactions and parallel AI agent pipelines cleanly.

### 2. Where Is the A2A Agent Deployed on GCP?
It runs as its own dedicated **Cloud Run service**:
- **Cloud Run Service**: `chronos-a2a-worker` (`infra/terraform/cloud_run.tf`, built from `demos/a2a_runner/Dockerfile`).
- **Task Queue**: Polls `a2a-runner-queue` on `chronos-workflow-server` (isolated from `ledger-saga-queue`).
- **Database Table**: Stores deduplicated agent step artifacts in `a2a_tasks` in Cloud SQL Postgres (`V3__a2a_agent_tasks.sql`).

In GCP Console → **Cloud Run**, all 3 services run side-by-side:
1. `chronos-workflow-server` (Kotlin engine)
2. `chronos-ledger-worker` (Python Ledger Saga worker)
3. `chronos-a2a-worker` (Python A2A Multi-Agent worker)

### 3. What Does the A2A Workflow Actually Do?
Inside `demos/a2a_runner/workflows.py` and `demos/a2a_runner/activities.py`:
1. **`planner-agent`**: Decomposes the goal into structured specialist subtasks.
2. **Parallel Fan-Out (`asyncio.gather`)**: Runs **`research-agent`** and **`risk-compliance-agent`** concurrently with activity heartbeats and automatic retries.
3. **`reviewer-agent`**: Aggregates both specialist artifacts and evidence hashes into a final approved deliverable.

If `chronos-a2a-worker` crashes mid-run, Chronos replays the event history and resumes without re-executing already-checkpointed agents.

### 4. See Your Live A2A Output on GCP
```bash
cd /Users/tanmayupadhyay/Downloads/ledger && source scripts/load_env.sh
SERVER_URL=$(cd infra/terraform && terraform output -raw chronos_server_url)
curl -sS "$SERVER_URL/api/v1/a2a/tasks" \
  -H "Authorization: Bearer $(gcloud auth print-identity-token)" \
  -H "X-API-Key: $(gcloud secrets versions access latest --secret=chronos-api-key --project=$GCP_PROJECT)" | python3 -m json.tool
```

---

## Interactive Browser Frontend (Local & GCP Cloud Run)

Chronos serves a responsive, accessible **Web Inspector & Interactive Demo UI** at `/` (`server/src/main/resources/static/`), supporting:
- Inspecting live **Workflow Executions** and clicking any row to view its append-only **Event History Timeline**.
- **Creating Ledger Accounts** and **Starting Money-Transfer Sagas** (including a one-click *"Simulate Credit Failure"* toggle to watch automatic Saga refund compensation live).
- **Launching A2A Multi-Agent Pipelines** and viewing checkpointed agent tasks.

### Push the New Interactive UI to GCP & Open It in Chrome (One Command)
```bash
cd /Users/tanmayupadhyay/Downloads/ledger && ./scripts/open_gcp_ui.sh
# or: make open-gcp-ui
# If already deployed and you just want to reopen Chrome via the proxy:
./scripts/open_gcp_ui.sh --skip-deploy
```
This redeploys the latest UI to Cloud Run, copies your production `X-API-Key` from Secret Manager to your macOS clipboard (`Cmd+V` into the top-right box and click **Connect**), starts the authenticated Cloud Run proxy at `http://127.0.0.1:8080`, and opens Chrome automatically.

*(Manual alternative: start `gcloud run services proxy chronos-workflow-server --project="$GCP_PROJECT" --region="$GCP_REGION" --port=8080`, fetch the key via `gcloud secrets versions access latest --secret=chronos-api-key --project="$GCP_PROJECT"`, and open `http://127.0.0.1:8080`.)*

---

## Tear Down GCP Resources (Stop Cloud Billing)

To cleanly destroy all Terraform-managed GCP resources (Cloud Run services, Cloud SQL PostgreSQL, Cloud Function, Cloud Scheduler, Artifact Registry, and Secret Manager secrets) when you are finished testing:

```bash
cd /Users/tanmayupadhyay/Downloads/ledger && ./scripts/teardown_gcp.sh
# or: make teardown-gcp
# Non-interactive (skip prompt):
./scripts/teardown_gcp.sh --auto-approve
```

---

## Production Standards

### Security & Authentication
- Zero hardcoded secrets in source control. Local dev uses gitignored `.env`; GCP production stores DB passwords and API keys in **Secret Manager** and injects them as runtime env secrets on Cloud Run & Cloud Functions.
- API keys are stored hashed with **SHA-256** (`api_keys.key_hash`) and validated via `Authorization: Bearer <key>` or `X-API-Key` with role-based access (`ADMIN`, `WORKER`, `CLIENT`) and namespace isolation.
- All GCP services (Cloud Run, Cloud Build, Cloud Function, Cloud Scheduler) execute under the least-privilege service account configured via `GCP_SERVICE_ACCOUNT` in `.env`.

### Database Migrations
- Schema evolution is version-controlled via **Flyway** (`server/src/main/resources/db/migration/V1..V4`) and applied automatically on server startup inside a locked migration transaction.

### Backup & Recovery Strategy
- **Automated Daily Backups & PITR (GCP Cloud SQL)**: Terraform configures Cloud SQL PostgreSQL 16 with automated daily backups at `03:00 UTC` (7 retained backups) and **7-day Point-in-Time Recovery (PITR)** via continuous WAL archiving.
- **Logical Export / Restore Runbook**:
  ```bash
  # Backup
  pg_dump -h "$POSTGRES_HOST" -U "$POSTGRES_USER" -Fc "$POSTGRES_DB" > chronos_$(date +%Y%m%d).dump
  # Restore
  pg_restore -h "$POSTGRES_HOST" -U "$POSTGRES_USER" -d "$POSTGRES_DB" --clean --if-exists chronos_YYYYMMDD.dump
  ```
- **Crash Recovery**: Because the Kotlin server and Python workers are stateless outside PostgreSQL, any crashed container restarts cleanly, reloads uncompleted tasks via lease expiration (`TimerProcessor`), and reconstructs workflow execution state via deterministic replay.

---

## Documentation
- **[TRADEOFFS.md](TRADEOFFS.md)** — Detailed MAANG-level architectural trade-offs (event sourcing, Postgres vs Cassandra, deterministic replay, idempotency, sharding, and failure recovery).
- **[HOW_TO_TEST.md](HOW_TO_TEST.md)** — Complete catalog of every test, expected success criteria, failure diagnostics, and remediation steps.
