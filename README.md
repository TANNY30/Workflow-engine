# ⏳⚡ Chronos — Durable Workflow Engine (Mini Temporal).

> **Crash-proof distributed execution for ordinary Python code.**  
> Kill workers (`SIGKILL`) 💣. Kill the server JVM (`SIGKILL`) 💥. Every workflow still completes **exactly once** from the caller's perspective—with **zero lost cents** and **zero duplicate side effects**.

[![Kotlin 2.0](https://img.shields.io/badge/Server-Kotlin_2.0_%2B_Ktor-7F52FF?logo=kotlin&logoColor=white)](#)
[![Python 3.11](https://img.shields.io/badge/SDK-Python_3.11_Replay_Engine-3776AB?logo=python&logoColor=white)](#)
[![PostgreSQL 16](https://img.shields.io/badge/Storage-PostgreSQL_16_%2B_Flyway-4169E1?logo=postgresql&logoColor=white)](#)
[![GCP Cloud Run](https://img.shields.io/badge/Cloud-GCP_Cloud_Run_%2B_Cloud_SQL-4285F4?logo=googlecloud&logoColor=white)](#)
[![Terraform](https://img.shields.io/badge/IaC-Terraform_%2B_Cloud_Build-844FBA?logo=terraform&logoColor=white)](#)
[![Chaos Verified](https://img.shields.io/badge/Chaos_Tests-SIGKILL_Verified-22C55E)](#)

---

## 🎯 (Why This Project Exists)

| Signal Probed in Senior / Staff Interviews | How Chronos Proves It in Real Running Code |
| :--- | :--- |
| 🔁 **Deterministic Event-History Replay** | Custom Python coroutine replay engine rebuilds local state from Postgres `history_events` and raises `NonDeterminismError` on code divergence ([replay.py](sdk/python/chronos_sdk/replay.py)). |
| ⚖️ **At-Least-Once Delivery → Exactly-Once Effect** | Lease expiration + `409 LEASE_LOST` zombie-worker fencing paired with deterministic `idempotency_key` (`UNIQUE` constraints in double-entry Postgres ledger & A2A checkpoints). |
| 🧩 **Consistent Sharding & Lock-Free Competing Consumers** | 64-shard consistent hash router (`ShardRouter`) + atomic `FOR UPDATE SKIP LOCKED` task queues + single-row OCC locking. |
| 💸 **Distributed Sagas with Durable LIFO Rollbacks** | Money-Transfer Saga (`debit → durable timer → credit → finalize`) automatically executes crash-proof LIFO compensations on downstream failure ([workflows.py](demos/ledger_saga/workflows.py)). |
| 🤖 **Parallel Fan-Out Multi-Agent Orchestration (A2A)** | Durable `asyncio.gather()` fan-out across specialist agents with liveness heartbeats and deduplicated checkpoints ([demos/a2a_runner/](demos/a2a_runner/workflows.py)). |
| 💣 **Proven Under Chaos + Measured Benchmarks** | Live `SIGKILL` chaos suite (`$4,000.00` exact conservation across 12 concurrent runs) + verified local benchmarks (**6.24 WPS**, **1.15s** cold JVM crash recovery). |
| ☁️ **Zero-Click Production IaC** | One-command GCP deployment (Cloud Run v2, Cloud SQL Postgres 16 w/ 7-day PITR, Cloud Function 2nd Gen, Cloud Scheduler, Secret Manager, Cloud Build). |

---

## 🏗️ System Architecture

```mermaid
flowchart TB
    subgraph Clients["🖥️ Callers & Interactive Web UI"]
        CLI["🐍 Python ChronosClient / CLI"]
        UI["🌐 Accessible Interactive SPA (/)"]
    end

    subgraph Server["⚡ Kotlin Durable Workflow Server (Cloud Run v2)"]
        API["🛡️ Ktor HTTP/JSON API + X-API-Key / IAM"]
        Hist["📜 HistoryService (OCC + 64-Shard Router)"]
        Match["📬 MatchingService (SKIP LOCKED Leases)"]
        Timer["⏱️ TimerProcessor (Durable Timers + Reaper)"]
        Domain["💸 Double-Entry Ledger & 🤖 A2A Checkpoint APIs"]
    end

    subgraph Storage["🐘 PostgreSQL 16 (Cloud SQL + 7-Day PITR)"]
        PG[("workflow_executions • history_events<br/>task_queues • timers<br/>ledger_accounts • ledger_transfers • ledger_entries<br/>a2a_tasks • api_keys • audit_logs")]
    end

    subgraph Workers["🐍 Python SDK Workers (Deterministic Replay)"]
        LW["💸 chronos-ledger-worker<br/>(ledger-saga-queue)"]
        AW["🤖 chronos-a2a-worker<br/>(a2a-runner-queue)"]
    end

    subgraph Ops["🔎 Autonomous Governance"]
        FN["☁️ Cloud Function (2nd Gen)<br/>Hourly Ledger Conservation Reconciler"]
    end

    CLI --> API
    UI --> API
    API --> Hist
    API --> Domain
    Hist --> PG
    Match --> PG
    Timer --> PG
    Domain --> PG
    LW -->|"Long-Poll • Heartbeat • Replay"| Match
    AW -->|"Long-Poll • Heartbeat • Replay"| Match
    FN -->|"OIDC + X-API-Key"| API
```

### ✨ Core Capabilities
- **⚙️ Kotlin Durable Workflow Server (`server/`)**: Append-only event histories in PostgreSQL with optimistic concurrency control (`next_event_id` + row locking), deterministic sharding (`ShardRouter`, 64 shards), `FOR UPDATE SKIP LOCKED` task queues, durable timers, exponential backoff retries, lease timeouts with `409 LEASE_LOST` zombie-worker fencing, and Prometheus `/metrics`.
- **🐍 Python SDK (`sdk/python/`)**: Clean decorators (`@workflow.defn`, `@workflow.run`, `@workflow.signal`, `@activity.defn`), deterministic replay engine with `NonDeterminismError` detection, `asyncio.gather()` parallel fan-out, deterministic `workflow.now()` and `workflow.uuid4()`, reusable LIFO `Saga` rollback helper, and auto-retrying `ChronosClient` + `Worker` with native GCP OIDC support.
- **🌐 Interactive Accessible Web UI (`server/src/main/resources/static/`)**: Served at `/` for inspecting workflow runs & event timelines, creating ledger accounts, triggering Money-Transfer Sagas (including one-click Saga failure rollbacks), and launching A2A multi-agent pipelines.
- **💸 Demo Workload 1 — Ledger Money-Transfer Saga (`demos/ledger_saga/`)**: Multi-step double-entry transfer (`initiate` → `debit` → durable settlement timer → `credit` → `finalize`) with LIFO compensations (`reverse_credit` → `refund_debit`) and `UNIQUE(idempotency_key)` guaranteeing exact balance conservation.
- **🤖 Demo Workload 2 — A2A Durable Multi-Agent Runner (`demos/a2a_runner/`)**: Planner → parallel Specialist Agents (`research-agent`, `risk-compliance-agent`) with heartbeats → durable review cooldown → Reviewer synthesis, backed by idempotent Postgres checkpoints.
- **💣 Chaos Tests (`tests/chaos/`)**: Randomly `SIGKILL`s live worker OS processes and hard-kills/restarts the Kotlin JVM mid-flight, proving 100% completion and exact-once financial conservation.
- **📈 Benchmarks (`tests/benchmarks/`)**: Verified local run (macOS + PostgreSQL 16.16, 40 concurrent 2-activity workflows): **6.24 WPS**, **p50 = 6,298 ms**, **p99 = 6,403 ms** (full 40-workflow burst), and **cold JVM `SIGKILL` crash recovery = 1,152 ms** (`reports/benchmark_results.json`).
- **☁️ GCP Infrastructure (`infra/terraform/`, `infra/cloudbuild/`, `infra/cloud_function/`)**: Deploys Cloud Run v2 (Server + Ledger Worker + A2A Worker), Cloud SQL PostgreSQL 16 (w/ PITR), Cloud Function (2nd Gen) Reconciler + Cloud Scheduler, Artifact Registry, and Secret Manager — 100% driven by `.env`.

---

## ⚡ Command Cheatsheet (Local & GCP)

| Goal | One-Line Command |
| :--- | :--- |
| 🧪 **Run ALL 7 Test Stages** (Kotlin, SDK, Security, Demos, Chaos, Benchmarks, Terraform) | `./scripts/test_all.sh` *(or `make test-all`)* |
| 🏠 **Run Local Demo** (starts server + workers + sample Ledger & A2A runs) | `./scripts/run_and_deploy.sh --local-only` *(or `make run-local`)* |
| 🚀 **All-in-One: Local Demo → Full Tests → GCP Deploy** | `./scripts/run_and_deploy.sh` *(or `make run-and-deploy`)* |
| ☁️ **Deploy Everything to GCP Only** (Cloud Build + Terraform) | `./scripts/deploy_all.sh` *(or `make deploy-all`)* |
| 🔥 **Run Live End-to-End GCP Demo** (Cloud Run + Cloud SQL + Cloud Function) | `./scripts/demo_gcp_live.sh` |
| 🌐 **Push Interactive UI to GCP & Open in Chrome** | `./scripts/open_gcp_ui.sh` *(or `--skip-deploy`)* |
| 🧹 **Tear Down All GCP Resources (Stop Cloud Billing)** | `./scripts/teardown_gcp.sh` *(or `make teardown-gcp`)* |

---

## 🚦 Quickstart (Local)

### 1. Configure `.env` 🔐
```bash
cp .env.example .env
# Fill in GCP_PROJECT, GCP_USER, GCP_SERVICE_ACCOUNT, and local Postgres/API key settings.
```

### 2. Start PostgreSQL 16 🐘
```bash
brew services start postgresql@16
# OR run the full containerized stack with Docker Compose:
docker compose up --build
```

### 3. Run the Complete 7-Stage Test Suite 🧪
```bash
./scripts/test_all.sh
# or: make test-all
```
See [HOW_TO_TEST.md](HOW_TO_TEST.md) for every stage, docstring contract, expected outcome, and failure remediation.

### 4. Deploy Everything to GCP ☁️
```bash
./scripts/deploy_all.sh
# or all-in-one (local demo -> full tests -> GCP deploy):
./scripts/run_and_deploy.sh
# or GCP deploy only:
./scripts/run_and_deploy.sh --deploy-only
```
This loads `.env`, enables all required GCP APIs (including `sqladmin.googleapis.com` for Cloud SQL PostgreSQL, Cloud Run, Cloud Build, Cloud Functions, Artifact Registry, and Secret Manager), builds and pushes all 3 container images via **Cloud Build**, applies the **Terraform** stack, and runs a post-deploy `/readyz` smoke check.

---

## 🔥 Live GCP Demo & Verification

### Run the Live End-to-End GCP Demo
```bash
cd /Users/tanmayupadhyay/Downloads/ledger && ./scripts/demo_gcp_live.sh
```
This verifies the full live GCP deployment end-to-end:
- ⚡ **Cloud Run Kotlin Server + Cloud SQL PostgreSQL 16**: Persists append-only event histories across consistent shards.
- 💸 **Cloud Run Ledger Saga Worker**:
  - Executes a happy-path `$75.00` transfer across a 2-second durable timer (`COMPLETED`).
  - Executes a forced-failure `$100.00` transfer (`DestinationRejectedError`), automatically triggering `compensate_refund_debit` with a deterministic idempotency key to restore Alice's exact balance (`COMPENSATED`).
- 🤖 **Cloud Run A2A Worker**: Executes `DurableMultiAgentWorkflow` (Planner → parallel Research & Risk-Compliance → Reviewer).
- 🔎 **Cloud Function (2nd Gen) Reconciler**: Verifies `server_ready: true`, exact total balance conservation (`total_balance_cents`), zero negative accounts, and `invariant_ok: true`.

---

## 🤖 A2A Multi-Agent Runner — Architecture & Live Inspection

### 1. Why Is A2A Here & What Is Its Relationship to the Ledger? 🧠
**A2A does not touch ledger balances.** It is a **second, independent demo workload** running on the same Chronos durable workflow engine:
- **Platform (`chronos-workflow-server` + Cloud SQL Postgres)**: General-purpose durable workflow engine (like Temporal).
- **Workload #1 (`chronos-ledger-worker`)**: Sequential **Money-Transfer Sagas** (debit → durable timer → credit → LIFO refund rollback on failure).
- **Workload #2 (`chronos-a2a-worker`)**: **Durable Multi-Agent (A2A) Orchestration** (parallel fan-out/fan-in + heartbeats + crash-proof checkpoints).

Running both on one platform proves Chronos handles both financial transactions and parallel AI agent pipelines cleanly.

### 2. Where Is the A2A Agent Deployed on GCP? 🗺️
It runs as its own dedicated **Cloud Run service**:
- **Cloud Run Service**: `chronos-a2a-worker` (`infra/terraform/cloud_run.tf`, built from `demos/a2a_runner/Dockerfile`).
- **Task Queue**: Polls `a2a-runner-queue` on `chronos-workflow-server` (isolated from `ledger-saga-queue`).
- **Database Table**: Stores deduplicated agent step artifacts in `a2a_tasks` in Cloud SQL Postgres (`V3__a2a_agent_tasks.sql`).

In GCP Console → **Cloud Run**, all 3 services run side-by-side:
1. `chronos-workflow-server` (Kotlin engine)
2. `chronos-ledger-worker` (Python Ledger Saga worker)
3. `chronos-a2a-worker` (Python A2A Multi-Agent worker)

### 3. What Does the A2A Workflow Actually Do? 🔄
Inside `demos/a2a_runner/workflows.py` and `demos/a2a_runner/activities.py`:
1. **`planner-agent`**: Decomposes the goal into structured specialist subtasks.
2. **Parallel Fan-Out (`asyncio.gather`)**: Runs **`research-agent`** and **`risk-compliance-agent`** concurrently with activity heartbeats and automatic retries.
3. **`reviewer-agent`**: Aggregates both specialist artifacts and evidence hashes into a final approved deliverable.

If `chronos-a2a-worker` crashes mid-run, Chronos replays the event history and resumes without re-executing already-checkpointed agents.

### 4. See Your Live A2A Output on GCP 👀
```bash
cd /Users/tanmayupadhyay/Downloads/ledger && source scripts/load_env.sh
SERVER_URL=$(cd infra/terraform && terraform output -raw chronos_server_url)
curl -sS "$SERVER_URL/api/v1/a2a/tasks" \
  -H "Authorization: Bearer $(gcloud auth print-identity-token)" \
  -H "X-API-Key: $(gcloud secrets versions access latest --secret=chronos-api-key --project=$GCP_PROJECT)" | python3 -m json.tool
```

---

## 🌐 Interactive Browser Frontend (Local & GCP Cloud Run)

Chronos serves a responsive, accessible **Web Inspector & Interactive Demo UI** at `/` (`server/src/main/resources/static/`), supporting:
- 📜 Inspecting live **Workflow Executions** and clicking any row to view its append-only **Event History Timeline**.
- 💸 **Creating Ledger Accounts** and **Starting Money-Transfer Sagas** (including a one-click *"Simulate Credit Failure"* toggle to watch automatic Saga refund compensation live).
- 🤖 **Launching A2A Multi-Agent Pipelines** and viewing checkpointed agent tasks.

### Push the New Interactive UI to GCP & Open It in Chrome (One Command) 🚀
```bash
# Redeploy updated UI to Cloud Run, start local IAM proxy, and open Chrome:
cd /Users/tanmayupadhyay/Downloads/ledger && ./scripts/open_gcp_ui.sh
# or: make open-gcp-ui

# Already deployed? Skip redeploy and open Chrome immediately:
cd /Users/tanmayupadhyay/Downloads/ledger && ./scripts/open_gcp_ui.sh --skip-deploy
```
**Step-by-step instructions once Chrome opens at `http://127.0.0.1:8080`:**
1. Your production `X-API-Key` from Secret Manager is automatically copied to your macOS clipboard.
2. Press **`Cmd+V`** into the top-right **Chronos X-API-Key** box and click **Connect**.
3. Open the **Double-Entry Ledger** tab to create accounts, pick them from the live dropdowns, and launch a Money-Transfer Saga (or toggle *"Simulate Credit Failure"* to watch automatic LIFO Saga compensation live).
4. Press **`Ctrl+C`** in the terminal when finished to stop the local IAM proxy (`scripts/gcp_ui_proxy.py`, which authenticates via `gcloud auth print-identity-token` and verifies readiness on `/readyz` since Cloud Run reserves `/healthz`).

*(If port `8080` is busy locally, override it with `UI_PROXY_PORT=8090 ./scripts/open_gcp_ui.sh --skip-deploy`.)*

---

## 🧹 Tear Down GCP Resources (Stop Cloud Billing)

To cleanly destroy all Terraform-managed GCP resources (Cloud Run services, Cloud SQL PostgreSQL, Cloud Function, Cloud Scheduler, Artifact Registry, and Secret Manager secrets) when you are finished demoing:

```bash
cd /Users/tanmayupadhyay/Downloads/ledger && ./scripts/teardown_gcp.sh
# or: make teardown-gcp
# Non-interactive (skip prompt):
./scripts/teardown_gcp.sh --auto-approve
```

---

## 🛡️ Production Standards

### 🔐 Security & Authentication
- Zero hardcoded secrets in source control. Local dev uses gitignored `.env`; GCP production stores DB passwords and API keys in **Secret Manager** and injects them as runtime env secrets on Cloud Run & Cloud Functions.
- API keys are stored hashed with **SHA-256** (`api_keys.key_hash`) and validated via `X-API-Key` (preferred behind Cloud Run IAM proxy) or `Authorization: Bearer <key>` with role-based access (`ADMIN`, `WORKER`, `CLIENT`) and namespace isolation.
- All GCP services (Cloud Run, Cloud Build, Cloud Function, Cloud Scheduler) execute under the least-privilege service account configured via `GCP_SERVICE_ACCOUNT` in `.env`.

### 🗂️ Database Migrations
- Schema evolution is version-controlled via **Flyway** (`server/src/main/resources/db/migration/V1..V4`) and applied automatically on server startup inside a locked migration transaction with exponential startup retries.

### 💾 Backup & Recovery Strategy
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

## 📚 Deep-Dive Documentation
- ⚖️ **[TRADEOFFS.md](TRADEOFFS.md)** — Staff/MAANG architectural trade-offs (event sourcing, Postgres vs Cassandra, deterministic replay, idempotency, sharding, and split-brain prevention).
- 🧪 **[HOW_TO_TEST.md](HOW_TO_TEST.md)** — Complete catalog of every test across all 7 stages, expected success criteria, failure diagnostics, and remediation steps.
