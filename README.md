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

## 🧭 What Is Chronos? (1-Minute Read)

**Chronos is a PostgreSQL-backed Durable Execution Engine (`server/`, Kotlin) paired with a Deterministic Replay SDK (`sdk/python/`, Python).**

It is **not** a cron scheduler and **not** a monolithic payments/agent app:
- **Core Product (Engine + SDK)**: Persists append-only workflow histories, dispatches leased workflow & activity tasks, fires durable timers, retries with exponential backoff, fences zombie workers, and replays Python workflow code deterministically after crashes.
- **Reference Workloads (`demos/`)**: The **Double-Entry Ledger Money-Transfer Saga** and **Over-the-Wire A2A Multi-Agent Runner** are two independent tenant applications built *on top of* the SDK to prove the engine handles both transactional Sagas and parallel AI agent pipelines.
- **Operations Packaging (`server/.../static/`, `infra/`)**: The built-in Web Inspector UI and Terraform + Cloud Build stack package the engine for one-command local & GCP verification.

---

## 🥊 How Chronos Differs from Temporal, Restate, Dagster & Conductor

| System | Storage & Ops Footprint | Programming Model | Primary Niche | Where Chronos Differs |
| :--- | :--- | :--- | :--- | :--- |
| **Temporal** | Go multi-service cluster (Frontend, History, Matching, Worker) + Cassandra/MySQL/Postgres + Elasticsearch | Code-first deterministic replay (Go/Java/TS/Python) | Planet-scale enterprise durable execution | Chronos implements Temporal's core primitives (event history, OCC, 64-shard routing, lease fencing, deterministic replay) in **one single-binary Kotlin server + plain PostgreSQL 16**—readable end-to-end in ~4.3k LOC with zero external brokers or visibility clusters. |
| **Restate** | Rust runtime with embedded Raft distributed log | Code-first RPC / Virtual Objects | Ultra-low-latency durable RPC & state | Chronos delegates durability, replication, and PITR entirely to **standard PostgreSQL 16 (`FOR UPDATE SKIP LOCKED`)**, avoiding a custom consensus/storage engine. |
| **Dagster** | Python daemon + Postgres/SQLite | Declarative Software-Defined Assets (DAGs) | Batch data & ML pipelines | Dagster optimizes asset lineage and batch scheduling; Chronos is built for **low-latency, long-running transactional Sagas, durable timers, and `SIGKILL` crash recovery**. |
| **Netflix Conductor** | Java server + Redis/DynoQueues + Elasticsearch | JSON/DSL workflow state graphs | Microservice DAG orchestration | Conductor externalizes control flow into static JSON graphs; Chronos lets engineers write **ordinary Python `async def`, `try/except`, loops, and `asyncio.gather()`** with full replay semantics. |

---

## 🛡️ Durability Guarantees & Failure Semantics (Exact Contract)

| Guarantee | Exact Chronos Semantics | How It Is Enforced & Verified |
| :--- | :--- | :--- |
| **Task Delivery** | **At-least-once** | Tasks are leased via `SELECT ... FOR UPDATE SKIP LOCKED` with `lease_expires_at`. Crashed workers lose their lease; `TimerProcessor` re-enqueues `attempt + 1` with exponential backoff + jitter. |
| **Caller-Visible Side Effects** | **Exactly-once** *(when downstream honors idempotency key)* | Every activity receives a deterministic `idempotency_key` (`{workflow_id}:{run_id}:{scheduled_event_id}`). `ledger_entries(idempotency_key)` and `a2a_tasks(idempotency_key)` enforce `UNIQUE` deduplication atomically inside the same SQL transaction—plus remote A2A agents deduplicate on JSON-RPC `params.id`. |
| **Zombie-Worker Fencing** | **Strict lease fencing** | Late completions from paused/zombie workers whose lease expired are rejected with `HTTP 409 LEASE_LOST` (`status != 'LEASED' OR worker_id != caller`). |
| **Crash Recovery** | **Zero lost workflows (server or worker `SIGKILL`)** | Server and workers are stateless outside PostgreSQL; every state transition commits atomically before returning HTTP `200`. Verified under live `SIGKILL` chaos tests (**1.15s** cold JVM recovery, `$4,000.00` exact conservation). |
| **Deterministic Replay** | **Full history replay + divergence guard** | On every workflow task, `replay_workflow()` steps the coroutine in a single-threaded micro-task loop against `history_events`, never re-executing completed activities, providing deterministic `workflow.now()`/`workflow.uuid4()`, and raising **`NonDeterminismError`** immediately if code diverges from recorded history. |

---

## 📊 Real Implementation vs. Scaffolding & Demos (Measured LOC)

Roughly **~69% of the codebase (~6,061 / 8,832 LOC)** is real engine, replay SDK, and automated/chaos test code—not thin wrappers or mocks:

| Layer | Path | Measured LOC | What Is Real vs. Demo-Scoped |
| :--- | :--- | :---: | :--- |
| ⚙️ **Core Durable Engine + SQL** | `server/src/main/` (Kotlin + Flyway `V1`–`V4`) | **3,122** | **100% real implementation**: OCC event store, 64-shard router, `SKIP LOCKED` queues, durable timers, lease reaper, backoff calculator, SHA-256 auth, double-entry ledger & A2A APIs. |
| 🐍 **Deterministic Replay SDK** | `sdk/python/chronos_sdk/` | **1,195** | **100% real implementation**: Coroutine replay state machine, `NonDeterminismError`, `asyncio.gather()` fan-out, LIFO `Saga`, `RetryPolicy`, resilient HTTP/OIDC client & concurrent worker. |
| 🧪 **Tests, Chaos & Benchmarks** | `server/src/test/`, `sdk/python/tests/`, `tests/` | **1,744** | **100% real execution**: Live PostgreSQL 16 integration tests, live OS-process `SIGKILL` chaos suite (workers + remote A2A agent + Kotlin JVM), and WPS/p99/recovery benchmarks. |
| 💸🤖 **Reference Demo Workloads** | `demos/ledger_saga/`, `demos/a2a_runner/` | **1,156** | **Real workflows, Postgres ledger & HTTP JSON-RPC 2.0 A2A protocol** (`/.well-known/agent.json`). External bank gateways and LLM inference inside demo activities are deterministic local logic so chaos tests stay reproducible without paid third-party APIs. |
| 🌐 **Interactive Inspector UI** | `server/src/main/resources/static/` | **803** | Zero-dependency accessible SPA served directly by Ktor. |
| ☁️ **GCP IaC & Automation** | `infra/` (Terraform, Cloud Build, Cloud Function) | **812** | Real production Terraform deploying 6 Cloud Run v2 services, Cloud SQL Postgres 16 (w/ PITR), Secret Manager, Cloud Function & Scheduler. |

---

## 🧠 Why Kotlin Powers the Core Engine & Python Holds the Rest

- **Why Kotlin (JVM) for the Core Engine (`server/` — 3,122 LOC)**:
  - **Strong Static Typing for State-Machine Invariants**: Event histories, command schemas, lease states, and SQL transaction boundaries benefit from compile-time type safety and null-safety (`kotlinx.serialization` + JDBC).
  - **True Multi-Core Concurrency Without a GIL**: Ktor Netty + Kotlin Coroutines + HikariCP handle concurrent long-pollers, timer firing loops, and lease reapers predictably across CPU cores without Python's Global Interpreter Lock.
  - **Mature PostgreSQL Ecosystem**: `postgresql` JDBC driver, HikariCP, Flyway migrations, Micrometer/Prometheus, and the official GCP `postgres-socket-factory` work cleanly out of the box on Cloud Run.
- **Why Python for the SDK, Reference Workloads, Chaos & Benchmarks (`sdk/`, `demos/`, `tests/`)**:
  - **Ergonomic Workflow Authoring & AI Ecosystem**: Python is the lingua franca for AI/multi-agent systems (A2A) and backend scripting; writing `@workflow.defn` as plain `async def` code makes adoption immediate.
  - **Clean Coroutine Replay Engine**: Python's `asyncio` event loop lets us step workflow micro-tasks deterministically in ~240 LOC without JVM bytecode weaving or custom compilers.
  - **Rapid Chaos & Benchmark Tooling**: Managing multi-process `SIGKILL` orchestration (`subprocess.Popen`), HTTP assertions (`httpx` + `pytest-asyncio`), and latency percentile reporting is concise and readable in Python.

---

## 🎯 (Why This Project Exists)

| Summary | How Chronos Proves It in Real Running Code |
| :--- | :--- |
| 🔁 **Deterministic Event-History Replay** | Custom Python coroutine replay engine rebuilds local state from Postgres `history_events` and raises `NonDeterminismError` on code divergence ([replay.py](sdk/python/chronos_sdk/replay.py)). |
| ⚖️ **At-Least-Once Delivery → Exactly-Once Effect** | Lease expiration + `409 LEASE_LOST` zombie-worker fencing paired with deterministic `idempotency_key` (`UNIQUE` constraints in double-entry Postgres ledger & A2A checkpoints). |
| 🧩 **Consistent Sharding & Lock-Free Competing Consumers** | 64-shard consistent hash router (`ShardRouter`) + atomic `FOR UPDATE SKIP LOCKED` task queues + single-row OCC locking. |
| 💸 **Distributed Sagas with Durable LIFO Rollbacks** | Money-Transfer Saga (`debit → durable timer → credit → finalize`) automatically executes crash-proof LIFO compensations on downstream failure ([workflows.py](demos/ledger_saga/workflows.py)). |
| 🤖 **Real Over-the-Wire A2A Multi-Agent Orchestration** | Separate remote HTTP A2A agent services exposing `GET /.well-known/agent.json` (`AgentCard`) and JSON-RPC 2.0 `tasks/send`, orchestrated durably via `asyncio.gather()` fan-out with heartbeats & retries ([demos/a2a_runner/](demos/a2a_runner/agent_server.py)). |
| 💣 **Proven Under Chaos + Measured Benchmarks** | Live `SIGKILL` chaos suite (killing workers, remote `research-agent` HTTP server, & Kotlin JVM with `$4,000.00` exact conservation across 12 concurrent runs) + verified local benchmarks (**6.19 WPS**, **1.15s** cold JVM crash recovery). |
| ☁️ **Zero-Click Production IaC** | One-command GCP deployment (6 Cloud Run v2 services including 3 standalone Remote A2A Agents, Cloud SQL Postgres 16 w/ 7-day PITR, Cloud Function 2nd Gen, Cloud Scheduler, Secret Manager, Cloud Build). |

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
        AW["🤖 chronos-a2a-worker<br/>(a2a-runner-queue Orchestrator)"]
    end

    subgraph RemoteAgents["🌐 Independent Remote A2A Protocol Agents (Cloud Run v2)"]
        A1["🔬 chronos-a2a-research-agent<br/>/.well-known/agent.json + JSON-RPC 2.0"]
        A2["🛡️ chronos-a2a-risk-agent<br/>/.well-known/agent.json + JSON-RPC 2.0"]
        A3["✅ chronos-a2a-reviewer-agent<br/>/.well-known/agent.json + JSON-RPC 2.0"]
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
    AW -->|"GET /.well-known/agent.json<br/>POST / (JSON-RPC tasks/send)"| A1
    AW -->|"GET /.well-known/agent.json<br/>POST / (JSON-RPC tasks/send)"| A2
    AW -->|"POST / (JSON-RPC tasks/send)"| A3
    FN -->|"OIDC + X-API-Key"| API
```

### ✨ Core Capabilities
- **⚙️ Kotlin Durable Workflow Server (`server/`)**: Append-only event histories in PostgreSQL with optimistic concurrency control (`next_event_id` + row locking), deterministic sharding (`ShardRouter`, 64 shards), `FOR UPDATE SKIP LOCKED` task queues, durable timers, exponential backoff retries, lease timeouts with `409 LEASE_LOST` zombie-worker fencing, and Prometheus `/metrics`.
- **🐍 Python SDK (`sdk/python/`)**: Clean decorators (`@workflow.defn`, `@workflow.run`, `@workflow.signal`, `@activity.defn`), deterministic replay engine with `NonDeterminismError` detection, `asyncio.gather()` parallel fan-out, deterministic `workflow.now()` and `workflow.uuid4()`, reusable LIFO `Saga` rollback helper, and auto-retrying `ChronosClient` + `Worker` with native GCP OIDC support.
- **🌐 Interactive Accessible Web UI (`server/src/main/resources/static/`)**: Served at `/` for inspecting workflow runs & event timelines, creating ledger accounts, picking accounts from live-synced dropdowns, triggering Money-Transfer Sagas (with 90s live event-count progress & one-click Saga rollback toggle), and launching remote A2A multi-agent pipelines. Behind `./scripts/open_gcp_ui.sh`, the local IAM proxy auto-authenticates every call with zero API-key copy-pasting.
- **💸 Demo Workload 1 — Ledger Money-Transfer Saga (`demos/ledger_saga/`)**: Multi-step double-entry transfer (`initiate` → `debit` → durable settlement timer → `credit` → `finalize`) with fast-fail pre-init validation (`REJECTED`), LIFO compensations (`reverse_credit` → `refund_debit`), and `UNIQUE(idempotency_key)` guaranteeing exact balance conservation.
- **🤖 Demo Workload 2 — Over-the-Wire A2A Durable Multi-Agent Runner (`demos/a2a_runner/`)**: Planner dynamically discovers 3 independent remote A2A HTTP agent services (`research-agent`, `risk-compliance-agent`, `reviewer-agent`) via `GET /.well-known/agent.json`, fans out parallel JSON-RPC 2.0 `tasks/send` calls with heartbeats & server-side task-ID idempotency, and checkpoints verified artifacts to Postgres.
- **💣 Chaos Tests (`tests/chaos/`)**: Randomly `SIGKILL`s live worker OS processes, hard-kills/restarts the remote `research-agent` A2A HTTP server, AND hard-kills/restarts the Kotlin JVM mid-flight, proving 100% completion and exact-once financial conservation.
- **📈 Benchmarks (`tests/benchmarks/`)**: Verified local run (macOS + PostgreSQL 16.16, 40 concurrent 2-activity workflows): **6.19 WPS**, **p50 = 6,299 ms**, **p99 = 6,449 ms** (full 40-workflow burst), and **cold JVM `SIGKILL` crash recovery = 1,146 ms** (`reports/benchmark_results.json`).
- **☁️ GCP Infrastructure (`infra/terraform/`, `infra/cloudbuild/`, `infra/cloud_function/`)**: Deploys **6 Cloud Run v2 services** (Server + Ledger Worker + A2A Orchestrator Worker + 3 standalone scale-to-zero Remote A2A Agent services with `512Mi` + `cpu_idle = true`), Cloud SQL PostgreSQL 16 (w/ 7-day PITR), Cloud Function (2nd Gen) Reconciler + Cloud Scheduler, Artifact Registry, and Secret Manager — 100% driven by `.env`.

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

## ⏱️ 15-Minute Local-to-Cloud Verification Path

Someone cloning this repo can run a complete durable workflow locally **and** deploy the full 6-service GCP stack in ~15 minutes:

| Window | Step | Command | Expected Outcome |
| :--- | :--- | :--- | :--- |
| **Min 0–2** | Configure `.env` & start PostgreSQL 16 | `cp .env.example .env && brew services start postgresql@16` | Postgres 16 reachable on `127.0.0.1:5432`. |
| **Min 2–4** | Run a complete local workflow end-to-end | `./scripts/run_and_deploy.sh --local-only` | Boots Kotlin server + 3 remote A2A agents + workers; completes both Ledger Saga (`Alice=$150, Bob=$250`) and A2A pipeline. |
| **Min 4–6** | Run all 7 test stages (incl. `SIGKILL` chaos & benchmarks) | `./scripts/test_all.sh` | All 7 stages green; writes `reports/benchmark_results.json`. |
| **Min 6–13** | Deploy everything to GCP (`gcloud` + Cloud Build + Terraform) | `gcloud auth login && gcloud auth application-default login && ./scripts/deploy_all.sh` | Provisions Cloud SQL Postgres 16 + 6 Cloud Run services + Cloud Function + Secret Manager. |
| **Min 13–15** | Verify live GCP demo & open Interactive Chrome UI | `./scripts/demo_gcp_live.sh && ./scripts/open_gcp_ui.sh --skip-deploy` | Verifies happy-path + Saga rollback + remote A2A AgentCard + opens auto-authenticated Chrome UI. |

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
This loads `.env`, enables all required GCP APIs (including `sqladmin.googleapis.com` for Cloud SQL PostgreSQL, Cloud Run, Cloud Build, Cloud Functions, Artifact Registry, and Secret Manager), builds and pushes all **4 container images** (`chronos-server`, `chronos-ledger-worker`, `chronos-a2a-worker`, `chronos-a2a-agent`) via **Cloud Build**, applies the **Terraform** stack (all 6 Cloud Run services + Cloud SQL + Cloud Function), and runs a post-deploy `/readyz` smoke check.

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

### 2. Where Are the A2A Agents Deployed on GCP? 🗺️
Each remote A2A agent runs as its **own independent Cloud Run v2 HTTP service** (speaking real over-the-wire A2A: `GET /.well-known/agent.json` for discovery + `POST /` JSON-RPC 2.0 `tasks/send` and `tasks/get`), cleanly separated from the orchestrator worker:
- **Orchestrator Worker**: `chronos-a2a-worker` polls `a2a-runner-queue` on `chronos-workflow-server` and calls the remote agents over HTTPS with GCP OIDC IAM tokens.
- **Standalone Remote A2A Agent Services** (`demos/a2a_runner/agent_server.py`, `Dockerfile.agent`):
  1. `chronos-a2a-research-agent` (`AGENT_NAME=research-agent`)
  2. `chronos-a2a-risk-agent` (`AGENT_NAME=risk-compliance-agent`)
  3. `chronos-a2a-reviewer-agent` (`AGENT_NAME=reviewer-agent`)
- **Database Table**: Orchestrator checkpoints deduplicated remote A2A artifacts in `a2a_tasks` in Cloud SQL Postgres (`V3__a2a_agent_tasks.sql`), while each remote agent enforces server-side idempotency on A2A `task.id`.

In GCP Console → **Cloud Run**, all **6 services** run side-by-side:
1. `chronos-workflow-server` (Kotlin durable workflow engine + Web UI)
2. `chronos-ledger-worker` (Python Ledger Money-Transfer Saga worker)
3. `chronos-a2a-worker` (Python A2A Durable Orchestrator worker)
4. `chronos-a2a-research-agent` (Remote A2A Protocol HTTP agent)
5. `chronos-a2a-risk-agent` (Remote A2A Protocol HTTP agent)
6. `chronos-a2a-reviewer-agent` (Remote A2A Protocol HTTP agent)

### 3. What Does the A2A Workflow Actually Do Over the Wire? 🔄
Inside `demos/a2a_runner/workflows.py`, `activities.py`, `a2a_client.py`, and `agent_server.py`:
1. **`planner-agent` (Dynamic Discovery)**: Fetches `GET /.well-known/agent.json` from each remote agent service (`research-agent`, `risk-compliance-agent`, `reviewer-agent`), reads their advertised `AgentCard` skills, and records a durable execution plan.
2. **Parallel Fan-Out (`asyncio.gather` + JSON-RPC 2.0)**: Sends concurrent `POST /` (`method: "tasks/send"`, `id: idempotency_key`, `sessionId: workflow_id`) requests to the separate **`chronos-a2a-research-agent`** and **`chronos-a2a-risk-agent`** services with liveness heartbeats and automatic exponential retries on HTTP 503 / network drops.
3. **Remote Review (`tasks/send`)**: Sends all specialist A2A artifacts over JSON-RPC 2.0 to **`chronos-a2a-reviewer-agent`** to synthesize and sign the final approval.

If `chronos-a2a-worker` **or** a remote A2A agent service (`chronos-a2a-research-agent`) is `SIGKILL`ed mid-task, Chronos replays the event history, retries the JSON-RPC call using the same A2A `task.id`, and resumes without duplicating completed work.

### 4. Inspect Live Remote Agent Cards & A2A Checkpoints on GCP 👀
```bash
cd /Users/tanmayupadhyay/Downloads/ledger && source scripts/load_env.sh
ID_TOKEN=$(gcloud auth print-identity-token)
SERVER_URL=$(cd infra/terraform && terraform output -raw chronos_server_url)
RESEARCH_URL=$(cd infra/terraform && terraform output -raw a2a_research_agent_url)

# 1) Inspect a live remote A2A Agent Card (/.well-known/agent.json)
curl -sS "$RESEARCH_URL/.well-known/agent.json" -H "Authorization: Bearer $ID_TOKEN" | python3 -m json.tool

# 2) Inspect durable A2A task checkpoints in Cloud SQL
curl -sS "$SERVER_URL/api/v1/a2a/tasks" \
  -H "Authorization: Bearer $ID_TOKEN" \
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
1. **Zero copy-paste required**: The local proxy (`scripts/gcp_ui_proxy.py`) automatically injects both your GCP IAM OIDC token and your Secret Manager `X-API-Key` server-side on `127.0.0.1` (without ever exposing the real key to browser JS). The UI opens already connected!
2. Open the **Double-Entry Ledger** tab to create accounts, pick them from the live dropdowns, and launch a Money-Transfer Saga (or toggle *"Simulate Credit Failure"* to watch automatic LIFO Saga compensation live).
3. Open the **A2A Multi-Agent Tasks** tab to launch over-the-wire JSON-RPC 2.0 multi-agent pipelines across your 3 separate Cloud Run agent services.
4. Press **`Ctrl+C`** in the terminal when finished to stop the local proxy.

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

## 🗺️ Roadmap (Separated by Layer)

Keeping engine guarantees decoupled from cloud deployment and UI tooling:

### ⚙️ Track A — Core Engine & Replay SDK
- [x] Append-only PostgreSQL event history with OCC (`next_event_id`) & 64-shard consistent routing
- [x] `FOR UPDATE SKIP LOCKED` task queues, durable timers, exponential backoff retries & `409 LEASE_LOST` zombie fencing
- [x] Python deterministic replay SDK (`NonDeterminismError`, `asyncio.gather()`, LIFO `Saga`, `workflow.now()`/`uuid4()`)
- [x] Over-the-wire A2A protocol (`GET /.well-known/agent.json` + JSON-RPC 2.0 `tasks/send` & `tasks/get`)
- [ ] **Sticky workflow caches** on workers (incremental event deltas instead of full `O(E)` replay per turn)
- [ ] **Continue-As-New** & **workflow versioning gates** (`workflow.patched("v2")`) for infinite/long-lived workflows
- [ ] **PostgreSQL `LISTEN/NOTIFY`** dispatch wakeups & optional **gRPC** transport alongside HTTP/JSON
- [ ] **Horizontal shard partitioning** across multiple Postgres primaries using existing `shard_id`

### ☁️ Track B — Infrastructure, Security & Reliability
- [x] Terraform stack (Cloud SQL Postgres 16 w/ 7-day PITR, 6 Cloud Run v2 services, Cloud Function 2nd Gen, Cloud Scheduler, Secret Manager)
- [x] Cloud Build 4-image pipeline + automated IAM OIDC auth + one-command teardown (`teardown_gcp.sh`)
- [ ] **Private VPC / Serverless VPC Access** (disable Cloud SQL public IPv4 entirely)
- [ ] **OpenTelemetry distributed tracing** (`workflow_id` / `run_id` trace propagation across server, workers & remote A2A agents)
- [ ] **Remote GCS Terraform state backend** + GitHub Actions CI matrix running Stages 1–7 on every PR

### 🌐 Track C — Developer Experience & Web Inspector UI
- [x] Zero-copy-paste auto-authenticated local IAM proxy (`open_gcp_ui.sh` + `gcp_ui_proxy.py`)
- [x] Interactive Ledger Saga forms (live account dropdowns, 90s progress polling, one-click Saga failure rollback) & A2A launcher
- [ ] **Workflow search & filtering** by `workflow_type`, `shard_id`, time range, and custom search attributes
- [ ] **Live replay debugger & cancel/signal controls** directly from the Event History Timeline view
- [ ] **TypeScript / Go SDKs** speaking the same `/api/v1/workers/*` contract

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
- ⚖️ **[TRADEOFFS.md](TRADEOFFS.md)** — Architectural trade-offs (event sourcing, Postgres vs Cassandra, deterministic replay, idempotency, sharding, and split-brain prevention).
- 🧪 **[HOW_TO_TEST.md](HOW_TO_TEST.md)** — Complete catalog of every test across all 7 stages, expected success criteria, failure diagnostics, and remediation steps.
