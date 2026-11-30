# ⚖️🧠 Architectural Trade-Offs — Chronos Durable Workflow Engine

> **Systems Design Analysis**: Every distributed workflow engine (Temporal, Cadence, AWS Step Functions, Cloud Workflows) sits on a set of crisp CAP/latency/ergonomics trade-offs. This document explains *why* Chronos made each choice and *exactly how* each layer evolves at 100x–1,000x MAANG scale.

---

## 1. 📜 Event Sourcing (Append-Only History) vs. Mutable State Snapshots

| Dimension | 📜 Append-Only Event History (**Chosen**) | 📸 Mutable State Table / Checkpointing |
| :--- | :--- | :--- |
| **Crash Recovery** | Deterministic replay rebuilds arbitrary local variables, loops, `try/except` blocks, and Saga stacks without manual state serialization. | Developers must manually serialize/deserialize every variable and FSM state transition. |
| **Auditability** | Complete immutable timeline (`history_events`) for financial audits & time-travel debugging. | Overwrites previous state unless separate audit tables are maintained. |
| **Complexity / Cost** | Replay latency grows linearly with history length (`O(E)` events per workflow task). | Constant-time (`O(1)`) state load. |

🚀 **Scaling Evolution**: For ultra-long-running workflows (10,000+ iterations), introduce **Continue-As-New** (closing the current `run_id` and starting a fresh `run_id` with carried-over seed state) and **Sticky Workflow Caches** (keeping hot coroutines parked in worker RAM and sending incremental event deltas while falling back to full replay on cache miss/crash).

---

## 2. 🐘 PostgreSQL (`FOR UPDATE SKIP LOCKED`) vs. Cassandra / FoundationDB + Kafka

**Decision**: Single PostgreSQL 16 database (Cloud SQL on GCP) for event history, task queues, timers, and demo ledger tables.

- ✅ **Why It Wins Here**:
  - **Atomic Multi-Table ACID**: Appending a history event (`history_events`), advancing `workflow_executions.next_event_id`, and enqueuing the next task (`task_queues`) commit **in one atomic transaction**—eliminating dual-write anomalies between a database and Kafka.
  - **Zero Extra Moving Parts**: `SELECT ... FOR UPDATE SKIP LOCKED` provides rock-solid competing-consumer queues with visibility timeouts out of the box.
  - **Linearizable Reads**: Eliminates eventual-consistency stale-history bugs during replay.
- ⚠️ **Scaling Ceiling**:
  - Write throughput is bounded by a single Postgres primary (~5k–20k TPS depending on vCPU/IOPS) and autovacuum churn on hot `task_queues` rows.
- 🚀 **Horizontal Scaling Path**: Chronos already stamps every execution, event, task, and timer with a deterministic `shard_id = hash(namespace, workflow_id) % NUM_SHARDS`. Moving from 1 primary to 16+ shards (Citus, Vitess-style shard router, or Cloud Spanner/AlloyDB) requires **zero changes** to the replay protocol or Python SDK.

---

## 3. 🎯 At-Least-Once Delivery vs. Exactly-Once Execution

> 💡 **Distributed Systems Reality Check**: Over unreliable networks, true *exactly-once activity execution* is impossible—a worker can execute a bank debit and die via `SIGKILL` 1ms before reporting completion to the server.

```mermaid
sequenceDiagram
    participant W1 as 💀 Worker 1 (Crashes)
    participant S as ⚡ Chronos Server
    participant DB as 🐘 Ledger Postgres
    participant W2 as 🦸 Worker 2 (Recovery)

    S->>W1: Lease Activity (attempt=1, idempotencyKey=K)
    W1->>DB: POST DEBIT (key=K) ✅ Balance -$100
    Note over W1: 💥 SIGKILL before ACK!
    S->>S: ⏱️ Lease expires -> Requeue (attempt=2)
    S->>W2: Lease Activity (attempt=2, SAME idempotencyKey=K)
    W2->>DB: POST DEBIT (key=K) 🔁 UNIQUE hit -> returns existing entry (NO double debit!)
    W2->>S: Complete Activity ✅
```

- **Engine Guarantee**: **At-least-once task delivery** via lease expiration (`TimerProcessor`) + **fencing** (`worker_id` + `status = 'LEASED'` rejects zombie workers with HTTP `409 LEASE_LOST`).
- **End-to-End Exactly-Once Effect**: Deterministic `idempotency_key = "{workflow_id}:{run_id}:{scheduled_event_id}"` deduplicated atomically via `UNIQUE(idempotency_key)` inside the same SQL transaction as the balance mutation.
- **Outcome**: Proven by our `SIGKILL` chaos suite—zero lost workflows, zero double debits, exact balance conservation to the cent.

---

## 4. 🔁 Deterministic Replay & Non-Determinism Hazards

- **How It Works**: The Python SDK steps the workflow coroutine inside a deterministic single-threaded micro-task loop, validating each `execute_activity()` and `sleep()` against recorded `ACTIVITY_TASK_SCHEDULED` / `TIMER_STARTED` events.
- **Golden Rules**: Never call `time.time()`, `random.random()`, or raw network I/O directly inside `@workflow.run`; always use `workflow.now()`, `workflow.uuid4()`, `workflow.sleep()`, and `workflow.execute_activity()`.
- **Safety Trade-Off**: If a deployment reorders activities while older workflows are still in flight, Chronos halts with `NonDeterminismError` instead of silently corrupting financial state.
- 🚀 **Production Evolution**: Add workflow patching gates (`workflow.patched("v2-settlement")`) or worker Build-ID pinning so in-flight runs finish on their original code version.

---

## 5. 🌐 HTTP/JSON Long-Polling vs. gRPC Bidirectional Streaming

- **Decision**: HTTP/JSON REST over Ktor Netty with bounded long-polling (`pollTimeoutMs = 2000ms`).
- ✅ **Pros**: Works seamlessly through Cloud Run load balancers, corporate proxies, browsers (our Web Inspector UI hits the exact same endpoints), and `curl` with zero Protobuf codegen drift between Kotlin and Python.
- ⚠️ **Cons**: Slightly higher serialization overhead (~1–2ms/call) and a 40ms idle poll sleep interval.
- 🚀 **Evolution**: Add a gRPC transport alongside HTTP/JSON and PostgreSQL `LISTEN/NOTIFY` to wake long-pollers with sub-millisecond dispatch latency.

---

## 6. 📬 Pull-Based Task Queues vs. Push-Based Webhooks

- **Decision**: Pull-based workers polling named `task_queue`s (`ledger-saga-queue`, `a2a-runner-queue`).
- ✅ **Pros**:
  - **Natural Backpressure**: Traffic spikes of 100k workflows buffer safely in Postgres instead of DDoSing workers.
  - **Clean Tenant Isolation**: Ledger Sagas and A2A Multi-Agent pipelines scale independently on separate queues and Cloud Run services.
  - **Zero Inbound Ports Required**: Workers only make outbound HTTPS calls.
- ⚠️ **Cons**: Requires keeping `min_instance_count = 1` warm (or adding a queue-depth autoscaler).

---

## 7. 🛡️ Failure Recovery & Split-Brain Prevention

1. **💀 Worker `SIGKILL` / Freeze**: In-flight tasks hold `lease_expires_at`. Once expired, `TimerProcessor` re-enqueues `attempt + 1`. If a paused zombie worker wakes up later, its completion is rejected with `409 LEASE_LOST`.
2. **🤖 Remote A2A Agent `SIGKILL` / Network Drop**: Because specialist agents (`research-agent`, `risk-compliance-agent`, `reviewer-agent`) run as independent remote HTTP services speaking JSON-RPC 2.0 `tasks/send`, an agent process crash mid-RPC surfaces as a retryable `RemoteAgentRPCError`. Chronos retries with exponential backoff using the exact same A2A `params.id` (`idempotency_key`), and the remote agent deduplicates already-completed task IDs.
3. **💥 Server `SIGKILL` / Rollout**: Every state transition commits in Postgres before returning HTTP `200`. `ChronosClient` retries transient `ConnectError`/`502–504` automatically; start calls are idempotent via `uq_workflow_running`. Cold JVM recovery verified at **~1.15 seconds**.
4. **🔒 Multi-Server Concurrency Without ZooKeeper/etcd**: `SELECT ... FOR UPDATE SKIP LOCKED` (queues/timers) + `SELECT ... FOR UPDATE` on `workflow_executions` serialize concurrent Cloud Run server replicas cleanly inside PostgreSQL.

---

## 8. 🤖 Separate Over-the-Wire A2A Agent Services vs. In-Process Agent Functions

| Dimension | 🌐 Independent Remote A2A HTTP Services (**Chosen**) | 🧩 In-Process Python Functions |
| :--- | :--- | :--- |
| **Protocol Fidelity** | True A2A wire contract: `GET /.well-known/agent.json` (`AgentCard` discovery) + `POST /` JSON-RPC 2.0 (`tasks/send`, `tasks/get`). | Only shares naming; no network discovery or RPC boundary. |
| **Fault & Scaling Isolation** | `chronos-a2a-research-agent`, `chronos-a2a-risk-agent`, and `chronos-a2a-reviewer-agent` deploy, scale (`cpu_idle = true`, scale-to-zero, `512Mi`), and crash independently; verified by `SIGKILL`ing `research-agent` mid-flight. | A crash or dependency conflict in one agent kills the whole worker. |
| **Polyglot Extensibility** | Any external agent written in Go, Node, Rust, or Java can plug into `DurableMultiAgentWorkflow` simply by exposing `/.well-known/agent.json` + JSON-RPC 2.0. | Locked to Python inside a single worker image. |
| **Trade-Off / Cost** | Adds an HTTP + OIDC IAM hop per specialist step (~15–40ms on Cloud Run) and 3 extra Cloud Run service definitions in Terraform. | Zero network latency between steps. |

---

## 9. 🔐 Local IAM Reverse Proxy vs. Public Cloud Run Ingress (`allUsers`)

- **Decision**: Keep all 6 Cloud Run services **strictly IAM-private** (no `allUsers` invoker) and provide `scripts/gcp_ui_proxy.py` (launched via `./scripts/open_gcp_ui.sh`) bound exclusively to `127.0.0.1`.
- **Why**:
  - Zero public internet attack surface on Cloud Run endpoints.
  - The local proxy injects both `Authorization: Bearer <GCP_ID_TOKEN>` and the Secret Manager `X-API-Key` server-side—eliminating manual key copy-pasting while ensuring the real API key is **never** sent to Chrome or persisted in browser `sessionStorage`.
  - Uses `/readyz` for external proxy health checks because Google Cloud Run's Front End reserves `/healthz`.
