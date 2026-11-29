# Architectural Trade-Offs — Chronos Durable Workflow Engine

This document analyzes the core distributed-systems trade-offs made in designing **Chronos** (a mini Temporal) and explains how the architecture scales or evolves under higher MAANG-scale loads.

---

## 1. Event Sourcing (Append-Only History) vs. Mutable State Snapshots

| Dimension | Append-Only Event History (Chosen) | Mutable State Table / Checkpointing |
| :--- | :--- | :--- |
| **Crash Recovery** | Deterministic replay rebuilds arbitrary local variables, loops, `try/except` blocks, and Saga stacks without explicit state serialization. | Developers must manually serialize/deserialize every variable and FSM state transition. |
| **Auditability** | Complete immutable timeline (`history_events`) for financial audits and time-travel debugging. | Overwrites previous state unless separate audit tables are maintained. |
| **Cost / Drawback** | Replay latency grows linearly with history length (`O(E)` events per workflow task). | Constant-time (`O(1)`) state load. |

**Mitigation / Production Evolution**: For very long-running workflows (thousands of iterations), Temporal introduces **Continue-As-New** (closing the current `run_id` and starting a fresh `run_id` with carried-over seed state) and **Sticky Workflow Caches** (keeping the hot coroutine parked in worker RAM and sending only incremental event deltas while falling back to full replay on cache miss/crash).

---

## 2. PostgreSQL (`FOR UPDATE SKIP LOCKED`) vs. Cassandra / FoundationDB + Kafka

**Decision**: Single PostgreSQL 16 database (Cloud SQL on GCP) for event history, task queues, timers, and demo ledger tables.

- **Pros**:
  - **ACID Multi-Table Transactions**: Appending a history event (`history_events`), advancing the execution cursor (`workflow_executions.next_event_id`), and enqueuing the next task (`task_queues`) happen **atomically in one database transaction**. This eliminates dual-write anomalies between a database and an external message broker (like Kafka).
  - **Zero Extra Operational Dependencies**: `SELECT ... FOR UPDATE SKIP LOCKED` provides rock-solid competing-consumer queues with lease visibility timeouts out of the box.
  - **Strong Consistency**: Eliminates eventual-consistency race conditions during history replay.
- **Cons / Scaling Limits**:
  - Write throughput is bounded by a single Postgres primary (typically ~5k–20k TPS depending on instance size and disk IOPS) and vacuum overhead on hot `task_queues` rows.
- **Scaling Path**: Chronos already computes a deterministic `shard_id = hash(namespace, workflow_id) % NUM_SHARDS` on every execution, event, task, and timer. To scale beyond a single Postgres node, shards `[0..N)` can be partitioned across horizontal PostgreSQL clusters (e.g., Citus, Vitess-style router, or AlloyDB/Spanner) with zero changes to the replay protocol or SDK.

---

## 3. At-Least-Once Delivery vs. Exactly-Once Execution

Distributed systems over unreliable networks **cannot achieve true exactly-once activity execution** (a worker can execute a bank debit and die via `SIGKILL` one millisecond before reporting completion to the server).

- **Engine Guarantee**: Chronos guarantees **at-least-once task delivery** via lease expiration (`TimerProcessor` reaps expired leases and re-enqueues tasks) and **fencing** (`worker_id` + `status = 'LEASED'` checks reject zombie workers with HTTP `409 Conflict`).
- **End-to-End Exactly-Once Effect**: Every activity receives a deterministic `idempotency_key = "{workflow_id}:{run_id}:{scheduled_event_id}"`. Downstream stores (`ledger_entries.idempotency_key UNIQUE`, `a2a_tasks.idempotency_key UNIQUE`) deduplicate retries atomically inside the same transaction as the balance mutation.
- **Result**: From the caller's perspective—even across random worker and server `SIGKILL`s—every transfer mutates balances **exactly once**.

---

## 4. Deterministic Replay & Non-Determinism Hazards

- **How it Works**: The Python SDK pumps the workflow coroutine inside a deterministic single-threaded micro-task loop, matching each `execute_activity()` and `sleep()` call against the recorded `ACTIVITY_TASK_SCHEDULED` / `TIMER_STARTED` sequence.
- **Determinism Rules**: Workflow code must never read wall-clock time (`time.time()`), random numbers (`random.random()`), or perform direct I/O; instead it uses `workflow.now()`, `workflow.uuid4()`, `workflow.sleep()`, and `workflow.execute_activity()`.
- **Trade-Off**: Deploying a breaking code change (e.g., reordering activities) while older workflows are still running triggers `NonDeterminismError` instead of silently corrupting state.
- **Production Evolution**: Introduce workflow versioning gates (like Temporal's `workflow.patched("v2-settlement")`) or worker build-ID routing so in-flight runs finish on their original code version.

---

## 5. HTTP/JSON Long-Polling vs. gRPC Bidirectional Streaming

- **Decision**: HTTP/JSON REST API over Ktor Netty with bounded long-polling (`pollTimeoutMs = 2000ms`).
- **Pros**:
  - Works seamlessly across Cloud Run load balancers, corporate proxies, browsers (our Web Inspector UI hits the exact same endpoints), and `curl` debugging with zero Protobuf codegen drift between Kotlin and Python.
  - Stateless request/response retries make surviving a mid-flight server `SIGKILL` trivial (`ChronosClient` retries `ConnectError` / `502-504` automatically).
- **Cons**:
  - Slightly higher serialization overhead than Protobuf/gRPC (~1–2ms per call) and short polling delay (`40ms` DB check interval) under low load.
- **Evolution**: Add a gRPC transport layer alongside HTTP/JSON and PostgreSQL `LISTEN/NOTIFY` to wake long-pollers instantaneously without 40ms sleep cycles.

---

## 6. Pull-Based Workers vs. Push-Based Webhooks (Cloud Functions / HTTP Push)

- **Decision**: Pull-based workers polling named `task_queue`s.
- **Pros**:
  - **Natural Backpressure**: Workers only pull tasks when they have free concurrency slots; a spike of 100k workflows buffers cleanly in Postgres instead of DDoSing workers.
  - **Firewall-Friendly**: Workers only need outbound connectivity to the Chronos server.
  - **Task Queue Routing**: Ledger workflows and A2A multi-agent workflows stay cleanly isolated on dedicated task queues (`ledger-saga-queue` vs `a2a-runner-queue`).
- **Cons**:
  - Requires keeping at least 1 worker instance warm (`min_instance_count = 1` on Cloud Run) or adding an autoscaler watching queue depth.

---

## 7. Failure Recovery & Split-Brain Prevention

1. **Worker Crash (`SIGKILL`)**: In-flight workflow or activity task holds a lease (`lease_expires_at`). Once expired, `TimerProcessor` re-enqueues the task (`attempt + 1`). If the old worker was merely paused (GC pause / network partition) and wakes up later, its completion call is rejected with `409 LEASE_LOST` because `worker_id` no longer matches.
2. **Server Crash (`SIGKILL`)**: All state transitions are committed in PostgreSQL before returning HTTP 200. In-flight HTTP requests fail and are safely retried by `ChronosClient` (start workflow is idempotent via `uq_workflow_running`; completions are fenced by `task_id` + `status`). When a new Kotlin server starts (or another Cloud Run instance handles the next request), `TimerProcessor` immediately resumes firing due timers and reaping expired leases.
3. **Concurrent Multi-Server Safety**: Every server instance uses `SELECT ... FOR UPDATE SKIP LOCKED` for task dispatch and timer firing, and locks `workflow_executions FOR UPDATE` before appending events, eliminating split-brain races without requiring ZooKeeper or etcd.
