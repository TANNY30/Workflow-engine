# 🧪🛡️ How to Test — Chronos Durable Workflow Engine

> **Zero-guesswork verification runbook.** Every single test across Kotlin, Python, Chaos Engineering, Benchmarks, and Terraform carries an explicit contract: **what it tests**, **✅ success state**, **❌ failed case**, **🩺 root cause**, and **🛠️ exact remedy**.

---

## 🚀 Unified Test Commands

Run **all 7 stages** in one command:
```bash
./scripts/test_all.sh
# or:
make test-all
```

Run an **individual stage** selectively:
```bash
./scripts/test_all.sh --only server      # ⚙️  Stage 1: Kotlin Server unit + Postgres integration + fatJar
./scripts/test_all.sh --only sdk         # 🐍  Stage 2: Python SDK & deterministic replay unit tests
./scripts/test_all.sh --only security    # 🛡️  Stage 3: Auth, X-API-Key proxy, Web UI, Metrics & Cloud Function
./scripts/test_all.sh --only demos       # 💸  Stage 4: Ledger Money-Transfer Saga & A2A Multi-Agent E2E
./scripts/test_all.sh --only chaos       # 💣  Stage 5: Random Worker & Server SIGKILL Chaos Durability
./scripts/test_all.sh --only benchmarks  # 📈  Stage 6: WPS, p50/p95/p99 Latency & Crash Recovery Time
./scripts/test_all.sh --only terraform   # 🏗️  Stage 7: Terraform fmt & validate checks
```

### 📋 Prerequisites
1. Copy `.env.example` to `.env` and set your local Postgres, API key, and GCP values.
2. Ensure PostgreSQL 16 is running locally:
   ```bash
   brew services start postgresql@16
   # OR via Docker:
   docker compose up -d postgres
   ```
3. Ensure Java 17 (`JAVA_HOME`), `gradle`, `python3`, and `terraform` are available (automatically added to `PATH` by `scripts/load_env.sh`).

---

## 🧾 Complete Test Catalog (Contracts, Failure Signals & Remedies)

### ⚙️ Stage 1: Kotlin Server Unit & PostgreSQL Integration Tests
**File**: [`server/src/test/kotlin/com/chronos/ChronosEngineTests.kt`](server/src/test/kotlin/com/chronos/ChronosEngineTests.kt)

| Test Name | 🔍 What It Does | ✅ Success State | ❌ Failed Case | 🩺 What Failure Indicates | 🛠️ How to Remedy |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `shard router is deterministic and evenly distributed` | Hashes same `(namespace, workflowId)` 100x and 1,000 unique IDs across 64 shards. | Same ID maps to identical shard in `[0, 64)`; ≥50/64 shards populated. | Shard varies across calls, negative/out-of-bounds shard, or skewed hash. | Broken SHA-256 byte-to-int conversion or non-deterministic `hashCode`. | Inspect `ShardRouter.kt` (`abs(intVal.toLong() % numShards)`). |
| `retry calculator respects exponential backoff cap and non-retryable errors` | Tests `shouldRetry` and `nextBackoffMs` across attempts, cap, and non-retryable list. | Retries attempts `< maxAttempts`, blocks non-retryable errors, caps delay at `maxIntervalMs`. | Retries non-retryable error, exceeds `maxAttempts`, or uncapped backoff. | Off-by-one attempt check or missing `min(raw, maxIntervalMs)`. | Fix bounds in `RetryCalculator.kt`. |
| `workflow lifecycle persists event history across activity and durable timer` | Drives Start → Activity → 50ms Durable Timer → Complete directly against Postgres. | Status becomes `COMPLETED`; event IDs are strictly `1..N` with all lifecycle events recorded. | Stuck `RUNNING`, missing events, or timer never fires. | Broken Flyway migration, SQL rollback, or missing `ensureWorkflowTaskScheduled`. | Verify Postgres is up; inspect `HistoryService.kt` and `TimerProcessor.kt`. |
| `expired activity lease is reaped and fenced against zombie workers` | Leases activity to `worker-dead` (250ms timeout), reaps expired lease, re-assigns attempt 2 to `worker-healthy`, tests late completion from `worker-dead`. | `worker-healthy` gets `attempt == 2`; zombie `worker-dead` gets `409 LEASE_LOST`. | Task stays `LEASED` forever or zombie overwrites state. | Broken lease reaper query (`lease_expires_at <= NOW()`) or missing `workerId` fencing. | Inspect `TimerProcessor.reapSingleExpiredLease()` and `HistoryService.respondActivityTaskCompleted()`. |
| `ledger postEntry is strictly idempotent under duplicate delivery` | Posts the exact same `DEBIT` idempotency key twice for `$25.00`. | First call `alreadyExisted=false` (balance 7500); second call `alreadyExisted=true` (balance still 7500). | Balance drops to 5000 (double debit) or unhandled SQL error. | Missing pre-check / `UNIQUE(idempotency_key)` deduplication. | Inspect `V2__ledger_double_entry.sql` and `LedgerService.postEntry()`. |

---

### 🐍 Stage 2: Python SDK & Deterministic Replay Unit Tests
**File**: [`sdk/python/tests/test_replay_and_sdk.py`](sdk/python/tests/test_replay_and_sdk.py)

| Test Name | 🔍 What It Does | ✅ Success State | ❌ Failed Case | 🩺 What Failure Indicates | 🛠️ How to Remedy |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `test_deterministic_replay_reconstructs_state_without_reexecuting_past_steps` | Replays a 3-step workflow across 3 incremental history snapshots. | Replays past completed steps without re-scheduling them; `now()` and `uuid4()` stay identical across replays. | Re-emits completed activity or drifts logical time/UUIDs. | Cursor mismatch or premature clock advancement in `_WorkflowReplayContext`. | Check `sdk/python/chronos_sdk/replay.py` cursor & logical clock advancement. |
| `test_nondeterminism_error_detected_when_code_diverges_from_history` | Replays history containing `unexpected_activity` against `SampleOrderWorkflow`. | Raises `NonDeterminismError` citing the mismatched activity. | Replay silently continues or ignores mismatch. | Missing history-vs-command validation. | Check `execute_activity()` & `sleep()` guards in `replay.py`. |
| `test_parallel_fan_out_gather_schedules_both_activities_and_replays_cleanly` | Replays `asyncio.gather()` scheduling 2 parallel activities across 0/1/2 completions. | Emits both commands together; suspends when 1/2 done; completes when 2/2 done. | Only 1 activity scheduled, deadlock, or premature completion. | Deterministic micro-task pump stopped before draining sibling tasks. | Inspect `while getattr(loop, "_ready"):` loop in `replay.py`. |
| `test_saga_executes_compensations_in_strict_lifo_order` | Fails step 3 after steps 1 & 2 succeed; replays Saga rollback. | Schedules `comp_reverse_credit` first, then `comp_refund_debit`, then finishes `COMPENSATED`. | FIFO rollback, skipped compensation, or unhandled exception. | Broken LIFO ordering or `ActivityError` propagation. | Inspect `sdk/python/chronos_sdk/saga.py`. |

---

### 🛡️ Stage 3: API Security, Validation, Web UI, Metrics & Cloud Function Tests
**File**: [`tests/test_api_and_security.py`](tests/test_api_and_security.py)

| Test Name | 🔍 What It Does | ✅ Success State | ❌ Failed Case | 🩺 What Failure Indicates | 🛠️ How to Remedy |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `test_api_rejects_unauthenticated_and_invalid_key_requests` | Calls `/api/v1/workflows` & `/api/v1/ledger/accounts` with missing, invalid, valid Bearer, and Cloud Run proxy (`Authorization` + `X-API-Key`) headers. | `401 UNAUTHORIZED` for missing/bad keys; `200` for valid key & `X-API-Key` precedence. | `200` without auth, `401` behind Cloud Run proxy, or `500`. | `ApiKeyAuthPlugin` bypassed or wrong header precedence. | Inspect `AuthPlugin.kt` (`X-API-Key` checked before `Authorization`) and `Routes.kt`. |
| `test_input_validation_rejects_negative_amounts_and_blank_identifiers` | Submits blank `workflowId` and negative `initialBalanceCents`. | Both return `400 INVALID_ARGUMENT` with JSON `ApiError`. | Accepted (`201`) or server crash (`500`). | Missing input guards or broken Ktor `StatusPages`. | Check `HistoryService.kt`, `LedgerService.kt`, `Application.kt`. |
| `test_web_inspector_ui_health_and_prometheus_metrics_endpoints` | Requests `/`, `/app.js`, `/healthz`, `/readyz`, `/metrics`. | `/` serves accessible HTML with interactive forms (live account dropdowns, transfer & A2A forms); `/app.js` uses `X-API-Key` (proxy-compatible); `/readyz` DB up; `/metrics` Prometheus format. | `404` UI, missing interactive forms, `503` readyz, or empty metrics. | Static resources missing from build or Micrometer misconfigured. | Rebuild server jar and verify `staticResources()` in `Routes.kt`. |
| `test_cloud_function_ledger_reconciler_against_live_server` | Calls `infra/cloud_function/main.py:reconcile_ledger()` against live server. | Returns `200` JSON with `server_ready=True`, `invariant_ok=True`, zero negative accounts. | Returns `500` or detects negative balances. | Broken auth headers in Cloud Function or ledger constraint violation. | Check `infra/cloud_function/main.py` and `V2__ledger_double_entry.sql`. |

---

### 💸 Stage 4: Demo Workloads E2E Tests
**File**: [`tests/test_demos_e2e.py`](tests/test_demos_e2e.py)

| Test Name | 🔍 What It Does | ✅ Success State | ❌ Failed Case | 🩺 What Failure Indicates | 🛠️ How to Remedy |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `test_ledger_money_transfer_saga_happy_path_and_durable_timer` | Runs full `$45` transfer with 0.25s settlement timer & 1 simulated transient failure. | Retries transient failure, settles after timer, Alice=`$155`, Bob=`$145`, exact 2 entries. | Wrong balance, duplicate entries, or failure on transient error. | Retry policy, timer processor, or idempotency bug. | Check `demos/ledger_saga/workflows.py` and `TimerProcessor.kt`. |
| `test_ledger_money_transfer_saga_compensates_on_destination_rejection` | Forces non-retryable credit rejection after debit succeeds. | Executes LIFO refund compensation; Alice returns to `$200`, Bob stays `$100`, status `COMPENSATED`. | Alice missing `$60` or workflow ends `FAILED`. | Non-retryable error classification or Saga rollback broken. | Check `demos/ledger_saga/activities.py` and `saga.py`. |
| `test_ledger_saga_rejects_missing_account_cleanly_without_404_transfer_error` | Starts a `MoneyTransferSagaWorkflow` referencing a non-existent `to_account_id`. | Fails fast with non-retryable `InvalidTransferError` and finishes cleanly as `REJECTED` (zero retries, no `404 TRANSFER_NOT_FOUND`). | Retries 6x or crashes `FAILED` with `404 TRANSFER_NOT_FOUND`. | Missing `transfer_initiated` guard or non-retryable error mapping. | Inspect `demos/ledger_saga/workflows.py` and `activities.py`. |
| `test_a2a_durable_multi_agent_runner_parallel_fanout_and_retry` | Spawns 3 independent remote A2A agent OS processes (`research-agent`, `risk-compliance-agent`, `reviewer-agent`), verifies `GET /.well-known/agent.json`, runs Planner → parallel JSON-RPC 2.0 `tasks/send` (with 1 simulated HTTP 503 retry) → cooldown → remote Reviewer. | All 3 AgentCards valid; completes `protocol="A2A/JSON-RPC-2.0"`, `approved=True`, and exactly 4 deduplicated `a2a_tasks` checkpoints. | Discovery error, RPC retry failure, duplicate checkpoints, or `gather()` stall. | Broken `agent_server.py`, `a2a_client.py`, fan-out replay, or A2A idempotency. | Check `demos/a2a_runner/agent_server.py`, `a2a_client.py`, `workflows.py`, and `A2AService.kt`. |

---

### 💣 Stage 5: Chaos Engineering Durability Suite
**File**: [`tests/chaos/test_chaos_durability.py`](tests/chaos/test_chaos_durability.py)

| Test Name | 🔍 What It Does | ✅ Success State | ❌ Failed Case | 🩺 What Failure Indicates | 🛠️ How to Remedy |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `test_chaos_random_worker_and_server_sigkills_guarantee_exactly_once_ledger_and_a2a` | Runs 8 concurrent Ledger Sagas (2 compensating) + 4 remote A2A runs across 4 worker OS processes + 3 separate remote A2A agent HTTP server processes + 1 Kotlin JVM server; randomly `SIGKILL`s workers, `SIGKILL`s + restarts the remote `research-agent` HTTP server, AND hard-kills/restarts the Kotlin server mid-flight. | All 12 workflows finish (`COMPLETED`/`COMPENSATED`), total money across all 4 accounts is conserved to the exact cent (`$4,000.00`), per-account balances match analytical expected values, and all A2A runs finish `A2A/JSON-RPC-2.0` with exactly 4 deduplicated checkpoints. | Any lost/timed-out workflow, balance drift, or duplicate side effects. | Broken lease reaping, non-idempotent activity mutation, broken remote A2A RPC retries, or insufficient client transport retries during server restart. | Inspect `TimerProcessor.kt`, `LedgerService.kt`, `demos/a2a_runner/a2a_client.py`, and `ChronosClient._request()`. |

---

### 📈 Stage 6: Performance Benchmark Suite
**File**: [`tests/benchmarks/test_benchmarks.py`](tests/benchmarks/test_benchmarks.py)

| Test Name | 🔍 What It Does | ✅ Success State | ❌ Failed Case | 🩺 What Failure Indicates | 🛠️ How to Remedy |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `test_benchmark_wps_p99_latency_and_crash_recovery_slo` | Executes 40 concurrent 2-activity workflows to measure WPS & p50/p95/p99 latency, then `SIGKILL`s + restarts server mid-workflow to measure cold recovery time. Writes `reports/benchmark_results.json`. | Throughput ≥ 3.0 WPS, p99 latency < 15s, server crash recovery < 15s. | Regressed throughput/latency or timeout after crash. | Postgres lock contention, missing `SKIP LOCKED` index, or HikariCP pool saturation. | Check `idx_task_queues_poll` in `V1`, tune `DB_MAX_POOL_SIZE` and worker concurrency in `.env`. |

---

### 🏗️ Stage 7: Terraform Infrastructure Validation
**Directory**: [`infra/terraform/`](infra/terraform/)
- Runs `terraform fmt -check -recursive`, `terraform init -backend=false`, and `terraform validate`.
- **✅ Success**: Zero formatting diffs and `Success! The configuration is valid.`
- **❌ Failure**: Syntax error, invalid provider attribute, or unformatted HCL.
- **🛠️ Remedy**: Run `cd infra/terraform && terraform fmt -recursive` and inspect the reported file/line.
