package com.chronos

import com.chronos.config.AppConfig
import com.chronos.db.DatabaseFactory
import com.chronos.engine.*
import com.chronos.ledger.LedgerService
import com.chronos.model.*
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put
import org.junit.jupiter.api.*
import org.junit.jupiter.api.Assertions.*
import java.util.UUID

/**
 * Unit tests for deterministic sharding and exponential retry backoff calculations.
 * Requires no database connection.
 */
class EngineCoreUnitTests {

    /**
     * TEST: ShardRouter deterministic sharding and distribution
     *
     * WHAT IT DOES:
     *   Hashes the same (namespace, workflowId) 100 times to verify determinism, and hashes
     *   1,000 distinct workflow IDs across 64 shards to verify even spread.
     *
     * EXPECTED / SUCCESS STATE:
     *   - Identical inputs always map to the exact same shard ID in [0, 64).
     *   - At least 50 of 64 shards receive keys out of 1,000 workflow IDs.
     *
     * FAILED CASE:
     *   - Same workflowId maps to different shards across calls, shard falls out of bounds,
     *     or hash distribution collapses onto a small subset of shards.
     *
     * WHAT FAILURE INDICATES:
     *   - Non-deterministic hashing (e.g., relying on memory address / hashCode) or broken modulo arithmetic
     *     (e.g., unhandled negative signed ints from SHA-256 bytes).
     *
     * HOW TO REMEDY:
     *   - Inspect `ShardRouter.shardFor()` in `server/src/main/kotlin/com/chronos/engine/ShardRouter.kt`
     *     and ensure `abs(intVal.toLong() % numShards)` is used with UTF-8 SHA-256 bytes.
     */
    @Test
    fun `shard router is deterministic and evenly distributed`() {
        val router = ShardRouter(64)
        val first = router.shardFor("default", "transfer-order-42")
        assertTrue(first in 0 until 64)
        repeat(100) {
            assertEquals(first, router.shardFor("default", "transfer-order-42"))
        }

        val uniqueShards = (1..1000).map { router.shardFor("default", "wf-$it") }.toSet()
        assertTrue(uniqueShards.size >= 50, "Expected wide shard distribution, got ${uniqueShards.size}/64")
    }

    /**
     * TEST: RetryCalculator exponential backoff, maxAttempts, and nonRetryableErrorTypes
     *
     * WHAT IT DOES:
     *   Evaluates `RetryCalculator.shouldRetry()` and `RetryCalculator.nextBackoffMs()` across
     *   multiple attempts, cap boundaries, and non-retryable error types.
     *
     * EXPECTED / SUCCESS STATE:
     *   - Attempts < maxAttempts return shouldRetry=true unless errorType matches nonRetryableErrorTypes.
     *   - Attempt >= maxAttempts returns shouldRetry=false.
     *   - Backoff grows exponentially (100ms -> 200ms -> 400ms) and caps at maxIntervalMs (500ms).
     *
     * FAILED CASE:
     *   - Retrying a non-retryable error (e.g. InsufficientFundsError), exceeding maxAttempts,
     *     or backoff exceeding maxIntervalMs.
     *
     * WHAT FAILURE INDICATES:
     *   - Off-by-one bug in attempt limit comparison or uncapped power calculation causing overflow/runaway delays.
     *
     * HOW TO REMEDY:
     *   - Check `RetryCalculator.kt` bounds (`attempt >= policy.maxAttempts`, `min(raw, maxIntervalMs)`).
     */
    @Test
    fun `retry calculator respects exponential backoff cap and non-retryable errors`() {
        val policy = RetryPolicy(
            initialIntervalMs = 100L,
            backoffCoefficient = 2.0,
            maxIntervalMs = 500L,
            maxAttempts = 4,
            nonRetryableErrorTypes = listOf("InsufficientFundsError")
        )

        assertTrue(RetryCalculator.shouldRetry(1, "TransientNetworkError", policy))
        assertTrue(RetryCalculator.shouldRetry(3, "TransientNetworkError", policy))
        assertFalse(RetryCalculator.shouldRetry(4, "TransientNetworkError", policy))
        assertFalse(RetryCalculator.shouldRetry(1, "InsufficientFundsError", policy))

        assertEquals(100L, RetryCalculator.nextBackoffMs(1, policy, jitterRatio = 0.0))
        assertEquals(200L, RetryCalculator.nextBackoffMs(2, policy, jitterRatio = 0.0))
        assertEquals(400L, RetryCalculator.nextBackoffMs(3, policy, jitterRatio = 0.0))
        assertEquals(500L, RetryCalculator.nextBackoffMs(4, policy, jitterRatio = 0.0))
    }
}

/**
 * PostgreSQL-backed integration tests for the Kotlin Durable Workflow Engine and Double-Entry Ledger.
 * Verifies Flyway migrations, OCC event history, SKIP LOCKED dispatch, durable timers,
 * lease timeout reaping, and exact-once ledger idempotency.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class PostgresEngineIntegrationTests {
    private lateinit var config: AppConfig
    private lateinit var db: DatabaseFactory
    private lateinit var historyService: HistoryService
    private lateinit var matchingService: MatchingService
    private lateinit var timerProcessor: TimerProcessor
    private lateinit var ledgerService: LedgerService

    @BeforeAll
    fun setup() {
        val env = System.getenv().toMutableMap()
        require(!env["CHRONOS_API_KEY"].isNullOrBlank()) {
            "CHRONOS_API_KEY must be set in environment (load .env via scripts/load_env.sh before running integration tests)."
        }
        require(!env["POSTGRES_PASSWORD"].isNullOrBlank()) {
            "POSTGRES_PASSWORD must be set in environment (load .env via scripts/load_env.sh before running integration tests)."
        }
        env.putIfAbsent("POSTGRES_HOST", "127.0.0.1")
        env.putIfAbsent("POSTGRES_PORT", "5432")
        env.putIfAbsent("POSTGRES_DB", "chronos")
        env.putIfAbsent("POSTGRES_USER", "chronos")
        config = AppConfig.fromEnv(env)
        db = DatabaseFactory(config)
        val metrics = SimpleMeterRegistry()
        historyService = HistoryService(db, ShardRouter(config.numShards), config, metrics)
        matchingService = MatchingService(db, historyService, config, metrics)
        timerProcessor = TimerProcessor(db, historyService, config, metrics)
        ledgerService = LedgerService(db)
    }

    @AfterAll
    fun teardown() {
        if (::db.isInitialized) db.close()
    }

    /**
     * TEST: Full Event-Sourced Workflow Lifecycle (Start -> Activity -> Durable Timer -> Complete)
     *
     * WHAT IT DOES:
     *   Starts a workflow, polls the workflow task, emits SCHEDULE_ACTIVITY_TASK, polls & completes
     *   the activity task, emits START_TIMER (50ms), fires due timers via TimerProcessor, and completes
     *   the workflow execution.
     *
     * EXPECTED / SUCCESS STATE:
     *   - Workflow transitions from RUNNING to COMPLETED with exact expected result JSON.
     *   - Append-only history contains strictly monotonic event IDs (1..N) including
     *     WORKFLOW_EXECUTION_STARTED, ACTIVITY_TASK_SCHEDULED, ACTIVITY_TASK_COMPLETED,
     *     TIMER_STARTED, TIMER_FIRED, and WORKFLOW_EXECUTION_COMPLETED.
     *
     * FAILED CASE:
     *   - Missing history events, duplicate workflow tasks, timer failing to fire, or workflow stuck RUNNING.
     *
     * WHAT FAILURE INDICATES:
     *   - Broken Flyway schema, SQL transaction rollback, or missing `ensureWorkflowTaskScheduled` call
     *     after activity/timer completion.
     *
     * HOW TO REMEDY:
     *   - Ensure PostgreSQL 16 is running and reachable via `.env` credentials; inspect
     *     `HistoryService.kt`, `MatchingService.kt`, and `TimerProcessor.kt` logs for SQL errors.
     */
    @Test
    fun `workflow lifecycle persists event history across activity and durable timer`() = runBlocking {
        val wfId = "it-lifecycle-${UUID.randomUUID()}"
        val queue = "it-queue-${UUID.randomUUID()}"

        val started = historyService.startWorkflow(
            "default",
            StartWorkflowRequest(
                workflowId = wfId,
                workflowType = "TestLifecycleWorkflow",
                taskQueue = queue,
                input = buildJsonObject { put("amount", 100) }
            )
        )
        assertEquals("RUNNING", started.status)

        // 1. Poll initial workflow task -> schedule activity
        val wt1 = matchingService.pollWorkflowTask("default", PollTaskRequest(queue, "worker-1", 1000)).task
        assertNotNull(wt1, "Expected initial workflow task")
        historyService.respondWorkflowTaskCompleted(
            "default",
            RespondWorkflowTaskCompletedRequest(
                taskId = wt1!!.taskId,
                workerId = "worker-1",
                commands = listOf(
                    WorkflowCommand(
                        commandType = "SCHEDULE_ACTIVITY_TASK",
                        activityId = "step-1",
                        activityType = "charge_card",
                        input = buildJsonObject { put("amount", 100) }
                    )
                )
            )
        )

        // 2. Poll activity task -> complete activity
        val at1 = matchingService.pollActivityTask("default", PollTaskRequest(queue, "worker-1", 1000)).task
        assertNotNull(at1, "Expected activity task")
        assertEquals("charge_card", at1!!.activityType)
        historyService.respondActivityTaskCompleted(
            "default",
            RespondActivityTaskCompletedRequest(
                taskId = at1.taskId,
                workerId = "worker-1",
                result = buildJsonObject { put("receipt", "rcpt-999") }
            )
        )

        // 3. Poll next workflow task -> start 50ms durable timer
        val wt2 = matchingService.pollWorkflowTask("default", PollTaskRequest(queue, "worker-1", 1000)).task
        assertNotNull(wt2, "Expected workflow task after activity completion")
        historyService.respondWorkflowTaskCompleted(
            "default",
            RespondWorkflowTaskCompletedRequest(
                taskId = wt2!!.taskId,
                workerId = "worker-1",
                commands = listOf(
                    WorkflowCommand(commandType = "START_TIMER", timerId = "settle-delay", durationMs = 50L)
                )
            )
        )

        Thread.sleep(90)
        val fired = timerProcessor.fireDueTimersBatch()
        assertTrue(fired >= 1, "Expected durable timer to fire")

        // 4. Poll final workflow task -> complete workflow
        val wt3 = matchingService.pollWorkflowTask("default", PollTaskRequest(queue, "worker-1", 1000)).task
        assertNotNull(wt3, "Expected workflow task after timer fired")
        historyService.respondWorkflowTaskCompleted(
            "default",
            RespondWorkflowTaskCompletedRequest(
                taskId = wt3!!.taskId,
                workerId = "worker-1",
                commands = listOf(
                    WorkflowCommand(
                        commandType = "COMPLETE_WORKFLOW_EXECUTION",
                        result = buildJsonObject { put("done", true) }
                    )
                )
            )
        )

        val finalWf = historyService.getWorkflow("default", wfId)
        assertEquals("COMPLETED", finalWf.status)
        val history = historyService.getHistory("default", wfId)
        val types = history.events.map { it.eventType }
        assertTrue(types.contains("WORKFLOW_EXECUTION_STARTED"))
        assertTrue(types.contains("ACTIVITY_TASK_COMPLETED"))
        assertTrue(types.contains("TIMER_FIRED"))
        assertTrue(types.contains("WORKFLOW_EXECUTION_COMPLETED"))
        assertEquals((1L..history.events.size.toLong()).toList(), history.events.map { it.eventId })
    }

    /**
     * TEST: Crashed Worker Lease Reaping & Retry Recovery
     *
     * WHAT IT DOES:
     *   Schedules an activity with a short 250ms startToCloseTimeoutMs, leases it to "worker-dead"
     *   without completing it (simulating a hard SIGKILL crash), waits past lease expiry, invokes
     *   `TimerProcessor.reapExpiredLeasesBatch()`, and verifies "worker-healthy" picks up attempt 2
     *   while "worker-dead" receives a 409 LEASE_LOST if it tries to complete late.
     *
     * EXPECTED / SUCCESS STATE:
     *   - Expired lease is reaped and re-queued as attempt=2.
     *   - "worker-healthy" claims attempt=2 and completes the activity.
     *   - Stale completion from "worker-dead" throws ChronosDomainException(httpStatus=409).
     *
     * FAILED CASE:
     *   - Task stays stuck in LEASED forever, attempt is not incremented, or stale worker overwrites state.
     *
     * WHAT FAILURE INDICATES:
     *   - Lease reaper query (`lease_expires_at <= NOW()`) is not reclaiming tasks or workerId fencing is broken.
     *
     * HOW TO REMEDY:
     *   - Check `TimerProcessor.reapSingleExpiredLease()` and `HistoryService.respondActivityTaskCompleted()`
     *     workerId/status fencing checks.
     */
    @Test
    fun `expired activity lease is reaped and fenced against zombie workers`() = runBlocking {
        val wfId = "it-lease-${UUID.randomUUID()}"
        val queue = "it-lease-q-${UUID.randomUUID()}"

        historyService.startWorkflow("default", StartWorkflowRequest(wfId, "LeaseTestWf", queue))
        val wt = matchingService.pollWorkflowTask("default", PollTaskRequest(queue, "w1", 1000)).task!!
        historyService.respondWorkflowTaskCompleted(
            "default",
            RespondWorkflowTaskCompletedRequest(
                taskId = wt.taskId,
                workerId = "w1",
                commands = listOf(
                    WorkflowCommand(
                        commandType = "SCHEDULE_ACTIVITY_TASK",
                        activityId = "a1",
                        activityType = "flaky_step",
                        startToCloseTimeoutMs = 250L,
                        retryPolicy = RetryPolicy(initialIntervalMs = 20L, maxAttempts = 3)
                    )
                )
            )
        )

        // Worker-dead claims task and vanishes
        val deadLease = matchingService.pollActivityTask("default", PollTaskRequest(queue, "worker-dead", 1000)).task!!
        assertEquals(1, deadLease.attempt)

        Thread.sleep(320)
        assertTrue(timerProcessor.reapExpiredLeasesBatch() >= 1)
        Thread.sleep(60)

        // Worker-healthy claims retry attempt 2
        val healthyLease = matchingService.pollActivityTask("default", PollTaskRequest(queue, "worker-healthy", 1000)).task
        assertNotNull(healthyLease, "Expected healthy worker to reclaim expired activity")
        assertEquals(2, healthyLease!!.attempt)

        // Zombie worker trying to complete must be fenced out with 409
        val ex = assertThrows<ChronosDomainException> {
            historyService.respondActivityTaskCompleted(
                "default",
                RespondActivityTaskCompletedRequest(deadLease.taskId, "worker-dead", JsonPrimitive("zombie"))
            )
        }
        assertEquals(409, ex.httpStatus)

        // Healthy worker succeeds
        historyService.respondActivityTaskCompleted(
            "default",
            RespondActivityTaskCompletedRequest(healthyLease.taskId, "worker-healthy", JsonPrimitive("ok"))
        )
    }

    /**
     * TEST: Double-Entry Ledger Idempotency & Balance Conservation Under Duplicate Activity Delivery
     *
     * WHAT IT DOES:
     *   Creates two accounts ($100.00 each), initiates a $25.00 transfer, and posts the exact same
     *   DEBIT idempotency key TWICE (simulating an at-least-once activity retry after network drop).
     *
     * EXPECTED / SUCCESS STATE:
     *   - First postEntry returns `alreadyExisted = false` and debits $25.00 (balance -> 7500 cents).
     *   - Second postEntry with the same idempotencyKey returns `alreadyExisted = true` and leaves
     *     balance at 7500 cents (NO double debit!).
     *
     * FAILED CASE:
     *   - Balance becomes 5000 cents (double debit) or an unhandled SQL unique-key exception crashes the call.
     *
     * WHAT FAILURE INDICATES:
     *   - Missing `idempotency_key` deduplication before balance update in `LedgerService.postEntry()`.
     *
     * HOW TO REMEDY:
     *   - Verify `V2__ledger_double_entry.sql` UNIQUE constraint on `ledger_entries(idempotency_key)` and
     *     pre-check in `LedgerService.postEntry()`.
     */
    @Test
    fun `ledger postEntry is strictly idempotent under duplicate delivery`() {
        val suffix = UUID.randomUUID().toString().take(8)
        val accA = "acc-a-$suffix"
        val accB = "acc-b-$suffix"
        val txId = "tx-$suffix"

        ledgerService.createOrGetAccount(CreateAccountRequest(accA, "Alice", "USD", 10_000L))
        ledgerService.createOrGetAccount(CreateAccountRequest(accB, "Bob", "USD", 10_000L))
        ledgerService.initiateTransfer(InitiateTransferRequest(txId, "wf-$suffix", accA, accB, 2_500L))

        val key = "idem-debit-$suffix"
        val first = ledgerService.postEntry(PostLedgerEntryRequest(txId, accA, "DEBIT", 2_500L, key, "Debit Alice"))
        assertFalse(first.alreadyExisted)
        assertEquals(7_500L, first.newBalanceCents)

        // Simulate duplicate retry with identical idempotencyKey
        val duplicate = ledgerService.postEntry(PostLedgerEntryRequest(txId, accA, "DEBIT", 2_500L, key, "Debit Alice"))
        assertTrue(duplicate.alreadyExisted)
        assertEquals(first.entryId, duplicate.entryId)
        assertEquals(7_500L, ledgerService.getAccount(accA).balanceCents)
    }
}
