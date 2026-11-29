package com.chronos.engine

import com.chronos.config.AppConfig
import com.chronos.db.DatabaseFactory
import com.chronos.model.RetryPolicy
import io.micrometer.core.instrument.MeterRegistry
import kotlinx.coroutines.*
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put
import org.slf4j.LoggerFactory
import java.time.Instant
import java.util.UUID

/**
 * Background processors that guarantee durability across worker & server crashes:
 * 1. Fires due durable timers (`timers` table -> TIMER_FIRED event -> schedules workflow task).
 * 2. Reaps expired task leases (dead/killed workers lose leases -> task is retried or timed out).
 * 3. Enforces workflow execution timeouts.
 */
class TimerProcessor(
    private val db: DatabaseFactory,
    private val historyService: HistoryService,
    private val config: AppConfig,
    private val metrics: MeterRegistry
) {
    private val logger = LoggerFactory.getLogger(TimerProcessor::class.java)
    private val json = Json { ignoreUnknownKeys = true }
    private var scope: CoroutineScope? = null

    fun start() {
        val cs = CoroutineScope(SupervisorJob() + Dispatchers.IO)
        scope = cs

        cs.launch {
            while (isActive) {
                runCatching { fireDueTimersBatch() }
                    .onFailure { logger.error("Error firing timers", it) }
                delay(config.timerPollIntervalMs)
            }
        }

        cs.launch {
            while (isActive) {
                runCatching { reapExpiredLeasesBatch() }
                    .onFailure { logger.error("Error reaping expired leases", it) }
                runCatching { reapTimedOutWorkflowsBatch() }
                    .onFailure { logger.error("Error reaping timed-out workflows", it) }
                delay(config.reaperIntervalMs)
            }
        }
        logger.info(
            "TimerProcessor started (timerPollMs={}, reaperIntervalMs={})",
            config.timerPollIntervalMs, config.reaperIntervalMs
        )
    }

    fun stop() {
        scope?.cancel()
        scope = null
    }

    /** Public for deterministic invocation in tests. */
    fun fireDueTimersBatch(limit: Int = 50): Int {
        var firedCount = 0
        for (i in 0 until limit) {
            val fired = fireSingleDueTimer()
            if (!fired) break
            firedCount++
        }
        return firedCount
    }

    private fun fireSingleDueTimer(): Boolean {
        return db.inTransaction { conn ->
            val timer = conn.prepareStatement(
                """
                SELECT timer_id, namespace, workflow_id, run_id, started_event_id
                FROM timers
                WHERE status = 'PENDING' AND fire_at <= NOW()
                ORDER BY fire_at ASC
                LIMIT 1
                FOR UPDATE SKIP LOCKED
                """.trimIndent()
            ).use { ps ->
                ps.executeQuery().use { rs ->
                    if (!rs.next()) return@inTransaction false
                    TimerRow(
                        timerId = rs.getObject("timer_id", UUID::class.java),
                        namespace = rs.getString("namespace"),
                        workflowId = rs.getString("workflow_id"),
                        runId = rs.getObject("run_id", UUID::class.java),
                        startedEventId = rs.getLong("started_event_id")
                    )
                }
            }

            conn.prepareStatement(
                "UPDATE timers SET status = 'FIRED', fired_at = NOW() WHERE timer_id = ?"
            ).use { ps ->
                ps.setObject(1, timer.timerId)
                ps.executeUpdate()
            }

            val wf = historyService.lockWorkflowByRunId(conn, timer.namespace, timer.workflowId, timer.runId)
            if (wf != null && wf.status == "RUNNING") {
                var nextEventId = wf.nextEventId
                historyService.appendEvent(
                    conn, wf.namespace, wf.workflowId, wf.runId, wf.shardId, nextEventId++,
                    "TIMER_FIRED",
                    buildJsonObject {
                        put("startedEventId", timer.startedEventId)
                        put("firedAtEpochMs", System.currentTimeMillis())
                    }
                )
                nextEventId = historyService.ensureWorkflowTaskScheduled(
                    conn, wf.namespace, wf.workflowId, wf.runId, wf.shardId, wf.taskQueue, nextEventId
                )
                historyService.updateNextEventId(conn, wf.namespace, wf.workflowId, wf.runId, nextEventId)
                metrics.counter("chronos_timers_fired_total").increment()
            }
            true
        }
    }

    /** Public for deterministic invocation in tests. */
    fun reapExpiredLeasesBatch(limit: Int = 50): Int {
        var reaped = 0
        for (i in 0 until limit) {
            val didReap = reapSingleExpiredLease()
            if (!didReap) break
            reaped++
        }
        return reaped
    }

    private fun reapSingleExpiredLease(): Boolean {
        return db.inTransaction { conn ->
            val task = conn.prepareStatement(
                """
                SELECT task_id, namespace, task_queue, task_type, workflow_id, run_id,
                       scheduled_event_id, activity_type, activity_id, attempt, max_attempts,
                       retry_policy_json::text, status, worker_id
                FROM task_queues
                WHERE status = 'LEASED' AND lease_expires_at <= NOW()
                ORDER BY lease_expires_at ASC
                LIMIT 1
                FOR UPDATE SKIP LOCKED
                """.trimIndent()
            ).use { ps ->
                ps.executeQuery().use { rs ->
                    if (!rs.next()) return@inTransaction false
                    HistoryService.LockedTask(
                        taskId = rs.getObject("task_id", UUID::class.java),
                        namespace = rs.getString("namespace"),
                        taskQueue = rs.getString("task_queue"),
                        taskType = rs.getString("task_type"),
                        workflowId = rs.getString("workflow_id"),
                        runId = rs.getObject("run_id", UUID::class.java),
                        scheduledEventId = rs.getLong("scheduled_event_id"),
                        activityType = rs.getString("activity_type"),
                        activityId = rs.getString("activity_id"),
                        attempt = rs.getInt("attempt"),
                        maxAttempts = rs.getInt("max_attempts"),
                        retryPolicyJson = rs.getString("retry_policy_json"),
                        status = rs.getString("status"),
                        workerId = rs.getString("worker_id")
                    )
                }
            }

            val wf = historyService.lockWorkflowByRunId(conn, task.namespace, task.workflowId, task.runId)
            if (wf == null || wf.status != "RUNNING") {
                historyService.markTaskCompleted(conn, task.taskId)
                return@inTransaction true
            }

            if (task.taskType == "WORKFLOW") {
                // Worker died mid-workflow-task: re-enqueue immediately so another worker replays history
                historyService.requeueTask(conn, task.taskId, task.attempt + 1, Instant.now())
                metrics.counter("chronos_workflow_task_timeouts_total").increment()
                logger.warn("Reaped expired WORKFLOW task={} workflow={} attempt={}", task.taskId, wf.workflowId, task.attempt)
            } else {
                // Activity timed out or worker crashed
                val policy = task.retryPolicyJson?.let {
                    runCatching { json.decodeFromString(RetryPolicy.serializer(), it) }.getOrNull()
                } ?: RetryPolicy(maxAttempts = task.maxAttempts)

                if (RetryCalculator.shouldRetry(task.attempt, "ActivityTimeout", policy)) {
                    val backoffMs = RetryCalculator.nextBackoffMs(task.attempt, policy)
                    historyService.requeueTask(conn, task.taskId, task.attempt + 1, Instant.now().plusMillis(backoffMs))
                    metrics.counter("chronos_activity_task_timeout_retries_total").increment()
                    logger.warn(
                        "Reaped expired ACTIVITY task={} type={} workflow={} -> retry {}/{} in {}ms",
                        task.taskId, task.activityType, wf.workflowId, task.attempt + 1, policy.maxAttempts, backoffMs
                    )
                } else {
                    historyService.markTaskFailed(conn, task.taskId)
                    var nextEventId = wf.nextEventId
                    historyService.appendEvent(
                        conn, wf.namespace, wf.workflowId, wf.runId, wf.shardId, nextEventId++,
                        "ACTIVITY_TASK_TIMED_OUT",
                        buildJsonObject {
                            put("scheduledEventId", task.scheduledEventId)
                            put("activityId", task.activityId ?: "")
                            put("activityType", task.activityType ?: "")
                            put("attempts", task.attempt)
                        }
                    )
                    nextEventId = historyService.ensureWorkflowTaskScheduled(
                        conn, wf.namespace, wf.workflowId, wf.runId, wf.shardId, wf.taskQueue, nextEventId
                    )
                    historyService.updateNextEventId(conn, wf.namespace, wf.workflowId, wf.runId, nextEventId)
                    metrics.counter("chronos_activity_task_timeouts_total").increment()
                }
            }
            true
        }
    }

    fun reapTimedOutWorkflowsBatch(limit: Int = 20): Int {
        var count = 0
        for (i in 0 until limit) {
            val didReap = db.inTransaction { conn ->
                val wf = conn.prepareStatement(
                    """
                    SELECT namespace, workflow_id, run_id, shard_id, workflow_type, task_queue, status, next_event_id
                    FROM workflow_executions
                    WHERE status = 'RUNNING' AND execution_timeout_at IS NOT NULL AND execution_timeout_at <= NOW()
                    LIMIT 1
                    FOR UPDATE SKIP LOCKED
                    """.trimIndent()
                ).use { ps ->
                    ps.executeQuery().use { rs ->
                        if (!rs.next()) return@inTransaction false
                        HistoryService.LockedWorkflow(
                            namespace = rs.getString("namespace"),
                            workflowId = rs.getString("workflow_id"),
                            runId = rs.getObject("run_id", UUID::class.java),
                            shardId = rs.getInt("shard_id"),
                            workflowType = rs.getString("workflow_type"),
                            taskQueue = rs.getString("task_queue"),
                            status = rs.getString("status"),
                            nextEventId = rs.getLong("next_event_id")
                        )
                    }
                }
                val err = buildJsonObject {
                    put("errorType", "WorkflowExecutionTimeout")
                    put("errorMessage", "Workflow exceeded executionTimeoutMs")
                }
                var nextEventId = wf.nextEventId
                historyService.appendEvent(
                    conn, wf.namespace, wf.workflowId, wf.runId, wf.shardId, nextEventId++,
                    "WORKFLOW_EXECUTION_TIMED_OUT", err
                )
                historyService.markWorkflowTerminal(
                    conn, wf.namespace, wf.workflowId, wf.runId, "TIMED_OUT", null, err.toString(), nextEventId
                )
                historyService.cancelPendingWork(conn, wf.namespace, wf.workflowId, wf.runId)
                true
            }
            if (!didReap) break
            count++
        }
        return count
    }

    private data class TimerRow(
        val timerId: UUID,
        val namespace: String,
        val workflowId: String,
        val runId: UUID,
        val startedEventId: Long
    )
}
