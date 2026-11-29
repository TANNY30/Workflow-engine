package com.chronos.engine

import com.chronos.config.AppConfig
import com.chronos.db.DatabaseFactory
import com.chronos.model.*
import io.micrometer.core.instrument.MeterRegistry
import kotlinx.serialization.encodeToString
import kotlinx.serialization.json.*
import org.slf4j.LoggerFactory
import java.sql.Connection
import java.sql.Timestamp
import java.time.Instant
import java.util.UUID

class ChronosDomainException(
    val code: String,
    override val message: String,
    val httpStatus: Int = 400
) : RuntimeException(message)

class HistoryService(
    private val db: DatabaseFactory,
    private val shardRouter: ShardRouter,
    private val config: AppConfig,
    private val metrics: MeterRegistry
) {
    private val logger = LoggerFactory.getLogger(HistoryService::class.java)
    private val json = Json {
        ignoreUnknownKeys = true
        encodeDefaults = true
    }

    fun startWorkflow(namespace: String, req: StartWorkflowRequest): StartWorkflowResponse {
        validateIdentifier(req.workflowId, "workflowId")
        validateIdentifier(req.workflowType, "workflowType")
        validateIdentifier(req.taskQueue, "taskQueue")
        if (req.executionTimeoutMs != null && req.executionTimeoutMs <= 0) {
            throw ChronosDomainException("INVALID_ARGUMENT", "executionTimeoutMs must be > 0", 400)
        }

        val shardId = shardRouter.shardFor(namespace, req.workflowId)

        return db.inTransaction { conn ->
            // Check for existing RUNNING execution (idempotent start / duplicate rejection)
            conn.prepareStatement(
                """
                SELECT run_id, shard_id, status FROM workflow_executions
                WHERE namespace = ? AND workflow_id = ? AND status = 'RUNNING'
                FOR UPDATE
                """.trimIndent()
            ).use { ps ->
                ps.setString(1, namespace)
                ps.setString(2, req.workflowId)
                ps.executeQuery().use { rs ->
                    if (rs.next()) {
                        val existingRunId = rs.getObject("run_id").toString()
                        val existingShard = rs.getInt("shard_id")
                        if (req.idReusePolicy == "REJECT_DUPLICATE") {
                            throw ChronosDomainException(
                                "WORKFLOW_ALREADY_RUNNING",
                                "Workflow '${req.workflowId}' is already running (runId=$existingRunId)",
                                409
                            )
                        }
                        return@inTransaction StartWorkflowResponse(
                            workflowId = req.workflowId,
                            runId = existingRunId,
                            shardId = existingShard,
                            status = "RUNNING",
                            alreadyRunning = true
                        )
                    }
                }
            }

            if (req.idReusePolicy == "REJECT_DUPLICATE") {
                conn.prepareStatement(
                    "SELECT 1 FROM workflow_executions WHERE namespace = ? AND workflow_id = ? LIMIT 1"
                ).use { ps ->
                    ps.setString(1, namespace)
                    ps.setString(2, req.workflowId)
                    ps.executeQuery().use { rs ->
                        if (rs.next()) {
                            throw ChronosDomainException(
                                "WORKFLOW_ID_ALREADY_USED",
                                "Workflow '${req.workflowId}' already exists and idReusePolicy=REJECT_DUPLICATE",
                                409
                            )
                        }
                    }
                }
            }

            val runId = UUID.randomUUID()
            val timeoutAt = req.executionTimeoutMs?.let { Timestamp.from(Instant.now().plusMillis(it)) }
            val inputStr = json.encodeToString(JsonElement.serializer(), req.input)

            conn.prepareStatement(
                """
                INSERT INTO workflow_executions (
                    namespace, workflow_id, run_id, shard_id, workflow_type, task_queue,
                    status, input_json, next_event_id, execution_timeout_at
                ) VALUES (?, ?, ?, ?, ?, ?, 'RUNNING', ?::jsonb, 1, ?)
                """.trimIndent()
            ).use { ps ->
                ps.setString(1, namespace)
                ps.setString(2, req.workflowId)
                ps.setObject(3, runId)
                ps.setInt(4, shardId)
                ps.setString(5, req.workflowType)
                ps.setString(6, req.taskQueue)
                ps.setString(7, inputStr)
                if (timeoutAt != null) ps.setTimestamp(8, timeoutAt) else ps.setNull(8, java.sql.Types.TIMESTAMP_WITH_TIMEZONE)
                ps.executeUpdate()
            }

            var nextEventId = 1L
            val startedPayload = buildJsonObject {
                put("workflowType", req.workflowType)
                put("taskQueue", req.taskQueue)
                put("input", req.input)
                put("startedAtEpochMs", System.currentTimeMillis())
            }
            appendEvent(conn, namespace, req.workflowId, runId, shardId, nextEventId++, "WORKFLOW_EXECUTION_STARTED", startedPayload)

            // Schedule initial workflow task
            val scheduledEventId = nextEventId++
            val schedPayload = buildJsonObject { put("taskQueue", req.taskQueue) }
            appendEvent(conn, namespace, req.workflowId, runId, shardId, scheduledEventId, "WORKFLOW_TASK_SCHEDULED", schedPayload)
            insertWorkflowTask(conn, shardId, namespace, req.taskQueue, req.workflowId, runId, scheduledEventId)

            updateNextEventId(conn, namespace, req.workflowId, runId, nextEventId)
            metrics.counter("chronos_workflows_started_total", "workflow_type", req.workflowType).increment()
            logger.info("Started workflow={} runId={} type={} shard={}", req.workflowId, runId, req.workflowType, shardId)

            StartWorkflowResponse(
                workflowId = req.workflowId,
                runId = runId.toString(),
                shardId = shardId,
                status = "RUNNING",
                alreadyRunning = false
            )
        }
    }

    fun getWorkflow(namespace: String, workflowId: String, runId: String? = null): WorkflowExecutionDTO {
        return db.inTransaction { conn ->
            val sql = if (runId != null) {
                """
                SELECT * FROM workflow_executions
                WHERE namespace = ? AND workflow_id = ? AND run_id = ?
                """.trimIndent()
            } else {
                """
                SELECT * FROM workflow_executions
                WHERE namespace = ? AND workflow_id = ?
                ORDER BY created_at DESC
                LIMIT 1
                """.trimIndent()
            }
            conn.prepareStatement(sql).use { ps ->
                ps.setString(1, namespace)
                ps.setString(2, workflowId)
                if (runId != null) ps.setObject(3, UUID.fromString(runId))
                ps.executeQuery().use { rs ->
                    if (!rs.next()) {
                        throw ChronosDomainException("NOT_FOUND", "Workflow '$workflowId' not found", 404)
                    }
                    mapWorkflowRow(rs)
                }
            }
        }
    }

    fun listWorkflows(namespace: String, status: String? = null, limit: Int = 50): List<WorkflowExecutionDTO> {
        val safeLimit = limit.coerceIn(1, 200)
        return db.inTransaction { conn ->
            val sql = if (!status.isNullOrBlank()) {
                """
                SELECT * FROM workflow_executions
                WHERE namespace = ? AND status = ?
                ORDER BY created_at DESC LIMIT ?
                """.trimIndent()
            } else {
                """
                SELECT * FROM workflow_executions
                WHERE namespace = ?
                ORDER BY created_at DESC LIMIT ?
                """.trimIndent()
            }
            conn.prepareStatement(sql).use { ps ->
                ps.setString(1, namespace)
                if (!status.isNullOrBlank()) {
                    ps.setString(2, status.uppercase())
                    ps.setInt(3, safeLimit)
                } else {
                    ps.setInt(2, safeLimit)
                }
                ps.executeQuery().use { rs ->
                    val list = mutableListOf<WorkflowExecutionDTO>()
                    while (rs.next()) {
                        list.add(mapWorkflowRow(rs))
                    }
                    list
                }
            }
        }
    }

    fun getHistory(namespace: String, workflowId: String, runId: String? = null): WorkflowHistoryResponse {
        val wf = getWorkflow(namespace, workflowId, runId)
        val events = db.inTransaction { conn ->
            loadHistoryEvents(conn, namespace, wf.workflowId, UUID.fromString(wf.runId))
        }
        return WorkflowHistoryResponse(
            workflowId = wf.workflowId,
            runId = wf.runId,
            status = wf.status,
            events = events
        )
    }

    fun signalWorkflow(namespace: String, workflowId: String, req: SignalWorkflowRequest) {
        validateIdentifier(req.signalName, "signalName")
        db.inTransaction { conn ->
            val wf = lockLatestRunningWorkflow(conn, namespace, workflowId)
                ?: throw ChronosDomainException("NOT_RUNNING", "No RUNNING execution for workflow '$workflowId'", 409)
            var nextEventId = wf.nextEventId
            val payload = buildJsonObject {
                put("signalName", req.signalName)
                put("payload", req.payload)
            }
            appendEvent(conn, namespace, wf.workflowId, wf.runId, wf.shardId, nextEventId++, "WORKFLOW_EXECUTION_SIGNALED", payload)
            nextEventId = ensureWorkflowTaskScheduled(conn, namespace, wf.workflowId, wf.runId, wf.shardId, wf.taskQueue, nextEventId)
            updateNextEventId(conn, namespace, wf.workflowId, wf.runId, nextEventId)
        }
    }

    fun cancelWorkflow(namespace: String, workflowId: String, reason: String = "Canceled by caller") {
        db.inTransaction { conn ->
            val wf = lockLatestRunningWorkflow(conn, namespace, workflowId)
                ?: throw ChronosDomainException("NOT_RUNNING", "No RUNNING execution for workflow '$workflowId'", 409)
            var nextEventId = wf.nextEventId
            val payload = buildJsonObject { put("reason", reason) }
            appendEvent(conn, namespace, wf.workflowId, wf.runId, wf.shardId, nextEventId++, "WORKFLOW_EXECUTION_CANCELED", payload)
            markWorkflowTerminal(conn, namespace, wf.workflowId, wf.runId, "CANCELED", null, payload.toString(), nextEventId)
            cancelPendingWork(conn, namespace, wf.workflowId, wf.runId)
        }
    }

    fun respondWorkflowTaskCompleted(namespace: String, req: RespondWorkflowTaskCompletedRequest) {
        val taskId = parseUuid(req.taskId, "taskId")
        db.inTransaction { conn ->
            val task = lockTask(conn, taskId)
                ?: throw ChronosDomainException("TASK_NOT_FOUND", "Workflow task '$taskId' not found", 404)
            if (task.namespace != namespace || task.taskType != "WORKFLOW") {
                throw ChronosDomainException("INVALID_TASK", "Task '$taskId' is not a workflow task in namespace '$namespace'", 400)
            }
            if (task.status != "LEASED") {
                throw ChronosDomainException("STALE_TASK", "Workflow task '$taskId' is in state '${task.status}' (lease may have expired)", 409)
            }
            if (task.workerId != req.workerId) {
                throw ChronosDomainException("LEASE_LOST", "Workflow task '$taskId' is leased by '${task.workerId}', not '${req.workerId}'", 409)
            }

            val wf = lockWorkflowByRunId(conn, namespace, task.workflowId, task.runId)
                ?: throw ChronosDomainException("NOT_FOUND", "Workflow run '${task.runId}' not found", 404)

            markTaskCompleted(conn, taskId)

            if (wf.status != "RUNNING") {
                return@inTransaction
            }

            var nextEventId = wf.nextEventId
            val completedEventId = nextEventId++
            appendEvent(
                conn, namespace, wf.workflowId, wf.runId, wf.shardId, completedEventId,
                "WORKFLOW_TASK_COMPLETED",
                buildJsonObject {
                    put("scheduledEventId", task.scheduledEventId)
                    put("workerId", req.workerId)
                    put("commandCount", req.commands.size)
                }
            )

            var workflowClosed = false
            for (cmd in req.commands) {
                if (workflowClosed) break
                when (cmd.commandType.uppercase()) {
                    "SCHEDULE_ACTIVITY_TASK" -> {
                        val activityType = cmd.activityType?.takeIf { it.isNotBlank() }
                            ?: throw ChronosDomainException("INVALID_COMMAND", "SCHEDULE_ACTIVITY_TASK requires activityType", 400)
                        val activityId = cmd.activityId?.takeIf { it.isNotBlank() } ?: "act-$nextEventId"
                        val targetQueue = cmd.taskQueue?.takeIf { it.isNotBlank() } ?: wf.taskQueue
                        val policy = cmd.retryPolicy ?: RetryPolicy()
                        val startToCloseMs = (cmd.startToCloseTimeoutMs ?: 30_000L).coerceIn(200L, 3_600_000L)
                        val inputEl = cmd.input ?: JsonObject(emptyMap())

                        val actEventId = nextEventId++
                        val actPayload = buildJsonObject {
                            put("activityId", activityId)
                            put("activityType", activityType)
                            put("taskQueue", targetQueue)
                            put("input", inputEl)
                            put("startToCloseTimeoutMs", startToCloseMs)
                            if (cmd.heartbeatTimeoutMs != null) put("heartbeatTimeoutMs", cmd.heartbeatTimeoutMs)
                        }
                        appendEvent(conn, namespace, wf.workflowId, wf.runId, wf.shardId, actEventId, "ACTIVITY_TASK_SCHEDULED", actPayload)
                        insertActivityTask(
                            conn = conn,
                            shardId = wf.shardId,
                            namespace = namespace,
                            taskQueue = targetQueue,
                            workflowId = wf.workflowId,
                            runId = wf.runId,
                            scheduledEventId = actEventId,
                            activityType = activityType,
                            activityId = activityId,
                            inputJson = json.encodeToString(JsonElement.serializer(), inputEl),
                            policy = policy,
                            startToCloseTimeoutMs = startToCloseMs,
                            heartbeatTimeoutMs = cmd.heartbeatTimeoutMs
                        )
                    }

                    "START_TIMER" -> {
                        val durationMs = (cmd.durationMs ?: 0L).coerceAtLeast(0L)
                        val timerIdStr = cmd.timerId?.takeIf { it.isNotBlank() } ?: "timer-$nextEventId"
                        val timerEventId = nextEventId++
                        val fireAt = Instant.now().plusMillis(durationMs)
                        val timerPayload = buildJsonObject {
                            put("timerId", timerIdStr)
                            put("durationMs", durationMs)
                            put("fireAtEpochMs", fireAt.toEpochMilli())
                        }
                        appendEvent(conn, namespace, wf.workflowId, wf.runId, wf.shardId, timerEventId, "TIMER_STARTED", timerPayload)
                        conn.prepareStatement(
                            """
                            INSERT INTO timers (timer_id, shard_id, namespace, workflow_id, run_id, started_event_id, fire_at, status)
                            VALUES (?, ?, ?, ?, ?, ?, ?, 'PENDING')
                            """.trimIndent()
                        ).use { ps ->
                            ps.setObject(1, UUID.randomUUID())
                            ps.setInt(2, wf.shardId)
                            ps.setString(3, namespace)
                            ps.setString(4, wf.workflowId)
                            ps.setObject(5, wf.runId)
                            ps.setLong(6, timerEventId)
                            ps.setTimestamp(7, Timestamp.from(fireAt))
                            ps.executeUpdate()
                        }
                    }

                    "COMPLETE_WORKFLOW_EXECUTION" -> {
                        val resultEl = cmd.result ?: JsonObject(emptyMap())
                        val resStr = json.encodeToString(JsonElement.serializer(), resultEl)
                        appendEvent(
                            conn, namespace, wf.workflowId, wf.runId, wf.shardId, nextEventId++,
                            "WORKFLOW_EXECUTION_COMPLETED",
                            buildJsonObject { put("result", resultEl) }
                        )
                        markWorkflowTerminal(conn, namespace, wf.workflowId, wf.runId, "COMPLETED", resStr, null, nextEventId)
                        cancelPendingWork(conn, namespace, wf.workflowId, wf.runId)
                        metrics.counter("chronos_workflows_completed_total", "workflow_type", wf.workflowType).increment()
                        workflowClosed = true
                    }

                    "FAIL_WORKFLOW_EXECUTION" -> {
                        val errObj = buildJsonObject {
                            put("errorType", cmd.errorType ?: "WorkflowError")
                            put("errorMessage", cmd.errorMessage ?: "Workflow failed")
                        }
                        appendEvent(
                            conn, namespace, wf.workflowId, wf.runId, wf.shardId, nextEventId++,
                            "WORKFLOW_EXECUTION_FAILED",
                            errObj
                        )
                        markWorkflowTerminal(conn, namespace, wf.workflowId, wf.runId, "FAILED", null, errObj.toString(), nextEventId)
                        cancelPendingWork(conn, namespace, wf.workflowId, wf.runId)
                        metrics.counter("chronos_workflows_failed_total", "workflow_type", wf.workflowType).increment()
                        workflowClosed = true
                    }

                    else -> throw ChronosDomainException("UNKNOWN_COMMAND", "Unsupported commandType '${cmd.commandType}'", 400)
                }
            }

            if (!workflowClosed) {
                // Check if new external events (activity completion, timer fired, signal) arrived AFTER
                // this workflow task was started and BEFORE completedEventId!
                val hasUnprocessedEvents = hasEventsBetween(conn, namespace, wf.workflowId, wf.runId, task.scheduledEventId, completedEventId)
                if (hasUnprocessedEvents) {
                    nextEventId = ensureWorkflowTaskScheduled(conn, namespace, wf.workflowId, wf.runId, wf.shardId, wf.taskQueue, nextEventId)
                }
                updateNextEventId(conn, namespace, wf.workflowId, wf.runId, nextEventId)
            }
        }
    }

    fun respondWorkflowTaskFailed(namespace: String, req: RespondWorkflowTaskFailedRequest) {
        val taskId = parseUuid(req.taskId, "taskId")
        db.inTransaction { conn ->
            val task = lockTask(conn, taskId)
                ?: throw ChronosDomainException("TASK_NOT_FOUND", "Workflow task '$taskId' not found", 404)
            if (task.status != "LEASED" || task.workerId != req.workerId) {
                throw ChronosDomainException("STALE_TASK", "Workflow task '$taskId' is not leased by '${req.workerId}'", 409)
            }
            val wf = lockWorkflowByRunId(conn, namespace, task.workflowId, task.runId) ?: return@inTransaction

            var nextEventId = wf.nextEventId
            val errObj = buildJsonObject {
                put("scheduledEventId", task.scheduledEventId)
                put("errorType", req.errorType)
                put("errorMessage", req.errorMessage)
                put("nonDeterministic", req.nonDeterministic)
            }
            appendEvent(conn, namespace, wf.workflowId, wf.runId, wf.shardId, nextEventId++, "WORKFLOW_TASK_FAILED", errObj)

            if (req.nonDeterministic || task.attempt >= task.maxAttempts) {
                markTaskFailed(conn, taskId)
                appendEvent(conn, namespace, wf.workflowId, wf.runId, wf.shardId, nextEventId++, "WORKFLOW_EXECUTION_FAILED", errObj)
                markWorkflowTerminal(conn, namespace, wf.workflowId, wf.runId, "FAILED", null, errObj.toString(), nextEventId)
                cancelPendingWork(conn, namespace, wf.workflowId, wf.runId)
            } else {
                // Requeue workflow task with backoff
                val backoffMs = (200L * task.attempt).coerceAtMost(5_000L)
                requeueTask(conn, taskId, task.attempt + 1, Instant.now().plusMillis(backoffMs))
                updateNextEventId(conn, namespace, wf.workflowId, wf.runId, nextEventId)
            }
        }
    }

    fun respondActivityTaskCompleted(namespace: String, req: RespondActivityTaskCompletedRequest) {
        val taskId = parseUuid(req.taskId, "taskId")
        db.inTransaction { conn ->
            val task = lockTask(conn, taskId)
                ?: throw ChronosDomainException("TASK_NOT_FOUND", "Activity task '$taskId' not found", 404)
            if (task.namespace != namespace || task.taskType != "ACTIVITY") {
                throw ChronosDomainException("INVALID_TASK", "Task '$taskId' is not an activity task", 400)
            }
            if (task.status != "LEASED") {
                throw ChronosDomainException("STALE_TASK", "Activity task '$taskId' is '${task.status}'", 409)
            }
            if (task.workerId != req.workerId) {
                throw ChronosDomainException("LEASE_LOST", "Activity task '$taskId' is leased by '${task.workerId}'", 409)
            }

            val wf = lockWorkflowByRunId(conn, namespace, task.workflowId, task.runId)
            markTaskCompleted(conn, taskId)
            if (wf == null || wf.status != "RUNNING") return@inTransaction

            var nextEventId = wf.nextEventId
            val payload = buildJsonObject {
                put("scheduledEventId", task.scheduledEventId)
                put("activityId", task.activityId ?: "")
                put("activityType", task.activityType ?: "")
                put("result", req.result)
            }
            appendEvent(conn, namespace, wf.workflowId, wf.runId, wf.shardId, nextEventId++, "ACTIVITY_TASK_COMPLETED", payload)
            nextEventId = ensureWorkflowTaskScheduled(conn, namespace, wf.workflowId, wf.runId, wf.shardId, wf.taskQueue, nextEventId)
            updateNextEventId(conn, namespace, wf.workflowId, wf.runId, nextEventId)
            metrics.counter("chronos_activities_completed_total", "activity_type", task.activityType ?: "unknown").increment()
        }
    }

    fun respondActivityTaskFailed(namespace: String, req: RespondActivityTaskFailedRequest) {
        val taskId = parseUuid(req.taskId, "taskId")
        db.inTransaction { conn ->
            val task = lockTask(conn, taskId)
                ?: throw ChronosDomainException("TASK_NOT_FOUND", "Activity task '$taskId' not found", 404)
            if (task.namespace != namespace || task.taskType != "ACTIVITY") {
                throw ChronosDomainException("INVALID_TASK", "Task '$taskId' is not an activity task", 400)
            }
            if (task.status != "LEASED" || task.workerId != req.workerId) {
                throw ChronosDomainException("STALE_TASK", "Activity task '$taskId' not leased by '${req.workerId}'", 409)
            }

            val wf = lockWorkflowByRunId(conn, namespace, task.workflowId, task.runId)
            if (wf == null || wf.status != "RUNNING") {
                markTaskFailed(conn, taskId)
                return@inTransaction
            }

            val policy = task.retryPolicyJson?.let {
                runCatching { json.decodeFromString(RetryPolicy.serializer(), it) }.getOrNull()
            } ?: RetryPolicy(maxAttempts = task.maxAttempts)

            if (!req.nonRetryable && RetryCalculator.shouldRetry(task.attempt, req.errorType, policy)) {
                val backoffMs = RetryCalculator.nextBackoffMs(task.attempt, policy)
                requeueTask(conn, taskId, task.attempt + 1, Instant.now().plusMillis(backoffMs))
                metrics.counter("chronos_activities_retried_total", "activity_type", task.activityType ?: "unknown").increment()
                logger.info(
                    "Retrying activity={} workflow={} attempt={}/{} backoffMs={}",
                    task.activityType, wf.workflowId, task.attempt + 1, policy.maxAttempts, backoffMs
                )
            } else {
                markTaskFailed(conn, taskId)
                var nextEventId = wf.nextEventId
                val payload = buildJsonObject {
                    put("scheduledEventId", task.scheduledEventId)
                    put("activityId", task.activityId ?: "")
                    put("activityType", task.activityType ?: "")
                    put("errorType", req.errorType)
                    put("errorMessage", req.errorMessage)
                    put("nonRetryable", req.nonRetryable)
                    put("attempts", task.attempt)
                }
                appendEvent(conn, namespace, wf.workflowId, wf.runId, wf.shardId, nextEventId++, "ACTIVITY_TASK_FAILED", payload)
                nextEventId = ensureWorkflowTaskScheduled(conn, namespace, wf.workflowId, wf.runId, wf.shardId, wf.taskQueue, nextEventId)
                updateNextEventId(conn, namespace, wf.workflowId, wf.runId, nextEventId)
                metrics.counter("chronos_activities_failed_total", "activity_type", task.activityType ?: "unknown").increment()
            }
        }
    }

    // --- Shared internal helpers used by MatchingService & TimerProcessor ---

    internal data class LockedWorkflow(
        val namespace: String,
        val workflowId: String,
        val runId: UUID,
        val shardId: Int,
        val workflowType: String,
        val taskQueue: String,
        val status: String,
        val nextEventId: Long
    )

    internal data class LockedTask(
        val taskId: UUID,
        val namespace: String,
        val taskQueue: String,
        val taskType: String,
        val workflowId: String,
        val runId: UUID,
        val scheduledEventId: Long,
        val activityType: String?,
        val activityId: String?,
        val attempt: Int,
        val maxAttempts: Int,
        val retryPolicyJson: String?,
        val status: String,
        val workerId: String?
    )

    internal fun lockWorkflowByRunId(conn: Connection, namespace: String, workflowId: String, runId: UUID): LockedWorkflow? {
        conn.prepareStatement(
            """
            SELECT namespace, workflow_id, run_id, shard_id, workflow_type, task_queue, status, next_event_id
            FROM workflow_executions
            WHERE namespace = ? AND workflow_id = ? AND run_id = ?
            FOR UPDATE
            """.trimIndent()
        ).use { ps ->
            ps.setString(1, namespace)
            ps.setString(2, workflowId)
            ps.setObject(3, runId)
            ps.executeQuery().use { rs ->
                if (!rs.next()) return null
                return LockedWorkflow(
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
    }

    private fun lockLatestRunningWorkflow(conn: Connection, namespace: String, workflowId: String): LockedWorkflow? {
        conn.prepareStatement(
            """
            SELECT namespace, workflow_id, run_id, shard_id, workflow_type, task_queue, status, next_event_id
            FROM workflow_executions
            WHERE namespace = ? AND workflow_id = ? AND status = 'RUNNING'
            FOR UPDATE
            """.trimIndent()
        ).use { ps ->
            ps.setString(1, namespace)
            ps.setString(2, workflowId)
            ps.executeQuery().use { rs ->
                if (!rs.next()) return null
                return LockedWorkflow(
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
    }

    internal fun lockTask(conn: Connection, taskId: UUID): LockedTask? {
        conn.prepareStatement(
            """
            SELECT task_id, namespace, task_queue, task_type, workflow_id, run_id, scheduled_event_id,
                   activity_type, activity_id, attempt, max_attempts, retry_policy_json::text, status, worker_id
            FROM task_queues
            WHERE task_id = ?
            FOR UPDATE
            """.trimIndent()
        ).use { ps ->
            ps.setObject(1, taskId)
            ps.executeQuery().use { rs ->
                if (!rs.next()) return null
                return LockedTask(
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
    }

    internal fun appendEvent(
        conn: Connection,
        namespace: String,
        workflowId: String,
        runId: UUID,
        shardId: Int,
        eventId: Long,
        eventType: String,
        payload: JsonElement
    ) {
        conn.prepareStatement(
            """
            INSERT INTO history_events (namespace, workflow_id, run_id, event_id, shard_id, event_type, payload_json)
            VALUES (?, ?, ?, ?, ?, ?, ?::jsonb)
            """.trimIndent()
        ).use { ps ->
            ps.setString(1, namespace)
            ps.setString(2, workflowId)
            ps.setObject(3, runId)
            ps.setLong(4, eventId)
            ps.setInt(5, shardId)
            ps.setString(6, eventType)
            ps.setString(7, json.encodeToString(JsonElement.serializer(), payload))
            ps.executeUpdate()
        }
    }

    internal fun loadHistoryEvents(conn: Connection, namespace: String, workflowId: String, runId: UUID): List<HistoryEventDTO> {
        conn.prepareStatement(
            """
            SELECT event_id, event_type, payload_json::text, created_at
            FROM history_events
            WHERE namespace = ? AND workflow_id = ? AND run_id = ?
            ORDER BY event_id ASC
            """.trimIndent()
        ).use { ps ->
            ps.setString(1, namespace)
            ps.setString(2, workflowId)
            ps.setObject(3, runId)
            ps.executeQuery().use { rs ->
                val events = mutableListOf<HistoryEventDTO>()
                while (rs.next()) {
                    events.add(
                        HistoryEventDTO(
                            eventId = rs.getLong("event_id"),
                            eventType = rs.getString("event_type"),
                            payload = json.parseToJsonElement(rs.getString("payload_json")),
                            createdAt = rs.getTimestamp("created_at").toInstant().toString()
                        )
                    )
                }
                return events
            }
        }
    }

    internal fun ensureWorkflowTaskScheduled(
        conn: Connection,
        namespace: String,
        workflowId: String,
        runId: UUID,
        shardId: Int,
        taskQueue: String,
        currentNextEventId: Long
    ): Long {
        val activeExists = conn.prepareStatement(
            """
            SELECT 1 FROM task_queues
            WHERE namespace = ? AND workflow_id = ? AND run_id = ?
              AND task_type = 'WORKFLOW' AND status IN ('PENDING', 'LEASED')
            LIMIT 1
            """.trimIndent()
        ).use { ps ->
            ps.setString(1, namespace)
            ps.setString(2, workflowId)
            ps.setObject(3, runId)
            ps.executeQuery().use { it.next() }
        }
        if (activeExists) return currentNextEventId

        val scheduledEventId = currentNextEventId
        appendEvent(
            conn, namespace, workflowId, runId, shardId, scheduledEventId,
            "WORKFLOW_TASK_SCHEDULED",
            buildJsonObject { put("taskQueue", taskQueue) }
        )
        insertWorkflowTask(conn, shardId, namespace, taskQueue, workflowId, runId, scheduledEventId)
        return currentNextEventId + 1
    }

    private fun insertWorkflowTask(
        conn: Connection,
        shardId: Int,
        namespace: String,
        taskQueue: String,
        workflowId: String,
        runId: UUID,
        scheduledEventId: Long
    ) {
        conn.prepareStatement(
            """
            INSERT INTO task_queues (
                task_id, shard_id, namespace, task_queue, task_type, workflow_id, run_id,
                scheduled_event_id, attempt, max_attempts, status, visible_at, start_to_close_timeout_ms
            ) VALUES (?, ?, ?, ?, 'WORKFLOW', ?, ?, ?, 1, 10, 'PENDING', NOW(), ?)
            """.trimIndent()
        ).use { ps ->
            ps.setObject(1, UUID.randomUUID())
            ps.setInt(2, shardId)
            ps.setString(3, namespace)
            ps.setString(4, taskQueue)
            ps.setString(5, workflowId)
            ps.setObject(6, runId)
            ps.setLong(7, scheduledEventId)
            ps.setLong(8, config.workflowTaskLeaseMs)
            ps.executeUpdate()
        }
    }

    private fun insertActivityTask(
        conn: Connection,
        shardId: Int,
        namespace: String,
        taskQueue: String,
        workflowId: String,
        runId: UUID,
        scheduledEventId: Long,
        activityType: String,
        activityId: String,
        inputJson: String,
        policy: RetryPolicy,
        startToCloseTimeoutMs: Long,
        heartbeatTimeoutMs: Long?
    ) {
        conn.prepareStatement(
            """
            INSERT INTO task_queues (
                task_id, shard_id, namespace, task_queue, task_type, workflow_id, run_id,
                scheduled_event_id, activity_type, activity_id, input_json, attempt, max_attempts,
                retry_policy_json, status, visible_at, start_to_close_timeout_ms, heartbeat_timeout_ms
            ) VALUES (?, ?, ?, ?, 'ACTIVITY', ?, ?, ?, ?, ?, ?::jsonb, 1, ?, ?::jsonb, 'PENDING', NOW(), ?, ?)
            """.trimIndent()
        ).use { ps ->
            ps.setObject(1, UUID.randomUUID())
            ps.setInt(2, shardId)
            ps.setString(3, namespace)
            ps.setString(4, taskQueue)
            ps.setString(5, workflowId)
            ps.setObject(6, runId)
            ps.setLong(7, scheduledEventId)
            ps.setString(8, activityType)
            ps.setString(9, activityId)
            ps.setString(10, inputJson)
            ps.setInt(11, policy.maxAttempts.coerceAtLeast(1))
            ps.setString(12, json.encodeToString(RetryPolicy.serializer(), policy))
            ps.setLong(13, startToCloseTimeoutMs)
            if (heartbeatTimeoutMs != null) ps.setLong(14, heartbeatTimeoutMs) else ps.setNull(14, java.sql.Types.BIGINT)
            ps.executeUpdate()
        }
    }

    private fun hasEventsBetween(
        conn: Connection,
        namespace: String,
        workflowId: String,
        runId: UUID,
        afterEventId: Long,
        beforeEventId: Long
    ): Boolean {
        conn.prepareStatement(
            """
            SELECT 1 FROM history_events
            WHERE namespace = ? AND workflow_id = ? AND run_id = ?
              AND event_id > ? AND event_id < ?
              AND event_type IN (
                'ACTIVITY_TASK_COMPLETED', 'ACTIVITY_TASK_FAILED', 'ACTIVITY_TASK_TIMED_OUT',
                'TIMER_FIRED', 'WORKFLOW_EXECUTION_SIGNALED'
              )
            LIMIT 1
            """.trimIndent()
        ).use { ps ->
            ps.setString(1, namespace)
            ps.setString(2, workflowId)
            ps.setObject(3, runId)
            ps.setLong(4, afterEventId)
            ps.setLong(5, beforeEventId)
            ps.executeQuery().use { return it.next() }
        }
    }

    internal fun updateNextEventId(conn: Connection, namespace: String, workflowId: String, runId: UUID, nextEventId: Long) {
        conn.prepareStatement(
            """
            UPDATE workflow_executions
            SET next_event_id = ?, updated_at = NOW()
            WHERE namespace = ? AND workflow_id = ? AND run_id = ?
            """.trimIndent()
        ).use { ps ->
            ps.setLong(1, nextEventId)
            ps.setString(2, namespace)
            ps.setString(3, workflowId)
            ps.setObject(4, runId)
            ps.executeUpdate()
        }
    }

    internal fun markWorkflowTerminal(
        conn: Connection,
        namespace: String,
        workflowId: String,
        runId: UUID,
        status: String,
        resultJson: String?,
        errorJson: String?,
        nextEventId: Long
    ) {
        conn.prepareStatement(
            """
            UPDATE workflow_executions
            SET status = ?, result_json = ?::jsonb, error_json = ?::jsonb,
                next_event_id = ?, updated_at = NOW(), completed_at = NOW()
            WHERE namespace = ? AND workflow_id = ? AND run_id = ?
            """.trimIndent()
        ).use { ps ->
            ps.setString(1, status)
            if (resultJson != null) ps.setString(2, resultJson) else ps.setNull(2, java.sql.Types.VARCHAR)
            if (errorJson != null) ps.setString(3, errorJson) else ps.setNull(3, java.sql.Types.VARCHAR)
            ps.setLong(4, nextEventId)
            ps.setString(5, namespace)
            ps.setString(6, workflowId)
            ps.setObject(7, runId)
            ps.executeUpdate()
        }
    }

    internal fun cancelPendingWork(conn: Connection, namespace: String, workflowId: String, runId: UUID) {
        conn.prepareStatement(
            """
            UPDATE task_queues SET status = 'CANCELED', updated_at = NOW()
            WHERE namespace = ? AND workflow_id = ? AND run_id = ? AND status IN ('PENDING', 'LEASED')
            """.trimIndent()
        ).use { ps ->
            ps.setString(1, namespace)
            ps.setString(2, workflowId)
            ps.setObject(3, runId)
            ps.executeUpdate()
        }
        conn.prepareStatement(
            """
            UPDATE timers SET status = 'CANCELED'
            WHERE namespace = ? AND workflow_id = ? AND run_id = ? AND status = 'PENDING'
            """.trimIndent()
        ).use { ps ->
            ps.setString(1, namespace)
            ps.setString(2, workflowId)
            ps.setObject(3, runId)
            ps.executeUpdate()
        }
    }

    internal fun markTaskCompleted(conn: Connection, taskId: UUID) {
        conn.prepareStatement(
            "UPDATE task_queues SET status = 'COMPLETED', updated_at = NOW() WHERE task_id = ?"
        ).use { ps ->
            ps.setObject(1, taskId)
            ps.executeUpdate()
        }
    }

    internal fun markTaskFailed(conn: Connection, taskId: UUID) {
        conn.prepareStatement(
            "UPDATE task_queues SET status = 'FAILED', updated_at = NOW() WHERE task_id = ?"
        ).use { ps ->
            ps.setObject(1, taskId)
            ps.executeUpdate()
        }
    }

    internal fun requeueTask(conn: Connection, taskId: UUID, nextAttempt: Int, visibleAt: Instant) {
        conn.prepareStatement(
            """
            UPDATE task_queues
            SET status = 'PENDING', attempt = ?, worker_id = NULL, lease_expires_at = NULL,
                visible_at = ?, updated_at = NOW()
            WHERE task_id = ?
            """.trimIndent()
        ).use { ps ->
            ps.setInt(1, nextAttempt)
            ps.setTimestamp(2, Timestamp.from(visibleAt))
            ps.setObject(3, taskId)
            ps.executeUpdate()
        }
    }

    private fun mapWorkflowRow(rs: java.sql.ResultSet): WorkflowExecutionDTO {
        return WorkflowExecutionDTO(
            namespace = rs.getString("namespace"),
            workflowId = rs.getString("workflow_id"),
            runId = rs.getObject("run_id").toString(),
            shardId = rs.getInt("shard_id"),
            workflowType = rs.getString("workflow_type"),
            taskQueue = rs.getString("task_queue"),
            status = rs.getString("status"),
            input = json.parseToJsonElement(rs.getString("input_json")),
            result = rs.getString("result_json")?.let { json.parseToJsonElement(it) },
            error = rs.getString("error_json")?.let { json.parseToJsonElement(it) },
            nextEventId = rs.getLong("next_event_id"),
            createdAt = rs.getTimestamp("created_at").toInstant().toString(),
            updatedAt = rs.getTimestamp("updated_at").toInstant().toString(),
            completedAt = rs.getTimestamp("completed_at")?.toInstant()?.toString()
        )
    }

    private fun validateIdentifier(value: String, field: String) {
        if (value.isBlank() || value.length > 200) {
            throw ChronosDomainException("INVALID_ARGUMENT", "$field must be 1..200 characters", 400)
        }
    }

    private fun parseUuid(raw: String, field: String): UUID =
        runCatching { UUID.fromString(raw) }.getOrElse {
            throw ChronosDomainException("INVALID_ARGUMENT", "$field must be a valid UUID", 400)
        }
}
