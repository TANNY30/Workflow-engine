package com.chronos.engine

import com.chronos.config.AppConfig
import com.chronos.db.DatabaseFactory
import com.chronos.model.*
import io.micrometer.core.instrument.MeterRegistry
import kotlinx.coroutines.delay
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put
import java.sql.Timestamp
import java.time.Instant
import java.util.UUID

/**
 * SKIP LOCKED task queue dispatcher with lease acquisition and long-polling support.
 */
class MatchingService(
    private val db: DatabaseFactory,
    private val historyService: HistoryService,
    private val config: AppConfig,
    private val metrics: MeterRegistry
) {
    private val json = Json { ignoreUnknownKeys = true }

    suspend fun pollWorkflowTask(namespace: String, req: PollTaskRequest): PollWorkflowTaskResponse {
        requireValidPoll(req)
        val deadlineMs = System.currentTimeMillis() + (req.timeoutMs ?: config.pollTimeoutMs).coerceIn(50L, 15_000L)

        while (true) {
            val task = tryClaimWorkflowTask(namespace, req.taskQueue, req.workerId)
            if (task != null) {
                metrics.counter("chronos_workflow_tasks_dispatched_total", "task_queue", req.taskQueue).increment()
                return PollWorkflowTaskResponse(task = task)
            }
            if (System.currentTimeMillis() >= deadlineMs) {
                return PollWorkflowTaskResponse(task = null)
            }
            delay(40L)
        }
    }

    suspend fun pollActivityTask(namespace: String, req: PollTaskRequest): PollActivityTaskResponse {
        requireValidPoll(req)
        val deadlineMs = System.currentTimeMillis() + (req.timeoutMs ?: config.pollTimeoutMs).coerceIn(50L, 15_000L)

        while (true) {
            val task = tryClaimActivityTask(namespace, req.taskQueue, req.workerId)
            if (task != null) {
                metrics.counter("chronos_activity_tasks_dispatched_total", "task_queue", req.taskQueue).increment()
                return PollActivityTaskResponse(task = task)
            }
            if (System.currentTimeMillis() >= deadlineMs) {
                return PollActivityTaskResponse(task = null)
            }
            delay(40L)
        }
    }

    fun recordActivityHeartbeat(namespace: String, req: ActivityHeartbeatRequest) {
        val taskId = runCatching { UUID.fromString(req.taskId) }.getOrElse {
            throw ChronosDomainException("INVALID_ARGUMENT", "taskId must be a valid UUID", 400)
        }
        db.inTransaction { conn ->
            val updated = conn.prepareStatement(
                """
                UPDATE task_queues
                SET last_heartbeat_at = NOW(),
                    lease_expires_at = GREATEST(
                        lease_expires_at,
                        NOW() + (COALESCE(heartbeat_timeout_ms, start_to_close_timeout_ms) || ' milliseconds')::interval
                    ),
                    updated_at = NOW()
                WHERE task_id = ? AND namespace = ? AND task_type = 'ACTIVITY'
                  AND status = 'LEASED' AND worker_id = ?
                """.trimIndent()
            ).use { ps ->
                ps.setObject(1, taskId)
                ps.setString(2, namespace)
                ps.setString(3, req.workerId)
                ps.executeUpdate()
            }
            if (updated == 0) {
                throw ChronosDomainException("LEASE_LOST", "Activity task '$taskId' is not leased by '${req.workerId}'", 409)
            }
        }
    }

    private fun tryClaimWorkflowTask(namespace: String, taskQueue: String, workerId: String): WorkflowTaskPayload? {
        return db.inTransaction { conn ->
            val claimed = conn.prepareStatement(
                """
                SELECT task_id, shard_id, workflow_id, run_id, scheduled_event_id, attempt, start_to_close_timeout_ms
                FROM task_queues
                WHERE namespace = ? AND task_queue = ? AND task_type = 'WORKFLOW'
                  AND status = 'PENDING' AND visible_at <= NOW()
                ORDER BY created_at ASC
                LIMIT 1
                FOR UPDATE SKIP LOCKED
                """.trimIndent()
            ).use { ps ->
                ps.setString(1, namespace)
                ps.setString(2, taskQueue)
                ps.executeQuery().use { rs ->
                    if (!rs.next()) return@inTransaction null
                    ClaimedWorkflowTaskRow(
                        taskId = rs.getObject("task_id", UUID::class.java),
                        shardId = rs.getInt("shard_id"),
                        workflowId = rs.getString("workflow_id"),
                        runId = rs.getObject("run_id", UUID::class.java),
                        scheduledEventId = rs.getLong("scheduled_event_id"),
                        attempt = rs.getInt("attempt"),
                        timeoutMs = rs.getLong("start_to_close_timeout_ms")
                    )
                }
            }

            val wf = historyService.lockWorkflowByRunId(conn, namespace, claimed.workflowId, claimed.runId)
            if (wf == null || wf.status != "RUNNING") {
                historyService.markTaskCompleted(conn, claimed.taskId)
                return@inTransaction null
            }

            val leaseExpiresAt = Instant.now().plusMillis(claimed.timeoutMs.coerceAtLeast(1000L))
            conn.prepareStatement(
                """
                UPDATE task_queues
                SET status = 'LEASED', worker_id = ?, lease_expires_at = ?, updated_at = NOW()
                WHERE task_id = ?
                """.trimIndent()
            ).use { ps ->
                ps.setString(1, workerId)
                ps.setTimestamp(2, Timestamp.from(leaseExpiresAt))
                ps.setObject(3, claimed.taskId)
                ps.executeUpdate()
            }

            val startedEventId = wf.nextEventId
            historyService.appendEvent(
                conn, namespace, wf.workflowId, wf.runId, wf.shardId, startedEventId,
                "WORKFLOW_TASK_STARTED",
                buildJsonObject {
                    put("scheduledEventId", claimed.scheduledEventId)
                    put("workerId", workerId)
                    put("attempt", claimed.attempt)
                }
            )
            historyService.updateNextEventId(conn, namespace, wf.workflowId, wf.runId, startedEventId + 1)
            val history = historyService.loadHistoryEvents(conn, namespace, wf.workflowId, wf.runId)

            WorkflowTaskPayload(
                taskId = claimed.taskId.toString(),
                workflowId = wf.workflowId,
                runId = wf.runId.toString(),
                workflowType = wf.workflowType,
                shardId = wf.shardId,
                scheduledEventId = claimed.scheduledEventId,
                startedEventId = startedEventId,
                attempt = claimed.attempt,
                history = history
            )
        }
    }

    private fun tryClaimActivityTask(namespace: String, taskQueue: String, workerId: String): ActivityTaskPayload? {
        return db.inTransaction { conn ->
            val claimed = conn.prepareStatement(
                """
                SELECT task_id, workflow_id, run_id, scheduled_event_id, activity_type, activity_id,
                       input_json::text, attempt, max_attempts, start_to_close_timeout_ms, heartbeat_timeout_ms
                FROM task_queues
                WHERE namespace = ? AND task_queue = ? AND task_type = 'ACTIVITY'
                  AND status = 'PENDING' AND visible_at <= NOW()
                ORDER BY created_at ASC
                LIMIT 1
                FOR UPDATE SKIP LOCKED
                """.trimIndent()
            ).use { ps ->
                ps.setString(1, namespace)
                ps.setString(2, taskQueue)
                ps.executeQuery().use { rs ->
                    if (!rs.next()) return@inTransaction null
                    val hb = rs.getObject("heartbeat_timeout_ms")?.let { (it as Number).toLong() }
                    ClaimedActivityTaskRow(
                        taskId = rs.getObject("task_id", UUID::class.java),
                        workflowId = rs.getString("workflow_id"),
                        runId = rs.getObject("run_id", UUID::class.java),
                        scheduledEventId = rs.getLong("scheduled_event_id"),
                        activityType = rs.getString("activity_type"),
                        activityId = rs.getString("activity_id"),
                        inputJson = rs.getString("input_json"),
                        attempt = rs.getInt("attempt"),
                        maxAttempts = rs.getInt("max_attempts"),
                        startToCloseTimeoutMs = rs.getLong("start_to_close_timeout_ms"),
                        heartbeatTimeoutMs = hb
                    )
                }
            }

            val effectiveLeaseMs = claimed.heartbeatTimeoutMs?.coerceAtMost(claimed.startToCloseTimeoutMs)
                ?: claimed.startToCloseTimeoutMs
            val leaseExpiresAt = Instant.now().plusMillis(effectiveLeaseMs.coerceAtLeast(200L))

            conn.prepareStatement(
                """
                UPDATE task_queues
                SET status = 'LEASED', worker_id = ?, lease_expires_at = ?, last_heartbeat_at = NOW(), updated_at = NOW()
                WHERE task_id = ?
                """.trimIndent()
            ).use { ps ->
                ps.setString(1, workerId)
                ps.setTimestamp(2, Timestamp.from(leaseExpiresAt))
                ps.setObject(3, claimed.taskId)
                ps.executeUpdate()
            }

            val idempotencyKey = "${claimed.workflowId}:${claimed.runId}:${claimed.scheduledEventId}"
            ActivityTaskPayload(
                taskId = claimed.taskId.toString(),
                workflowId = claimed.workflowId,
                runId = claimed.runId.toString(),
                scheduledEventId = claimed.scheduledEventId,
                activityId = claimed.activityId,
                activityType = claimed.activityType,
                input = json.parseToJsonElement(claimed.inputJson),
                attempt = claimed.attempt,
                maxAttempts = claimed.maxAttempts,
                idempotencyKey = idempotencyKey,
                startToCloseTimeoutMs = claimed.startToCloseTimeoutMs,
                heartbeatTimeoutMs = claimed.heartbeatTimeoutMs
            )
        }
    }

    private fun requireValidPoll(req: PollTaskRequest) {
        if (req.taskQueue.isBlank() || req.workerId.isBlank()) {
            throw ChronosDomainException("INVALID_ARGUMENT", "taskQueue and workerId are required", 400)
        }
    }

    private data class ClaimedWorkflowTaskRow(
        val taskId: UUID,
        val shardId: Int,
        val workflowId: String,
        val runId: UUID,
        val scheduledEventId: Long,
        val attempt: Int,
        val timeoutMs: Long
    )

    private data class ClaimedActivityTaskRow(
        val taskId: UUID,
        val workflowId: String,
        val runId: UUID,
        val scheduledEventId: Long,
        val activityType: String,
        val activityId: String,
        val inputJson: String,
        val attempt: Int,
        val maxAttempts: Int,
        val startToCloseTimeoutMs: Long,
        val heartbeatTimeoutMs: Long?
    )
}
