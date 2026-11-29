package com.chronos.model

import kotlinx.serialization.Serializable
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonObject

@Serializable
data class ApiError(
    val code: String,
    val message: String,
    val details: Map<String, String> = emptyMap()
)

@Serializable
data class RetryPolicy(
    val initialIntervalMs: Long = 200L,
    val backoffCoefficient: Double = 2.0,
    val maxIntervalMs: Long = 10_000L,
    val maxAttempts: Int = 5,
    val nonRetryableErrorTypes: List<String> = emptyList()
)

@Serializable
data class StartWorkflowRequest(
    val workflowId: String,
    val workflowType: String,
    val taskQueue: String,
    val input: JsonElement = JsonObject(emptyMap()),
    val executionTimeoutMs: Long? = null,
    val idReusePolicy: String = "ALLOW_IF_NOT_RUNNING" // ALLOW_IF_NOT_RUNNING | REJECT_DUPLICATE
)

@Serializable
data class StartWorkflowResponse(
    val workflowId: String,
    val runId: String,
    val shardId: Int,
    val status: String,
    val alreadyRunning: Boolean = false
)

@Serializable
data class SignalWorkflowRequest(
    val signalName: String,
    val payload: JsonElement = JsonObject(emptyMap())
)

@Serializable
data class WorkflowExecutionDTO(
    val namespace: String,
    val workflowId: String,
    val runId: String,
    val shardId: Int,
    val workflowType: String,
    val taskQueue: String,
    val status: String,
    val input: JsonElement,
    val result: JsonElement? = null,
    val error: JsonElement? = null,
    val nextEventId: Long,
    val createdAt: String,
    val updatedAt: String,
    val completedAt: String? = null
)

@Serializable
data class HistoryEventDTO(
    val eventId: Long,
    val eventType: String,
    val payload: JsonElement,
    val createdAt: String
)

@Serializable
data class WorkflowHistoryResponse(
    val workflowId: String,
    val runId: String,
    val status: String,
    val events: List<HistoryEventDTO>
)

@Serializable
data class PollTaskRequest(
    val taskQueue: String,
    val workerId: String,
    val timeoutMs: Long? = null
)

@Serializable
data class WorkflowTaskPayload(
    val taskId: String,
    val workflowId: String,
    val runId: String,
    val workflowType: String,
    val shardId: Int,
    val scheduledEventId: Long,
    val startedEventId: Long,
    val attempt: Int,
    val history: List<HistoryEventDTO>
)

@Serializable
data class PollWorkflowTaskResponse(
    val task: WorkflowTaskPayload? = null
)

@Serializable
data class ActivityTaskPayload(
    val taskId: String,
    val workflowId: String,
    val runId: String,
    val scheduledEventId: Long,
    val activityId: String,
    val activityType: String,
    val input: JsonElement,
    val attempt: Int,
    val maxAttempts: Int,
    val idempotencyKey: String,
    val startToCloseTimeoutMs: Long,
    val heartbeatTimeoutMs: Long? = null
)

@Serializable
data class PollActivityTaskResponse(
    val task: ActivityTaskPayload? = null
)

@Serializable
data class WorkflowCommand(
    val commandType: String, // SCHEDULE_ACTIVITY_TASK, START_TIMER, COMPLETE_WORKFLOW_EXECUTION, FAIL_WORKFLOW_EXECUTION
    val activityId: String? = null,
    val activityType: String? = null,
    val taskQueue: String? = null,
    val input: JsonElement? = null,
    val startToCloseTimeoutMs: Long? = null,
    val heartbeatTimeoutMs: Long? = null,
    val retryPolicy: RetryPolicy? = null,
    val timerId: String? = null,
    val durationMs: Long? = null,
    val result: JsonElement? = null,
    val errorType: String? = null,
    val errorMessage: String? = null
)

@Serializable
data class RespondWorkflowTaskCompletedRequest(
    val taskId: String,
    val workerId: String,
    val commands: List<WorkflowCommand>
)

@Serializable
data class RespondWorkflowTaskFailedRequest(
    val taskId: String,
    val workerId: String,
    val errorType: String,
    val errorMessage: String,
    val nonDeterministic: Boolean = false
)

@Serializable
data class RespondActivityTaskCompletedRequest(
    val taskId: String,
    val workerId: String,
    val result: JsonElement = JsonObject(emptyMap())
)

@Serializable
data class RespondActivityTaskFailedRequest(
    val taskId: String,
    val workerId: String,
    val errorType: String,
    val errorMessage: String,
    val nonRetryable: Boolean = false
)

@Serializable
data class ActivityHeartbeatRequest(
    val taskId: String,
    val workerId: String,
    val details: JsonElement? = null
)

@Serializable
data class CreateAccountRequest(
    val accountId: String,
    val ownerName: String,
    val currency: String = "USD",
    val initialBalanceCents: Long
)

@Serializable
data class AccountDTO(
    val accountId: String,
    val ownerName: String,
    val currency: String,
    val balanceCents: Long,
    val version: Long,
    val updatedAt: String
)

@Serializable
data class InitiateTransferRequest(
    val transferId: String,
    val workflowId: String,
    val fromAccountId: String,
    val toAccountId: String,
    val amountCents: Long,
    val currency: String = "USD"
)

@Serializable
data class PostLedgerEntryRequest(
    val transferId: String,
    val accountId: String,
    val direction: String, // DEBIT or CREDIT
    val amountCents: Long,
    val idempotencyKey: String,
    val description: String = ""
)

@Serializable
data class UpdateTransferStatusRequest(
    val status: String,
    val failureReason: String? = null
)

@Serializable
data class LedgerEntryDTO(
    val entryId: String,
    val transferId: String,
    val accountId: String,
    val direction: String,
    val amountCents: Long,
    val idempotencyKey: String,
    val description: String,
    val alreadyExisted: Boolean = false,
    val newBalanceCents: Long,
    val createdAt: String
)

@Serializable
data class LedgerTransferDTO(
    val transferId: String,
    val workflowId: String,
    val fromAccountId: String,
    val toAccountId: String,
    val amountCents: Long,
    val currency: String,
    val status: String,
    val failureReason: String? = null,
    val createdAt: String,
    val updatedAt: String
)

@Serializable
data class A2ACheckpointRequest(
    val taskId: String,
    val workflowId: String,
    val agentName: String,
    val stepName: String,
    val status: String,
    val idempotencyKey: String,
    val input: JsonElement = JsonObject(emptyMap()),
    val artifact: JsonElement? = null
)

@Serializable
data class A2ATaskDTO(
    val taskId: String,
    val workflowId: String,
    val agentName: String,
    val stepName: String,
    val status: String,
    val idempotencyKey: String,
    val input: JsonElement,
    val artifact: JsonElement? = null,
    val alreadyExisted: Boolean = false,
    val updatedAt: String
)
