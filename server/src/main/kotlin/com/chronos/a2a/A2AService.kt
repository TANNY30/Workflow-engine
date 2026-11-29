package com.chronos.a2a

import com.chronos.db.DatabaseFactory
import com.chronos.engine.ChronosDomainException
import com.chronos.model.A2ACheckpointRequest
import com.chronos.model.A2ATaskDTO
import kotlinx.serialization.encodeToString
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonElement

/**
 * Durable idempotent checkpoint store for A2A (Agent-to-Agent) multi-agent task executions.
 */
class A2AService(private val db: DatabaseFactory) {
    private val json = Json { ignoreUnknownKeys = true }

    fun recordCheckpoint(req: A2ACheckpointRequest): A2ATaskDTO {
        if (req.taskId.isBlank() || req.workflowId.isBlank() || req.idempotencyKey.isBlank()) {
            throw ChronosDomainException("INVALID_ARGUMENT", "taskId, workflowId, and idempotencyKey are required", 400)
        }
        val status = req.status.uppercase()
        if (status !in setOf("PENDING", "RUNNING", "COMPLETED", "FAILED")) {
            throw ChronosDomainException("INVALID_STATUS", "Invalid A2A task status '$status'", 400)
        }

        return db.inTransaction { conn ->
            conn.prepareStatement("SELECT * FROM a2a_tasks WHERE idempotency_key = ?").use { ps ->
                ps.setString(1, req.idempotencyKey)
                ps.executeQuery().use { rs ->
                    if (rs.next()) {
                        return@inTransaction mapRow(rs, alreadyExisted = true)
                    }
                }
            }

            val inputStr = json.encodeToString(JsonElement.serializer(), req.input)
            val artifactStr = req.artifact?.let { json.encodeToString(JsonElement.serializer(), it) }
            conn.prepareStatement(
                """
                INSERT INTO a2a_tasks (task_id, workflow_id, agent_name, step_name, status, idempotency_key, input_json, artifact_json)
                VALUES (?, ?, ?, ?, ?, ?, ?::jsonb, ?::jsonb)
                """.trimIndent()
            ).use { ps ->
                ps.setString(1, req.taskId)
                ps.setString(2, req.workflowId)
                ps.setString(3, req.agentName)
                ps.setString(4, req.stepName)
                ps.setString(5, status)
                ps.setString(6, req.idempotencyKey)
                ps.setString(7, inputStr)
                if (artifactStr != null) ps.setString(8, artifactStr) else ps.setNull(8, java.sql.Types.VARCHAR)
                ps.executeUpdate()
            }

            conn.prepareStatement("SELECT * FROM a2a_tasks WHERE task_id = ?").use { ps ->
                ps.setString(1, req.taskId)
                ps.executeQuery().use { rs ->
                    rs.next()
                    mapRow(rs, alreadyExisted = false)
                }
            }
        }
    }

    fun listTasks(workflowId: String? = null, limit: Int = 100): List<A2ATaskDTO> = db.inTransaction { conn ->
        val sql = if (!workflowId.isNullOrBlank()) {
            "SELECT * FROM a2a_tasks WHERE workflow_id = ? ORDER BY created_at ASC"
        } else {
            "SELECT * FROM a2a_tasks ORDER BY created_at DESC LIMIT ?"
        }
        conn.prepareStatement(sql).use { ps ->
            if (!workflowId.isNullOrBlank()) ps.setString(1, workflowId) else ps.setInt(1, limit.coerceIn(1, 300))
            ps.executeQuery().use { rs ->
                val list = mutableListOf<A2ATaskDTO>()
                while (rs.next()) {
                    list.add(mapRow(rs, alreadyExisted = false))
                }
                list
            }
        }
    }

    private fun mapRow(rs: java.sql.ResultSet, alreadyExisted: Boolean) = A2ATaskDTO(
        taskId = rs.getString("task_id"),
        workflowId = rs.getString("workflow_id"),
        agentName = rs.getString("agent_name"),
        stepName = rs.getString("step_name"),
        status = rs.getString("status"),
        idempotencyKey = rs.getString("idempotency_key"),
        input = json.parseToJsonElement(rs.getString("input_json")),
        artifact = rs.getString("artifact_json")?.let { json.parseToJsonElement(it) },
        alreadyExisted = alreadyExisted,
        updatedAt = rs.getTimestamp("updated_at").toInstant().toString()
    )
}
