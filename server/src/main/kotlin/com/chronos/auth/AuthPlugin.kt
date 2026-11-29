package com.chronos.auth

import com.chronos.db.DatabaseFactory
import io.ktor.http.HttpStatusCode
import io.ktor.server.application.ApplicationCall
import io.ktor.server.application.createRouteScopedPlugin
import io.ktor.server.response.respond
import io.ktor.util.AttributeKey
import com.chronos.model.ApiError
import java.security.MessageDigest

object ApiKeyHasher {
    fun sha256(raw: String): String {
        val digest = MessageDigest.getInstance("SHA-256")
        return digest.digest(raw.toByteArray(Charsets.UTF_8))
            .joinToString("") { "%02x".format(it) }
    }
}

data class AuthPrincipal(
    val keyHashPrefix: String,
    val namespace: String,
    val role: String
)

val AuthPrincipalKey = AttributeKey<AuthPrincipal>("ChronosAuthPrincipal")

fun ApplicationCall.principalOrThrow(): AuthPrincipal =
    attributes[AuthPrincipalKey]

class AuthService(private val db: DatabaseFactory) {
    fun authenticate(rawKey: String?): AuthPrincipal? {
        if (rawKey.isNullOrBlank()) return null
        val hash = ApiKeyHasher.sha256(rawKey.trim())
        return db.inTransaction { conn ->
            conn.prepareStatement(
                "SELECT namespace, role FROM api_keys WHERE key_hash = ? AND active = TRUE"
            ).use { ps ->
                ps.setString(1, hash)
                ps.executeQuery().use { rs ->
                    if (rs.next()) {
                        AuthPrincipal(
                            keyHashPrefix = hash.take(12),
                            namespace = rs.getString("namespace"),
                            role = rs.getString("role")
                        )
                    } else null
                }
            }
        }
    }

    fun audit(namespace: String, actor: String, action: String, resourceId: String, detailsJson: String = "{}") {
        runCatching {
            db.inTransaction { conn ->
                conn.prepareStatement(
                    """
                    INSERT INTO audit_logs (namespace, actor, action, resource_id, details)
                    VALUES (?, ?, ?, ?, ?::jsonb)
                    """.trimIndent()
                ).use { ps ->
                    ps.setString(1, namespace)
                    ps.setString(2, actor)
                    ps.setString(3, action)
                    ps.setString(4, resourceId)
                    ps.setString(5, detailsJson)
                    ps.executeUpdate()
                }
            }
        }
    }
}

class ApiKeyAuthConfig {
    lateinit var authService: AuthService
    var allowedRoles: Set<String> = setOf("ADMIN", "WORKER", "CLIENT")
}

val ApiKeyAuthPlugin = createRouteScopedPlugin("ApiKeyAuthPlugin", ::ApiKeyAuthConfig) {
    val authService = pluginConfig.authService
    val allowedRoles = pluginConfig.allowedRoles

    onCall { call ->
        val authHeader = call.request.headers["Authorization"]
        val apiKeyHeader = call.request.headers["X-API-Key"]
        val token = when {
            !apiKeyHeader.isNullOrBlank() -> apiKeyHeader.trim()
            authHeader != null && authHeader.startsWith("Bearer ", ignoreCase = true) ->
                authHeader.substring(7).trim()
            else -> null
        }

        val principal = authService.authenticate(token)
        if (principal == null) {
            call.respond(
                HttpStatusCode.Unauthorized,
                ApiError(code = "UNAUTHORIZED", message = "Missing or invalid API key.")
            )
            return@onCall
        }
        if (principal.role !in allowedRoles) {
            call.respond(
                HttpStatusCode.Forbidden,
                ApiError(code = "FORBIDDEN", message = "Role '${principal.role}' is not permitted for this operation.")
            )
            return@onCall
        }

        call.attributes.put(AuthPrincipalKey, principal)
    }
}
