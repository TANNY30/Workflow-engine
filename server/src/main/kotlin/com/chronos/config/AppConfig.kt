package com.chronos.config

data class AppConfig(
    val host: String,
    val port: Int,
    val databaseUrl: String,
    val databaseUser: String,
    val databasePassword: String,
    val defaultNamespace: String,
    val bootstrapApiKey: String,
    val numShards: Int,
    val pollTimeoutMs: Long,
    val timerPollIntervalMs: Long,
    val reaperIntervalMs: Long,
    val workflowTaskLeaseMs: Long,
    val maxPoolSize: Int
) {
    companion object {
        fun fromEnv(env: Map<String, String> = System.getenv()): AppConfig {
            val host = env["SERVER_HOST"]?.takeIf { it.isNotBlank() } ?: "0.0.0.0"
            val port = (env["PORT"] ?: env["SERVER_PORT"])?.toIntOrNull() ?: 8080
            val databaseUrl = env["DATABASE_URL"]?.takeIf { it.isNotBlank() }
                ?: "jdbc:postgresql://${env["POSTGRES_HOST"] ?: "127.0.0.1"}:${env["POSTGRES_PORT"] ?: "5432"}/${env["POSTGRES_DB"] ?: "chronos"}"
            val databaseUser = env["POSTGRES_USER"]?.takeIf { it.isNotBlank() } ?: "chronos"
            val databasePassword = env["POSTGRES_PASSWORD"] ?: ""
            val defaultNamespace = env["CHRONOS_NAMESPACE"]?.takeIf { it.isNotBlank() } ?: "default"
            val bootstrapApiKey = env["CHRONOS_API_KEY"]?.takeIf { it.isNotBlank() }
                ?: throw IllegalStateException("CHRONOS_API_KEY environment variable must be set (never hardcode secrets).")
            val numShards = (env["CHRONOS_NUM_SHARDS"]?.toIntOrNull() ?: 64).coerceIn(1, 1024)
            val pollTimeoutMs = (env["CHRONOS_POLL_TIMEOUT_MS"]?.toLongOrNull() ?: 2000L).coerceIn(50L, 30_000L)
            val timerPollIntervalMs = (env["CHRONOS_TIMER_POLL_INTERVAL_MS"]?.toLongOrNull() ?: 100L).coerceIn(25L, 5_000L)
            val reaperIntervalMs = (env["CHRONOS_REAPER_INTERVAL_MS"]?.toLongOrNull() ?: 250L).coerceIn(50L, 10_000L)
            val workflowTaskLeaseMs = (env["CHRONOS_WORKFLOW_TASK_LEASE_MS"]?.toLongOrNull() ?: 10_000L).coerceIn(500L, 120_000L)
            val maxPoolSize = (env["DB_MAX_POOL_SIZE"]?.toIntOrNull() ?: 20).coerceIn(2, 100)

            return AppConfig(
                host = host,
                port = port,
                databaseUrl = databaseUrl,
                databaseUser = databaseUser,
                databasePassword = databasePassword,
                defaultNamespace = defaultNamespace,
                bootstrapApiKey = bootstrapApiKey,
                numShards = numShards,
                pollTimeoutMs = pollTimeoutMs,
                timerPollIntervalMs = timerPollIntervalMs,
                reaperIntervalMs = reaperIntervalMs,
                workflowTaskLeaseMs = workflowTaskLeaseMs,
                maxPoolSize = maxPoolSize
            )
        }
    }
}
