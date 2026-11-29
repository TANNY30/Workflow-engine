package com.chronos.db

import com.chronos.auth.ApiKeyHasher
import com.chronos.config.AppConfig
import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import org.flywaydb.core.Flyway
import org.slf4j.LoggerFactory
import java.sql.Connection
import java.util.UUID
import javax.sql.DataSource

class DatabaseFactory(private val config: AppConfig) {
    private val logger = LoggerFactory.getLogger(DatabaseFactory::class.java)
    val dataSource: HikariDataSource

    init {
        dataSource = connectWithRetry(maxAttempts = 12, initialDelayMs = 1500L)
        runMigrations(dataSource)
        bootstrapApiKey()
    }

    private fun connectWithRetry(maxAttempts: Int, initialDelayMs: Long): HikariDataSource {
        var lastError: Throwable? = null
        var delayMs = initialDelayMs
        for (attempt in 1..maxAttempts) {
            try {
                val hikari = HikariConfig().apply {
                    jdbcUrl = config.databaseUrl
                    username = config.databaseUser
                    password = config.databasePassword
                    driverClassName = "org.postgresql.Driver"
                    maximumPoolSize = config.maxPoolSize
                    minimumIdle = 2
                    connectionTimeout = 10_000
                    idleTimeout = 300_000
                    maxLifetime = 900_000
                    isAutoCommit = false
                    transactionIsolation = "TRANSACTION_READ_COMMITTED"
                    validate()
                }
                return HikariDataSource(hikari)
            } catch (ex: Throwable) {
                lastError = ex
                logger.warn(
                    "Database connection attempt {}/{} failed ({}). Retrying in {}ms...",
                    attempt, maxAttempts, ex.message, delayMs
                )
                if (attempt < maxAttempts) {
                    Thread.sleep(delayMs)
                    delayMs = (delayMs * 2).coerceAtMost(10_000L)
                }
            }
        }
        throw IllegalStateException("Failed to connect to PostgreSQL after $maxAttempts attempts", lastError)
    }

    private fun runMigrations(ds: DataSource) {
        logger.info("Running Flyway database migrations...")
        val flyway = Flyway.configure()
            .dataSource(ds)
            .locations("classpath:db/migration")
            .baselineOnMigrate(true)
            .load()
        val result = flyway.migrate()
        logger.info("Flyway applied {} migrations (current version: {})", result.migrationsExecuted, result.targetSchemaVersion)
    }

    private fun bootstrapApiKey() {
        val hash = ApiKeyHasher.sha256(config.bootstrapApiKey)
        inTransaction { conn ->
            conn.prepareStatement(
                """
                INSERT INTO api_keys (key_id, key_hash, namespace, role, description, active)
                VALUES (?, ?, ?, 'ADMIN', 'Bootstrap admin key from environment', TRUE)
                ON CONFLICT (key_hash) DO NOTHING
                """.trimIndent()
            ).use { ps ->
                ps.setObject(1, UUID.randomUUID())
                ps.setString(2, hash)
                ps.setString(3, config.defaultNamespace)
                ps.executeUpdate()
            }
        }
    }

    fun <T> inTransaction(block: (Connection) -> T): T {
        dataSource.connection.use { conn ->
            val prevAutoCommit = conn.autoCommit
            conn.autoCommit = false
            try {
                val result = block(conn)
                conn.commit()
                return result
            } catch (ex: Throwable) {
                runCatching { conn.rollback() }
                throw ex
            } finally {
                runCatching { conn.autoCommit = prevAutoCommit }
            }
        }
    }

    fun isHealthy(): Boolean = runCatching {
        dataSource.connection.use { conn ->
            conn.createStatement().use { st ->
                st.executeQuery("SELECT 1").use { rs -> rs.next() }
            }
        }
    }.getOrDefault(false)

    fun close() {
        dataSource.close()
    }
}
