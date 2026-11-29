package com.chronos

import com.chronos.a2a.A2AService
import com.chronos.api.configureRouting
import com.chronos.auth.AuthService
import com.chronos.config.AppConfig
import com.chronos.db.DatabaseFactory
import com.chronos.engine.ChronosDomainException
import com.chronos.engine.HistoryService
import com.chronos.engine.MatchingService
import com.chronos.engine.ShardRouter
import com.chronos.engine.TimerProcessor
import com.chronos.ledger.LedgerService
import com.chronos.model.ApiError
import io.ktor.http.HttpHeaders
import io.ktor.http.HttpMethod
import io.ktor.http.HttpStatusCode
import io.ktor.serialization.kotlinx.json.json
import io.ktor.server.application.*
import io.ktor.server.engine.embeddedServer
import io.ktor.server.metrics.micrometer.MicrometerMetrics
import io.ktor.server.netty.Netty
import io.ktor.server.plugins.BadRequestException
import io.ktor.server.plugins.callloging.CallLogging
import io.ktor.server.plugins.contentnegotiation.ContentNegotiation
import io.ktor.server.plugins.cors.routing.CORS
import io.ktor.server.plugins.statuspages.StatusPages
import io.ktor.server.response.respond
import io.micrometer.prometheusmetrics.PrometheusConfig
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry
import kotlinx.serialization.json.Json
import org.slf4j.LoggerFactory
import org.slf4j.event.Level

fun main() {
    val config = AppConfig.fromEnv()
    val logger = LoggerFactory.getLogger("com.chronos.Application")
    logger.info("Starting Chronos Durable Workflow Engine on {}:{} (shards={})", config.host, config.port, config.numShards)

    val server = embeddedServer(Netty, host = config.host, port = config.port) {
        chronosModule(config)
    }
    Runtime.getRuntime().addShutdownHook(Thread {
        logger.info("Received shutdown signal; stopping Chronos server gracefully...")
        server.stop(1000, 5000)
    })
    server.start(wait = true)
}

fun Application.chronosModule(config: AppConfig, startBackgroundProcessors: Boolean = true) {
    val logger = LoggerFactory.getLogger("com.chronos.Module")
    val prometheusRegistry = PrometheusMeterRegistry(PrometheusConfig.DEFAULT)
    val db = DatabaseFactory(config)
    val authService = AuthService(db)
    val shardRouter = ShardRouter(config.numShards)
    val historyService = HistoryService(db, shardRouter, config, prometheusRegistry)
    val matchingService = MatchingService(db, historyService, config, prometheusRegistry)
    val timerProcessor = TimerProcessor(db, historyService, config, prometheusRegistry)
    val ledgerService = LedgerService(db)
    val a2aService = A2AService(db)

    install(ContentNegotiation) {
        json(Json {
            prettyPrint = false
            ignoreUnknownKeys = true
            encodeDefaults = true
        })
    }

    install(CallLogging) {
        level = Level.INFO
    }

    install(MicrometerMetrics) {
        registry = prometheusRegistry
    }

    install(CORS) {
        allowMethod(HttpMethod.Get)
        allowMethod(HttpMethod.Post)
        allowMethod(HttpMethod.Options)
        allowHeader(HttpHeaders.Authorization)
        allowHeader(HttpHeaders.ContentType)
        allowHeader("X-API-Key")
        anyHost()
    }

    install(StatusPages) {
        exception<ChronosDomainException> { call, cause ->
            call.respond(
                HttpStatusCode.fromValue(cause.httpStatus),
                ApiError(code = cause.code, message = cause.message)
            )
        }
        exception<BadRequestException> { call, cause ->
            call.respond(
                HttpStatusCode.BadRequest,
                ApiError(code = "BAD_REQUEST", message = cause.message ?: "Malformed JSON payload")
            )
        }
        exception<IllegalArgumentException> { call, cause ->
            call.respond(
                HttpStatusCode.BadRequest,
                ApiError(code = "INVALID_ARGUMENT", message = cause.message ?: "Invalid argument")
            )
        }
        exception<Throwable> { call, cause ->
            logger.error("Unhandled exception while processing request", cause)
            call.respond(
                HttpStatusCode.InternalServerError,
                ApiError(code = "INTERNAL_ERROR", message = "An unexpected server error occurred")
            )
        }
    }

    configureRouting(
        db = db,
        authService = authService,
        historyService = historyService,
        matchingService = matchingService,
        ledgerService = ledgerService,
        a2aService = a2aService,
        prometheusRegistry = prometheusRegistry
    )

    if (startBackgroundProcessors) {
        timerProcessor.start()
    }

    environment.monitor.subscribe(ApplicationStopped) {
        timerProcessor.stop()
        db.close()
    }
}
