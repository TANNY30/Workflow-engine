package com.chronos.api

import com.chronos.a2a.A2AService
import com.chronos.auth.ApiKeyAuthPlugin
import com.chronos.auth.AuthService
import com.chronos.auth.principalOrThrow
import com.chronos.db.DatabaseFactory
import com.chronos.engine.ChronosDomainException
import com.chronos.engine.HistoryService
import com.chronos.engine.MatchingService
import com.chronos.ledger.LedgerService
import com.chronos.model.*
import io.ktor.http.ContentType
import io.ktor.http.HttpStatusCode
import io.ktor.server.application.*
import io.ktor.server.http.content.*
import io.ktor.server.request.receive
import io.ktor.server.response.*
import io.ktor.server.routing.*
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put

fun Application.configureRouting(
    db: DatabaseFactory,
    authService: AuthService,
    historyService: HistoryService,
    matchingService: MatchingService,
    ledgerService: LedgerService,
    a2aService: A2AService,
    prometheusRegistry: PrometheusMeterRegistry
) {
    routing {
        // Static Web Inspector UI (accessible & responsive)
        staticResources("/", "static", index = "index.html")

        // Unauthenticated liveness, readiness, and Prometheus metrics endpoints
        get("/healthz") {
            call.respond(HttpStatusCode.OK, buildJsonObject { put("status", "ok") })
        }

        get("/readyz") {
            if (db.isHealthy()) {
                call.respond(HttpStatusCode.OK, buildJsonObject { put("status", "ready"); put("database", "up") })
            } else {
                call.respond(
                    HttpStatusCode.ServiceUnavailable,
                    ApiError(code = "DB_UNAVAILABLE", message = "Database readiness check failed")
                )
            }
        }

        get("/metrics") {
            call.respondText(prometheusRegistry.scrape(), ContentType.Text.Plain)
        }

        // Authenticated API v1
        route("/api/v1") {
            install(ApiKeyAuthPlugin) {
                this.authService = authService
                this.allowedRoles = setOf("ADMIN", "WORKER", "CLIENT")
            }

            // --- Workflow Client API ---
            route("/workflows") {
                post {
                    val principal = call.principalOrThrow()
                    val req = call.receive<StartWorkflowRequest>()
                    val res = historyService.startWorkflow(principal.namespace, req)
                    authService.audit(principal.namespace, principal.keyHashPrefix, "START_WORKFLOW", req.workflowId)
                    call.respond(HttpStatusCode.Created, res)
                }

                get {
                    val principal = call.principalOrThrow()
                    val status = call.request.queryParameters["status"]
                    val limit = call.request.queryParameters["limit"]?.toIntOrNull() ?: 50
                    call.respond(historyService.listWorkflows(principal.namespace, status, limit))
                }

                get("/{workflowId}") {
                    val principal = call.principalOrThrow()
                    val workflowId = call.parameters["workflowId"]
                        ?: throw ChronosDomainException("INVALID_ARGUMENT", "Missing workflowId", 400)
                    val runId = call.request.queryParameters["runId"]
                    call.respond(historyService.getWorkflow(principal.namespace, workflowId, runId))
                }

                get("/{workflowId}/history") {
                    val principal = call.principalOrThrow()
                    val workflowId = call.parameters["workflowId"]
                        ?: throw ChronosDomainException("INVALID_ARGUMENT", "Missing workflowId", 400)
                    val runId = call.request.queryParameters["runId"]
                    call.respond(historyService.getHistory(principal.namespace, workflowId, runId))
                }

                post("/{workflowId}/signal") {
                    val principal = call.principalOrThrow()
                    val workflowId = call.parameters["workflowId"]
                        ?: throw ChronosDomainException("INVALID_ARGUMENT", "Missing workflowId", 400)
                    val req = call.receive<SignalWorkflowRequest>()
                    historyService.signalWorkflow(principal.namespace, workflowId, req)
                    authService.audit(principal.namespace, principal.keyHashPrefix, "SIGNAL_WORKFLOW", workflowId)
                    call.respond(HttpStatusCode.Accepted, buildJsonObject { put("signaled", true) })
                }

                post("/{workflowId}/cancel") {
                    val principal = call.principalOrThrow()
                    val workflowId = call.parameters["workflowId"]
                        ?: throw ChronosDomainException("INVALID_ARGUMENT", "Missing workflowId", 400)
                    historyService.cancelWorkflow(principal.namespace, workflowId)
                    authService.audit(principal.namespace, principal.keyHashPrefix, "CANCEL_WORKFLOW", workflowId)
                    call.respond(HttpStatusCode.OK, buildJsonObject { put("canceled", true) })
                }
            }

            // --- Worker Polling & Completion API ---
            route("/workers") {
                post("/workflow-tasks/poll") {
                    val principal = call.principalOrThrow()
                    val req = call.receive<PollTaskRequest>()
                    call.respond(matchingService.pollWorkflowTask(principal.namespace, req))
                }

                post("/workflow-tasks/complete") {
                    val principal = call.principalOrThrow()
                    val req = call.receive<RespondWorkflowTaskCompletedRequest>()
                    historyService.respondWorkflowTaskCompleted(principal.namespace, req)
                    call.respond(HttpStatusCode.OK, buildJsonObject { put("accepted", true) })
                }

                post("/workflow-tasks/fail") {
                    val principal = call.principalOrThrow()
                    val req = call.receive<RespondWorkflowTaskFailedRequest>()
                    historyService.respondWorkflowTaskFailed(principal.namespace, req)
                    call.respond(HttpStatusCode.OK, buildJsonObject { put("recorded", true) })
                }

                post("/activity-tasks/poll") {
                    val principal = call.principalOrThrow()
                    val req = call.receive<PollTaskRequest>()
                    call.respond(matchingService.pollActivityTask(principal.namespace, req))
                }

                post("/activity-tasks/complete") {
                    val principal = call.principalOrThrow()
                    val req = call.receive<RespondActivityTaskCompletedRequest>()
                    historyService.respondActivityTaskCompleted(principal.namespace, req)
                    call.respond(HttpStatusCode.OK, buildJsonObject { put("accepted", true) })
                }

                post("/activity-tasks/fail") {
                    val principal = call.principalOrThrow()
                    val req = call.receive<RespondActivityTaskFailedRequest>()
                    historyService.respondActivityTaskFailed(principal.namespace, req)
                    call.respond(HttpStatusCode.OK, buildJsonObject { put("recorded", true) })
                }

                post("/activity-tasks/heartbeat") {
                    val principal = call.principalOrThrow()
                    val req = call.receive<ActivityHeartbeatRequest>()
                    matchingService.recordActivityHeartbeat(principal.namespace, req)
                    call.respond(HttpStatusCode.OK, buildJsonObject { put("heartbeatAck", true) })
                }
            }

            // --- Double-Entry Ledger API (Money-Transfer Saga Demo) ---
            route("/ledger") {
                post("/accounts") {
                    val req = call.receive<CreateAccountRequest>()
                    call.respond(HttpStatusCode.Created, ledgerService.createOrGetAccount(req))
                }

                get("/accounts") {
                    call.respond(ledgerService.listAccounts())
                }

                get("/accounts/{accountId}") {
                    val accountId = call.parameters["accountId"]
                        ?: throw ChronosDomainException("INVALID_ARGUMENT", "Missing accountId", 400)
                    call.respond(ledgerService.getAccount(accountId))
                }

                post("/transfers") {
                    val req = call.receive<InitiateTransferRequest>()
                    call.respond(HttpStatusCode.Created, ledgerService.initiateTransfer(req))
                }

                get("/transfers") {
                    val limit = call.request.queryParameters["limit"]?.toIntOrNull() ?: 50
                    call.respond(ledgerService.listTransfers(limit))
                }

                get("/transfers/{transferId}") {
                    val transferId = call.parameters["transferId"]
                        ?: throw ChronosDomainException("INVALID_ARGUMENT", "Missing transferId", 400)
                    call.respond(ledgerService.getTransfer(transferId))
                }

                post("/transfers/{transferId}/status") {
                    val transferId = call.parameters["transferId"]
                        ?: throw ChronosDomainException("INVALID_ARGUMENT", "Missing transferId", 400)
                    val req = call.receive<UpdateTransferStatusRequest>()
                    call.respond(ledgerService.updateTransferStatus(transferId, req))
                }

                post("/entries") {
                    val req = call.receive<PostLedgerEntryRequest>()
                    call.respond(HttpStatusCode.Created, ledgerService.postEntry(req))
                }

                get("/entries") {
                    val transferId = call.request.queryParameters["transferId"]
                    val limit = call.request.queryParameters["limit"]?.toIntOrNull() ?: 100
                    call.respond(ledgerService.listEntries(transferId, limit))
                }
            }

            // --- A2A Multi-Agent Durable Checkpoints API ---
            route("/a2a") {
                post("/checkpoints") {
                    val req = call.receive<A2ACheckpointRequest>()
                    call.respond(HttpStatusCode.Created, a2aService.recordCheckpoint(req))
                }

                get("/tasks") {
                    val workflowId = call.request.queryParameters["workflowId"]
                    val limit = call.request.queryParameters["limit"]?.toIntOrNull() ?: 100
                    call.respond(a2aService.listTasks(workflowId, limit))
                }
            }
        }
    }
}
