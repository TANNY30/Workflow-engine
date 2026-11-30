"""Standalone Remote A2A (Agent-to-Agent) Protocol HTTP Server.

Run one independent process / Cloud Run service per agent persona:
    AGENT_NAME=research-agent        PORT=9001 python -m demos.a2a_runner.agent_server
    AGENT_NAME=risk-compliance-agent PORT=9002 python -m demos.a2a_runner.agent_server
    AGENT_NAME=reviewer-agent        PORT=9003 python -m demos.a2a_runner.agent_server

Exposes:
    GET  /.well-known/agent.json  -> Standard A2A AgentCard for dynamic discovery
    POST /                        -> Standard A2A JSON-RPC 2.0 (`tasks/send`, `tasks/get`)
    GET  /healthz, /readyz        -> Liveness & readiness probes
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

from demos.a2a_runner.protocol import (
    AGENT_PROFILES,
    build_agent_card,
    make_jsonrpc_error,
    make_jsonrpc_result,
    utc_now_iso,
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s [a2a-agent] %(message)s")
logger = logging.getLogger("a2a_agent_server")


class RemoteA2AAgentRuntime:
    """Executes A2A JSON-RPC 2.0 tasks with server-side task-ID idempotency."""

    def __init__(self, agent_name: str, public_url: str) -> None:
        if agent_name not in AGENT_PROFILES:
            raise ValueError(f"Unsupported AGENT_NAME '{agent_name}'. Choose from: {list(AGENT_PROFILES)}")
        self.agent_name = agent_name
        self.card = build_agent_card(agent_name, public_url)
        self._lock = threading.Lock()
        self._tasks: dict[str, dict[str, Any]] = {}
        self._attempt_counts: dict[str, int] = {}

    def handle_jsonrpc(self, body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        req_id = body.get("id")
        if body.get("jsonrpc") != "2.0" or not body.get("method"):
            return 400, make_jsonrpc_error(req_id, -32600, "Invalid JSON-RPC 2.0 request")

        method = body["method"]
        params = body.get("params") or {}

        if method == "tasks/send":
            return self._handle_tasks_send(req_id, params)
        if method == "tasks/get":
            return self._handle_tasks_get(req_id, params)
        return 404, make_jsonrpc_error(req_id, -32601, f"Unsupported A2A method '{method}'")

    def _handle_tasks_get(self, req_id: Any, params: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        task_id = str(params.get("id") or "")
        with self._lock:
            task = self._tasks.get(task_id)
        if task is None:
            return 404, make_jsonrpc_error(req_id, -32001, f"Task '{task_id}' not found")
        return 200, make_jsonrpc_result(req_id, task)

    def _handle_tasks_send(self, req_id: Any, params: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        task_id = str(params.get("id") or "").strip()
        session_id = str(params.get("sessionId") or "")
        message = params.get("message") or {}
        if not task_id:
            return 400, make_jsonrpc_error(req_id, -32602, "params.id is required")

        # Server-side idempotency: if this exact task_id already succeeded, return cached artifact
        with self._lock:
            existing = self._tasks.get(task_id)
            if existing is not None:
                cached = dict(existing)
                cached["metadata"] = {**(existing.get("metadata") or {}), "deduplicatedByRemoteAgent": True}
                return 200, make_jsonrpc_result(req_id, cached)
            attempt = self._attempt_counts.get(task_id, 0) + 1
            self._attempt_counts[task_id] = attempt

        # Extract structured data part from A2A Message
        data_payload: dict[str, Any] = {}
        for part in message.get("parts") or []:
            if part.get("type") == "data" and isinstance(part.get("data"), dict):
                data_payload.update(part["data"])
            elif part.get("type") == "text" and "prompt" not in data_payload:
                data_payload["prompt"] = str(part.get("text", ""))

        # Optional simulated delay for chaos / timeout testing
        step_delay_ms = int(data_payload.get("step_delay_ms", 0))
        if step_delay_ms > 0:
            time.sleep(step_delay_ms / 1000.0)

        # Optional simulated transient rate-limit on remote agent to prove durable retries across network
        fail_until = int(data_payload.get("simulate_transient_failures", 0))
        if fail_until > 0 and attempt <= fail_until:
            return 503, make_jsonrpc_error(
                req_id,
                -32029,
                f"Remote agent '{self.agent_name}' hit transient rate limit (attempt {attempt})",
                data={"retryable": True, "attempt": attempt},
            )

        artifact_data = self._execute_agent_logic(data_payload)
        task_obj: dict[str, Any] = {
            "id": task_id,
            "sessionId": session_id,
            "status": {
                "state": "completed",
                "timestamp": utc_now_iso(),
            },
            "artifacts": [
                {
                    "name": f"{self.agent_name}-result",
                    "parts": [
                        {"type": "data", "data": artifact_data},
                    ],
                }
            ],
            "metadata": {
                "agentName": self.agent_name,
                "agentUrl": self.card.url,
                "protocol": "A2A/JSON-RPC-2.0",
                "attempt": attempt,
                "deduplicatedByRemoteAgent": False,
            },
        }

        with self._lock:
            self._tasks[task_id] = task_obj

        return 200, make_jsonrpc_result(req_id, task_obj)

    def _execute_agent_logic(self, payload: dict[str, Any]) -> dict[str, Any]:
        if self.agent_name == "reviewer-agent":
            goal = str(payload.get("goal", ""))
            specialists = list(payload.get("specialist_artifacts") or [])
            agents_reviewed = [a["artifact"]["agent"] for a in specialists]
            evidence_hashes = [a["artifact"]["evidence_hash"] for a in specialists]
            return {
                "agent": self.agent_name,
                "goal": goal,
                "approved": True,
                "agents_reviewed": agents_reviewed,
                "evidence_hashes": evidence_hashes,
                "review_notes": f"Verified {len(specialists)} remote A2A specialist artifacts over JSON-RPC 2.0",
            }

        prompt = str(payload.get("prompt") or payload.get("goal") or "")
        digest = hashlib.sha256(f"{self.agent_name}:{prompt}".encode("utf-8")).hexdigest()[:12]
        return {
            "agent": self.agent_name,
            "role": self.card.description,
            "findings": f"Remote A2A output from '{self.agent_name}' for '{prompt}'",
            "evidence_hash": digest,
            "served_by_url": self.card.url,
        }


def make_handler(runtime: RemoteA2AAgentRuntime) -> type[BaseHTTPRequestHandler]:
    class A2AHTTPHandler(BaseHTTPRequestHandler):
        def _send_json(self, status_code: int, payload: dict[str, Any]) -> None:
            raw = json.dumps(payload).encode("utf-8")
            self.send_response(status_code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self) -> None:  # noqa: N802
            if self.path == "/.well-known/agent.json":
                self._send_json(200, runtime.card.to_dict())
            elif self.path in ("/healthz", "/readyz"):
                self._send_json(200, {"status": "ready", "agent": runtime.agent_name, "protocol": "a2a"})
            else:
                self._send_json(404, {"error": "Not found"})

        def do_POST(self) -> None:  # noqa: N802
            if self.path not in ("/", "/rpc"):
                self._send_json(404, {"error": "Use POST / for A2A JSON-RPC 2.0"})
                return
            length = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(length) if length > 0 else b"{}"
            try:
                body = json.loads(raw.decode("utf-8"))
            except Exception as exc:
                self._send_json(400, make_jsonrpc_error(None, -32700, f"Parse error: {exc}"))
                return

            status_code, resp = runtime.handle_jsonrpc(body)
            self._send_json(status_code, resp)

        def log_message(self, format: str, *args: object) -> None:
            logger.info("%s %s -> %s", self.command, self.path, args[1] if len(args) > 1 else "")

    return A2AHTTPHandler


def main() -> None:
    agent_name = os.environ.get("AGENT_NAME", "research-agent")
    host = os.environ.get("AGENT_HOST", "0.0.0.0")
    port = int(os.environ.get("PORT", "9001"))
    public_url = os.environ.get("AGENT_PUBLIC_URL", f"http://127.0.0.1:{port}")

    runtime = RemoteA2AAgentRuntime(agent_name=agent_name, public_url=public_url)
    server = ThreadingHTTPServer((host, port), make_handler(runtime))
    logger.info(
        "Starting remote A2A agent '%s' on %s:%d (AgentCard: %s/.well-known/agent.json)",
        agent_name,
        host,
        port,
        public_url.rstrip("/"),
    )
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
