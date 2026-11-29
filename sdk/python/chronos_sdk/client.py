"""Async HTTP Client for interacting with the Chronos Durable Workflow Server."""

from __future__ import annotations

import asyncio
import os
import time
from typing import Any

import httpx

from chronos_sdk.exceptions import ChronosError, WorkflowFailedError


class ChronosClient:
    """Resilient async client with automatic retry on transient server restarts."""

    def __init__(
        self,
        server_url: str | None = None,
        api_key: str | None = None,
        timeout_s: float = 15.0,
        max_transport_retries: int = 8,
    ) -> None:
        self.server_url = (server_url or os.environ.get("CHRONOS_SERVER_URL", "http://127.0.0.1:8080")).rstrip("/")
        self.api_key = api_key or os.environ.get("CHRONOS_API_KEY", "")
        if not self.api_key:
            raise ValueError("CHRONOS_API_KEY must be provided via argument or environment variable.")
        self.max_transport_retries = max_transport_retries
        self._id_token: str | None = None
        self._id_token_expires_at: float = 0.0
        self._use_gcp_iam = self.server_url.startswith("https://") and ".run.app" in self.server_url
        self._client = httpx.AsyncClient(
            base_url=self.server_url,
            timeout=httpx.Timeout(timeout_s, connect=5.0),
            headers={"X-API-Key": self.api_key, "Authorization": f"Bearer {self.api_key}"},
            limits=httpx.Limits(max_connections=100, max_keepalive_connections=32),
        )

    async def _get_gcp_id_token(self) -> str | None:
        if not self._use_gcp_iam:
            return None
        now = time.monotonic()
        if self._id_token and now < self._id_token_expires_at:
            return self._id_token
        try:
            async with httpx.AsyncClient(timeout=3.0) as meta:
                resp = await meta.get(
                    "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/identity",
                    params={"audience": self.server_url},
                    headers={"Metadata-Flavor": "Google"},
                )
                if resp.status_code == 200 and resp.text.strip():
                    self._id_token = resp.text.strip()
                    self._id_token_expires_at = now + 2700.0  # Refresh every 45m
                    return self._id_token
        except Exception:
            return None
        return None

    async def __aenter__(self) -> ChronosClient:
        return self

    async def __aexit__(self, *args: Any) -> None:
        await self.close()

    async def close(self) -> None:
        await self._client.aclose()

    async def _request(self, method: str, path: str, **kwargs: Any) -> Any:
        last_exc: Exception | None = None
        for attempt in range(self.max_transport_retries):
            try:
                if self._use_gcp_iam:
                    token = await self._get_gcp_id_token()
                    if token:
                        headers = dict(kwargs.get("headers") or {})
                        headers["Authorization"] = f"Bearer {token}"
                        headers["X-API-Key"] = self.api_key
                        kwargs["headers"] = headers
                resp = await self._client.request(method, path, **kwargs)
                if resp.status_code in (502, 503, 504):
                    raise httpx.RemoteProtocolError(f"Transient HTTP {resp.status_code}")
                if resp.status_code >= 400:
                    try:
                        body = resp.json()
                    except Exception:
                        body = {"code": f"HTTP_{resp.status_code}", "message": resp.text}
                    raise ChronosError(f"[{resp.status_code}] {body.get('code')}: {body.get('message')}")
                return resp.json()
            except (httpx.ConnectError, httpx.ReadTimeout, httpx.RemoteProtocolError, httpx.ReadError, httpx.WriteError) as exc:
                last_exc = exc
                if attempt + 1 >= self.max_transport_retries:
                    break
                await asyncio.sleep(min(0.1 * (2 ** attempt), 1.5))
        raise ChronosError(f"Transport failed after {self.max_transport_retries} retries: {last_exc}") from last_exc

    # --- Workflow APIs ---

    async def start_workflow(
        self,
        *,
        workflow_id: str,
        workflow_type: str,
        task_queue: str,
        arg: Any = None,
        execution_timeout_ms: int | None = None,
        id_reuse_policy: str = "ALLOW_IF_NOT_RUNNING",
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "workflowId": workflow_id,
            "workflowType": workflow_type,
            "taskQueue": task_queue,
            "input": arg if arg is not None else {},
            "idReusePolicy": id_reuse_policy,
        }
        if execution_timeout_ms is not None:
            payload["executionTimeoutMs"] = execution_timeout_ms
        return await self._request("POST", "/api/v1/workflows", json=payload)

    async def get_workflow(self, workflow_id: str, run_id: str | None = None) -> dict[str, Any]:
        params = {"runId": run_id} if run_id else None
        return await self._request("GET", f"/api/v1/workflows/{workflow_id}", params=params)

    async def get_history(self, workflow_id: str, run_id: str | None = None) -> dict[str, Any]:
        params = {"runId": run_id} if run_id else None
        return await self._request("GET", f"/api/v1/workflows/{workflow_id}/history", params=params)

    async def signal_workflow(self, workflow_id: str, signal_name: str, payload: Any = None) -> dict[str, Any]:
        return await self._request(
            "POST",
            f"/api/v1/workflows/{workflow_id}/signal",
            json={"signalName": signal_name, "payload": payload if payload is not None else {}},
        )

    async def cancel_workflow(self, workflow_id: str) -> dict[str, Any]:
        return await self._request("POST", f"/api/v1/workflows/{workflow_id}/cancel")

    async def await_result(
        self,
        workflow_id: str,
        *,
        run_id: str | None = None,
        timeout_s: float = 60.0,
        poll_interval_s: float = 0.08,
    ) -> Any:
        deadline = time.monotonic() + timeout_s
        while True:
            wf = await self.get_workflow(workflow_id, run_id=run_id)
            status = wf["status"]
            if status == "COMPLETED":
                return wf.get("result")
            if status in ("FAILED", "CANCELED", "TIMED_OUT"):
                raise WorkflowFailedError(workflow_id, status, wf.get("error"))
            if time.monotonic() >= deadline:
                raise TimeoutError(f"Timed out waiting for workflow '{workflow_id}' (last status={status})")
            await asyncio.sleep(poll_interval_s)

    # --- Worker Polling APIs ---

    async def poll_workflow_task(self, task_queue: str, worker_id: str, timeout_ms: int = 2000) -> dict[str, Any] | None:
        res = await self._request(
            "POST",
            "/api/v1/workers/workflow-tasks/poll",
            json={"taskQueue": task_queue, "workerId": worker_id, "timeoutMs": timeout_ms},
        )
        return res.get("task")

    async def complete_workflow_task(self, task_id: str, worker_id: str, commands: list[dict[str, Any]]) -> None:
        await self._request(
            "POST",
            "/api/v1/workers/workflow-tasks/complete",
            json={"taskId": task_id, "workerId": worker_id, "commands": commands},
        )

    async def fail_workflow_task(
        self, task_id: str, worker_id: str, error_type: str, error_message: str, non_deterministic: bool = False
    ) -> None:
        await self._request(
            "POST",
            "/api/v1/workers/workflow-tasks/fail",
            json={
                "taskId": task_id,
                "workerId": worker_id,
                "errorType": error_type,
                "errorMessage": error_message,
                "nonDeterministic": non_deterministic,
            },
        )

    async def poll_activity_task(self, task_queue: str, worker_id: str, timeout_ms: int = 2000) -> dict[str, Any] | None:
        res = await self._request(
            "POST",
            "/api/v1/workers/activity-tasks/poll",
            json={"taskQueue": task_queue, "workerId": worker_id, "timeoutMs": timeout_ms},
        )
        return res.get("task")

    async def complete_activity_task(self, task_id: str, worker_id: str, result: Any) -> None:
        await self._request(
            "POST",
            "/api/v1/workers/activity-tasks/complete",
            json={"taskId": task_id, "workerId": worker_id, "result": result if result is not None else {}},
        )

    async def fail_activity_task(
        self, task_id: str, worker_id: str, error_type: str, error_message: str, non_retryable: bool = False
    ) -> None:
        await self._request(
            "POST",
            "/api/v1/workers/activity-tasks/fail",
            json={
                "taskId": task_id,
                "workerId": worker_id,
                "errorType": error_type,
                "errorMessage": error_message,
                "nonRetryable": non_retryable,
            },
        )

    async def heartbeat_activity(self, task_id: str, worker_id: str, details: Any = None) -> None:
        await self._request(
            "POST",
            "/api/v1/workers/activity-tasks/heartbeat",
            json={"taskId": task_id, "workerId": worker_id, "details": details},
        )

    # --- Ledger & A2A Helper APIs ---

    async def create_account(self, account_id: str, owner_name: str, initial_balance_cents: int, currency: str = "USD") -> dict[str, Any]:
        return await self._request(
            "POST",
            "/api/v1/ledger/accounts",
            json={
                "accountId": account_id,
                "ownerName": owner_name,
                "currency": currency,
                "initialBalanceCents": initial_balance_cents,
            },
        )

    async def get_account(self, account_id: str) -> dict[str, Any]:
        return await self._request("GET", f"/api/v1/ledger/accounts/{account_id}")

    async def initiate_transfer(
        self, transfer_id: str, workflow_id: str, from_account_id: str, to_account_id: str, amount_cents: int, currency: str = "USD"
    ) -> dict[str, Any]:
        return await self._request(
            "POST",
            "/api/v1/ledger/transfers",
            json={
                "transferId": transfer_id,
                "workflowId": workflow_id,
                "fromAccountId": from_account_id,
                "toAccountId": to_account_id,
                "amountCents": amount_cents,
                "currency": currency,
            },
        )

    async def post_ledger_entry(
        self, transfer_id: str, account_id: str, direction: str, amount_cents: int, idempotency_key: str, description: str = ""
    ) -> dict[str, Any]:
        return await self._request(
            "POST",
            "/api/v1/ledger/entries",
            json={
                "transferId": transfer_id,
                "accountId": account_id,
                "direction": direction,
                "amountCents": amount_cents,
                "idempotencyKey": idempotency_key,
                "description": description,
            },
        )

    async def update_transfer_status(self, transfer_id: str, status: str, failure_reason: str | None = None) -> dict[str, Any]:
        return await self._request(
            "POST",
            f"/api/v1/ledger/transfers/{transfer_id}/status",
            json={"status": status, "failureReason": failure_reason},
        )

    async def get_transfer(self, transfer_id: str) -> dict[str, Any]:
        return await self._request("GET", f"/api/v1/ledger/transfers/{transfer_id}")

    async def list_ledger_entries(self, transfer_id: str | None = None) -> list[dict[str, Any]]:
        params = {"transferId": transfer_id} if transfer_id else None
        return await self._request("GET", "/api/v1/ledger/entries", params=params)

    async def record_a2a_checkpoint(
        self,
        *,
        task_id: str,
        workflow_id: str,
        agent_name: str,
        step_name: str,
        status: str,
        idempotency_key: str,
        input_data: Any = None,
        artifact: Any = None,
    ) -> dict[str, Any]:
        return await self._request(
            "POST",
            "/api/v1/a2a/checkpoints",
            json={
                "taskId": task_id,
                "workflowId": workflow_id,
                "agentName": agent_name,
                "stepName": step_name,
                "status": status,
                "idempotencyKey": idempotency_key,
                "input": input_data if input_data is not None else {},
                "artifact": artifact,
            },
        )

    async def list_a2a_tasks(self, workflow_id: str | None = None) -> list[dict[str, Any]]:
        params = {"workflowId": workflow_id} if workflow_id else None
        return await self._request("GET", "/api/v1/a2a/tasks", params=params)
