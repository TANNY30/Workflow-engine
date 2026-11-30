"""Async Over-the-Wire A2A Protocol HTTP Client (AgentCard discovery + JSON-RPC 2.0 tasks/send)."""

from __future__ import annotations

import time
import uuid
from typing import Any

import httpx

from demos.a2a_runner.protocol import make_jsonrpc_request


class RemoteA2AError(RuntimeError):
    """Error raised when communicating with a remote A2A agent server."""

    def __init__(self, message: str, retryable: bool = True, rpc_code: int | None = None) -> None:
        super().__init__(message)
        self.retryable = retryable
        self.rpc_code = rpc_code


class A2AClient:
    """Speaks standard A2A over HTTP/JSON-RPC 2.0 with automatic Cloud Run OIDC auth."""

    def __init__(self, timeout_s: float = 15.0) -> None:
        self._client = httpx.AsyncClient(timeout=httpx.Timeout(timeout_s, connect=5.0))
        self._id_tokens: dict[str, tuple[str, float]] = {}

    async def __aenter__(self) -> A2AClient:
        return self

    async def __aexit__(self, *args: Any) -> None:
        await self.close()

    async def close(self) -> None:
        await self._client.aclose()

    async def _auth_headers(self, base_url: str) -> dict[str, str]:
        if not (base_url.startswith("https://") and ".run.app" in base_url):
            return {}
        now = time.monotonic()
        cached = self._id_tokens.get(base_url)
        if cached and now < cached[1]:
            return {"Authorization": f"Bearer {cached[0]}"}
        try:
            async with httpx.AsyncClient(timeout=3.0) as meta:
                resp = await meta.get(
                    "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/identity",
                    params={"audience": base_url.rstrip("/")},
                    headers={"Metadata-Flavor": "Google"},
                )
                if resp.status_code == 200 and resp.text.strip():
                    tok = resp.text.strip()
                    self._id_tokens[base_url] = (tok, now + 2700.0)
                    return {"Authorization": f"Bearer {tok}"}
        except Exception:
            return {}
        return {}

    async def discover_agent_card(self, base_url: str) -> dict[str, Any]:
        """Fetches GET /.well-known/agent.json from a remote A2A agent."""
        url = f"{base_url.rstrip('/')}/.well-known/agent.json"
        headers = await self._auth_headers(base_url)
        try:
            resp = await self._client.get(url, headers=headers)
        except httpx.HTTPError as exc:
            raise RemoteA2AError(f"Failed to discover AgentCard at {url}: {exc}", retryable=True) from exc
        if resp.status_code != 200:
            raise RemoteA2AError(
                f"AgentCard discovery at {url} returned HTTP {resp.status_code}",
                retryable=resp.status_code >= 500,
            )
        card = resp.json()
        if "name" not in card or "skills" not in card:
            raise RemoteA2AError(f"Invalid AgentCard schema from {url}", retryable=False)
        return card

    async def send_task(
        self,
        *,
        base_url: str,
        task_id: str,
        session_id: str,
        data: dict[str, Any],
        text: str = "",
    ) -> dict[str, Any]:
        """Invokes JSON-RPC 2.0 `tasks/send` on a remote A2A agent."""
        url = f"{base_url.rstrip('/')}/"
        parts: list[dict[str, Any]] = [{"type": "data", "data": data}]
        if text:
            parts.insert(0, {"type": "text", "text": text})

        rpc_body = make_jsonrpc_request(
            method="tasks/send",
            params={
                "id": task_id,
                "sessionId": session_id,
                "message": {
                    "role": "user",
                    "parts": parts,
                },
            },
            req_id=f"rpc-{uuid.uuid4().hex[:10]}",
        )
        headers = await self._auth_headers(base_url)
        try:
            resp = await self._client.post(url, json=rpc_body, headers=headers)
        except httpx.HTTPError as exc:
            raise RemoteA2AError(f"Network error calling remote A2A agent at {url}: {exc}", retryable=True) from exc

        try:
            payload = resp.json()
        except Exception as exc:
            raise RemoteA2AError(f"Non-JSON response from {url} (HTTP {resp.status_code})", retryable=True) from exc

        if "error" in payload:
            err = payload["error"]
            err_data = err.get("data") if isinstance(err.get("data"), dict) else {}
            retryable = bool(err_data.get("retryable", resp.status_code >= 500))
            raise RemoteA2AError(
                f"Remote A2A JSON-RPC error from {url}: [{err.get('code')}] {err.get('message')}",
                retryable=retryable,
                rpc_code=err.get("code"),
            )

        if resp.status_code >= 400 or "result" not in payload:
            raise RemoteA2AError(
                f"Unexpected HTTP {resp.status_code} from remote A2A agent {url}",
                retryable=resp.status_code >= 500,
            )
        return payload["result"]
