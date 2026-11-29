"""API Security, Input Validation, Web UI, Metrics, and Cloud Function Reconciler tests."""

from __future__ import annotations

import json
import os
import pytest
import httpx

from infra.cloud_function.main import reconcile_ledger
from tests.harness import ServerProcess, find_free_port


@pytest.fixture(scope="module")
def sec_server():
    port = find_free_port()
    srv = ServerProcess(port=port)
    srv.start()
    yield srv
    srv.stop()


def test_api_rejects_unauthenticated_and_invalid_key_requests(sec_server: ServerProcess):
    """
    WHAT IT DOES:
        Calls protected endpoints (`/api/v1/workflows`, `/api/v1/ledger/accounts`) with:
        (a) no Authorization header, (b) an invalid Bearer token, and (c) a valid Bearer token.

    EXPECTED / SUCCESS STATE:
        - Missing or wrong API key returns HTTP 401 with `code == "UNAUTHORIZED"`.
        - Valid API key returns HTTP 200.

    FAILED CASE:
        - Protected endpoint returns HTTP 200 without authentication or returns 500 on bad token.

    WHAT FAILURE INDICATES:
        - `ApiKeyAuthPlugin` is not installed on `/api/v1` or SHA-256 key lookup failed.

    HOW TO REMEDY:
        - Inspect `server/src/main/kotlin/com/chronos/auth/AuthPlugin.kt` and `Routes.kt`.
    """
    r_missing = httpx.get(f"{sec_server.url}/api/v1/workflows", timeout=5.0)
    assert r_missing.status_code == 401
    assert r_missing.json()["code"] == "UNAUTHORIZED"

    r_bad = httpx.get(
        f"{sec_server.url}/api/v1/ledger/accounts",
        headers={"Authorization": "Bearer totally-wrong-key"},
        timeout=5.0,
    )
    assert r_bad.status_code == 401

    r_ok = httpx.get(
        f"{sec_server.url}/api/v1/workflows",
        headers={"Authorization": f"Bearer {sec_server.api_key}"},
        timeout=5.0,
    )
    assert r_ok.status_code == 200

    # Verify X-API-Key takes precedence over Authorization (required behind gcloud run services proxy)
    r_proxy = httpx.get(
        f"{sec_server.url}/api/v1/workflows",
        headers={
            "Authorization": "Bearer simulated-gcp-iam-oidc-id-token",
            "X-API-Key": sec_server.api_key,
        },
        timeout=5.0,
    )
    assert r_proxy.status_code == 200


def test_input_validation_rejects_negative_amounts_and_blank_identifiers(sec_server: ServerProcess):
    """
    WHAT IT DOES:
        Sends malformed inputs to workflow creation (blank `workflowId`) and ledger account
        creation (negative `initialBalanceCents`).

    EXPECTED / SUCCESS STATE:
        - Both requests are rejected cleanly with HTTP 400 and a structured `ApiError` JSON body.

    FAILED CASE:
        - Server accepts negative balance, accepts blank workflowId, or crashes with HTTP 500.

    WHAT FAILURE INDICATES:
        - Missing domain input validation or broken Ktor `StatusPages` exception mapping.

    HOW TO REMEDY:
        - Inspect validation guards in `HistoryService.kt`, `LedgerService.kt`, and `StatusPages` in `Application.kt`.
    """
    headers = {"Authorization": f"Bearer {sec_server.api_key}"}

    r_blank = httpx.post(
        f"{sec_server.url}/api/v1/workflows",
        headers=headers,
        json={"workflowId": "   ", "workflowType": "Test", "taskQueue": "q"},
        timeout=5.0,
    )
    assert r_blank.status_code == 400
    assert r_blank.json()["code"] == "INVALID_ARGUMENT"

    r_neg = httpx.post(
        f"{sec_server.url}/api/v1/ledger/accounts",
        headers=headers,
        json={"accountId": "bad-acc", "ownerName": "Bad", "initialBalanceCents": -500},
        timeout=5.0,
    )
    assert r_neg.status_code == 400
    assert r_neg.json()["code"] == "INVALID_ARGUMENT"


def test_web_inspector_ui_health_and_prometheus_metrics_endpoints(sec_server: ServerProcess):
    """
    WHAT IT DOES:
        Fetches the Web Inspector UI (`/`), `/healthz`, `/readyz`, and `/metrics` from the live
        Kotlin server.

    EXPECTED / SUCCESS STATE:
        - `GET /` returns HTTP 200 HTML containing accessible landmarks (`role="banner"`, `role="tablist"`).
        - `GET /healthz` returns `{"status": "ok"}`.
        - `GET /readyz` returns `{"status": "ready", "database": "up"}`.
        - `GET /metrics` returns HTTP 200 Prometheus text containing `jvm_` or `ktor_` metrics.

    FAILED CASE:
        - 404 on static UI assets, 503 on `/readyz`, or missing `/metrics` scrape output.

    WHAT FAILURE INDICATES:
        - Static resource packaging issue in `fatJar`, DB connectivity failure, or Micrometer misconfiguration.

    HOW TO REMEDY:
        - Verify `staticResources("/", "static", index = "index.html")` in `Routes.kt` and confirm
          `server/src/main/resources/static/index.html` is bundled inside `chronos-server-1.0.0-all.jar`.
    """
    ui = httpx.get(f"{sec_server.url}/", timeout=5.0)
    assert ui.status_code == 200
    assert 'role="tablist"' in ui.text
    assert "Chronos Durable Workflow Engine" in ui.text
    assert 'id="create-account-form"' in ui.text
    assert 'id="send-transfer-form"' in ui.text
    assert 'id="start-a2a-form"' in ui.text

    js = httpx.get(f"{sec_server.url}/app.js", timeout=5.0)
    assert js.status_code == 200
    assert '"X-API-Key"' in js.text

    assert httpx.get(f"{sec_server.url}/healthz", timeout=5.0).json()["status"] == "ok"
    assert httpx.get(f"{sec_server.url}/readyz", timeout=5.0).json()["database"] == "up"

    metrics = httpx.get(f"{sec_server.url}/metrics", timeout=5.0)
    assert metrics.status_code == 200
    assert "jvm_" in metrics.text or "ktor_" in metrics.text


def test_cloud_function_ledger_reconciler_against_live_server(sec_server: ServerProcess, monkeypatch):
    """
    WHAT IT DOES:
        Invokes the GCP Cloud Function (2nd gen) entrypoint `reconcile_ledger()` directly against
        the live Kotlin server to verify readiness and ledger non-negativity invariants.

    EXPECTED / SUCCESS STATE:
        - Function returns HTTP 200 JSON with `server_ready == True`, `invariant_ok == True`,
          and `negative_balance_accounts == []`.

    FAILED CASE:
        - Function returns HTTP 500, fails authentication, or detects negative account balances.

    WHAT FAILURE INDICATES:
        - Broken `CHRONOS_SERVER_URL` / `CHRONOS_API_KEY` handling in `infra/cloud_function/main.py`
          or corrupted ledger balances in PostgreSQL.

    HOW TO REMEDY:
        - Check `infra/cloud_function/main.py` headers and verify `ledger_accounts` CHECK constraint.
    """
    monkeypatch.setenv("CHRONOS_SERVER_URL", sec_server.url)
    monkeypatch.setenv("CHRONOS_API_KEY", sec_server.api_key)

    body_str, status_code, headers = reconcile_ledger(request=None)
    assert status_code == 200
    assert headers["Content-Type"] == "application/json"
    body = json.loads(body_str)
    assert body["server_ready"] is True
    assert body["invariant_ok"] is True
    assert body["negative_balance_accounts"] == []
