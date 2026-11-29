"""Cloud Function (2nd Gen): Chronos Health & Ledger Conservation Reconciler."""

from __future__ import annotations

import json
import os
import urllib.parse
import urllib.request
from typing import Any


def _fetch_gcp_id_token(audience: str) -> str | None:
    if not (audience.startswith("https://") and ".run.app" in audience):
        return None
    try:
        url = (
            "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/identity?"
            + urllib.parse.urlencode({"audience": audience})
        )
        req = urllib.request.Request(url, headers={"Metadata-Flavor": "Google"})
        with urllib.request.urlopen(req, timeout=3) as resp:
            return resp.read().decode("utf-8").strip() or None
    except Exception:
        return None


def reconcile_ledger(request: Any) -> tuple[str, int, dict[str, str]]:
    """Audits Chronos server readiness and summarizes double-entry ledger balances."""
    server_url = os.environ["CHRONOS_SERVER_URL"].rstrip("/")
    api_key = os.environ["CHRONOS_API_KEY"]

    id_token = _fetch_gcp_id_token(server_url)
    base_headers: dict[str, str] = {}
    if id_token:
        base_headers["Authorization"] = f"Bearer {id_token}"

    api_headers = dict(base_headers)
    api_headers["X-API-Key"] = api_key
    if "Authorization" not in api_headers:
        api_headers["Authorization"] = f"Bearer {api_key}"

    with urllib.request.urlopen(urllib.request.Request(f"{server_url}/readyz", headers=base_headers), timeout=10) as r:
        ready_body = json.loads(r.read().decode("utf-8"))

    with urllib.request.urlopen(
        urllib.request.Request(f"{server_url}/api/v1/ledger/accounts", headers=api_headers),
        timeout=10,
    ) as r:
        accounts = json.loads(r.read().decode("utf-8"))

    negative_accounts = [a["accountId"] for a in accounts if int(a["balanceCents"]) < 0]
    total_balance_cents = sum(int(a["balanceCents"]) for a in accounts)

    report = {
        "server_ready": ready_body.get("status") == "ready",
        "account_count": len(accounts),
        "total_balance_cents": total_balance_cents,
        "negative_balance_accounts": negative_accounts,
        "invariant_ok": len(negative_accounts) == 0,
    }
    status_code = 200 if report["invariant_ok"] and report["server_ready"] else 500
    return json.dumps(report), status_code, {"Content-Type": "application/json"}
