#!/usr/bin/env python3
"""Lightweight local reverse proxy for opening the private Cloud Run Chronos UI in Chrome.

Uses `gcloud auth print-identity-token` (which is already verified working with Cloud Run IAM)
and forwards all browser requests from http://127.0.0.1:<PORT> to the deployed Cloud Run URL.
"""

from __future__ import annotations

import os
import subprocess
import sys
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import httpx

TARGET_URL = os.environ["CHRONOS_SERVER_URL"].rstrip("/")
PROXY_PORT = int(os.environ.get("UI_PROXY_PORT", "8080"))
AUTO_API_KEY = os.environ.get("CHRONOS_PROXY_API_KEY", "")

_token_cache: dict[str, object] = {"token": "", "expires_at": 0.0}
_http_client = httpx.Client(timeout=30.0, follow_redirects=True)


def get_id_token() -> str:
    now = time.monotonic()
    if _token_cache["token"] and now < float(_token_cache["expires_at"]):
        return str(_token_cache["token"])
    out = subprocess.check_output(["gcloud", "auth", "print-identity-token"], text=True).strip()
    _token_cache["token"] = out
    _token_cache["expires_at"] = now + 2700.0
    return out


class CloudRunProxyHandler(BaseHTTPRequestHandler):
    def _proxy(self) -> None:
        length = int(self.headers.get("Content-Length", "0"))
        body = self.rfile.read(length) if length > 0 else None

        headers: dict[str, str] = {
            "Authorization": f"Bearer {get_id_token()}",
        }
        if self.headers.get("Content-Type"):
            headers["Content-Type"] = self.headers["Content-Type"]
        if self.headers.get("X-API-Key"):
            headers["X-API-Key"] = self.headers["X-API-Key"]
        elif AUTO_API_KEY and self.path.startswith("/api/"):
            headers["X-API-Key"] = AUTO_API_KEY

        try:
            resp = _http_client.request(
                method=self.command,
                url=f"{TARGET_URL}{self.path}",
                headers=headers,
                content=body,
            )
            self.send_response(resp.status_code)
            for k, v in resp.headers.items():
                lk = k.lower()
                if lk in ("content-encoding", "transfer-encoding", "connection", "content-length"):
                    continue
                self.send_header(k, v)
            self.send_header("Content-Length", str(len(resp.content)))
            self.end_headers()
            self.wfile.write(resp.content)
        except Exception as exc:
            msg = f"Proxy error forwarding to {TARGET_URL}{self.path}: {exc}\n".encode("utf-8")
            self.send_response(502)
            self.send_header("Content-Type", "text/plain")
            self.send_header("Content-Length", str(len(msg)))
            self.end_headers()
            self.wfile.write(msg)

    def do_GET(self) -> None:  # noqa: N802
        self._proxy()

    def do_POST(self) -> None:  # noqa: N802
        self._proxy()

    def do_OPTIONS(self) -> None:  # noqa: N802
        self._proxy()

    def log_message(self, format: str, *args: object) -> None:
        sys.stderr.write(f"[proxy] {self.command} {self.path} -> {args[1] if len(args) > 1 else ''}\n")


def main() -> None:
    server = ThreadingHTTPServer(("127.0.0.1", PROXY_PORT), CloudRunProxyHandler)
    print(f"[proxy] http://127.0.0.1:{PROXY_PORT} -> {TARGET_URL}", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
        _http_client.close()


if __name__ == "__main__":
    main()
