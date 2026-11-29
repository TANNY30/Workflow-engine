"""Production entrypoint for the A2A Durable Multi-Agent Task Runner worker (local & Cloud Run)."""

from __future__ import annotations

import asyncio
import logging
import os
import signal
from http.server import BaseHTTPRequestHandler, HTTPServer
import threading

from chronos_sdk import ChronosClient, Worker
from demos.a2a_runner.activities import ALL_A2A_ACTIVITIES
from demos.a2a_runner.workflows import DurableMultiAgentWorkflow

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s [%(name)s] %(message)s")


def _start_health_server(port: int) -> None:
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:  # noqa: N802
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(b'{"status":"ok","worker":"a2a-runner"}')

        def log_message(self, format: str, *args: object) -> None:
            return

    server = HTTPServer(("0.0.0.0", port), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()


async def main() -> None:
    health_port = os.environ.get("PORT")
    if health_port:
        _start_health_server(int(health_port))

    task_queue = os.environ.get("A2A_TASK_QUEUE", "a2a-runner-queue")
    concurrency = int(os.environ.get("WORKER_CONCURRENCY", "6"))

    async with ChronosClient() as client:
        worker = Worker(
            client,
            task_queue=task_queue,
            workflows=[DurableMultiAgentWorkflow],
            activities=ALL_A2A_ACTIVITIES,
            workflow_pollers=max(2, concurrency // 2),
            activity_pollers=concurrency,
            poll_timeout_ms=1000,
        )

        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(sig, worker.stop)

        await worker.run()


if __name__ == "__main__":
    asyncio.run(main())
