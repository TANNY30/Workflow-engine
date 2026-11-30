"""Shared process fixture helpers for Demo, Chaos, and Benchmark suites."""

from __future__ import annotations

import os
import signal
import socket
import subprocess
import sys
import time
from pathlib import Path
from typing import Optional

import httpx

ROOT_DIR = Path(__file__).resolve().parents[1]
SERVER_JAR = ROOT_DIR / "server" / "build" / "libs" / "chronos-server-1.0.0-all.jar"
JAVA_BIN = os.environ.get("JAVA_HOME", "/Library/Java/JavaVirtualMachines/jdk-17.jdk/Contents/Home") + "/bin/java"


def find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


class ServerProcess:
    """Manages a live Kotlin Chronos server JVM process (supports hard SIGKILL and restart)."""

    def __init__(self, port: int, api_key: str | None = None) -> None:
        self.port = port
        self.api_key = api_key or os.environ["CHRONOS_API_KEY"]
        self.url = f"http://127.0.0.1:{port}"
        self.proc: Optional[subprocess.Popen] = None

    def start(self, wait_ready_s: float = 20.0) -> None:
        if not SERVER_JAR.exists():
            raise FileNotFoundError(
                f"Server fatJar not found at {SERVER_JAR}. Run `cd server && gradle fatJar` first."
            )
        env = os.environ.copy()
        env.update(
            {
                "SERVER_HOST": "127.0.0.1",
                "SERVER_PORT": str(self.port),
                "POSTGRES_HOST": env.get("POSTGRES_HOST", "127.0.0.1"),
                "POSTGRES_PORT": env.get("POSTGRES_PORT", "5432"),
                "POSTGRES_DB": env.get("POSTGRES_DB", "chronos"),
                "POSTGRES_USER": env.get("POSTGRES_USER", "chronos"),
                "POSTGRES_PASSWORD": env["POSTGRES_PASSWORD"],
                "CHRONOS_API_KEY": self.api_key,
                "CHRONOS_TIMER_POLL_INTERVAL_MS": "50",
                "CHRONOS_REAPER_INTERVAL_MS": "100",
                "CHRONOS_WORKFLOW_TASK_LEASE_MS": "2000",
            }
        )
        self.proc = subprocess.Popen(
            [JAVA_BIN, "-Xmx512m", "-jar", str(SERVER_JAR)],
            env=env,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
        )
        self.wait_ready(wait_ready_s)

    def wait_ready(self, timeout_s: float = 20.0) -> float:
        t0 = time.monotonic()
        deadline = t0 + timeout_s
        while time.monotonic() < deadline:
            if self.proc and self.proc.poll() is not None:
                stderr = self.proc.stderr.read().decode("utf-8", errors="replace") if self.proc.stderr else ""
                raise RuntimeError(f"Chronos server exited early (rc={self.proc.returncode}): {stderr[-800:]}")
            try:
                r = httpx.get(f"{self.url}/readyz", timeout=1.0)
                if r.status_code == 200:
                    return time.monotonic() - t0
            except Exception:
                pass
            time.sleep(0.08)
        raise TimeoutError(f"Chronos server at {self.url} did not become ready within {timeout_s}s")

    def kill_hard(self) -> None:
        if self.proc and self.proc.poll() is None:
            os.kill(self.proc.pid, signal.SIGKILL)
            self.proc.wait(timeout=5)
        self.proc = None

    def stop(self) -> None:
        if self.proc and self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.kill_hard()
        self.proc = None


class WorkerProcess:
    """Manages a live Python Worker subprocess (supports hard SIGKILL and restart)."""

    def __init__(
        self,
        module_name: str,
        server_url: str,
        task_queue: str,
        api_key: str | None = None,
        extra_env: dict[str, str] | None = None,
    ) -> None:
        self.module_name = module_name
        self.server_url = server_url
        self.task_queue = task_queue
        self.api_key = api_key or os.environ["CHRONOS_API_KEY"]
        self.extra_env = extra_env or {}
        self.proc: Optional[subprocess.Popen] = None

    def start(self) -> None:
        env = os.environ.copy()
        env.update(
            {
                "PYTHONPATH": str(ROOT_DIR),
                "CHRONOS_SERVER_URL": self.server_url,
                "CHRONOS_API_KEY": self.api_key,
                "LEDGER_TASK_QUEUE": self.task_queue,
                "A2A_TASK_QUEUE": self.task_queue,
                "WORKER_CONCURRENCY": "4",
                **self.extra_env,
            }
        )
        self.proc = subprocess.Popen(
            [sys.executable, "-m", self.module_name],
            cwd=str(ROOT_DIR),
            env=env,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
        )

    def kill_hard(self) -> None:
        if self.proc and self.proc.poll() is None:
            os.kill(self.proc.pid, signal.SIGKILL)
            self.proc.wait(timeout=5)
        self.proc = None

    def stop(self) -> None:
        if self.proc and self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.kill_hard()
        self.proc = None


class A2AAgentServerProcess:
    """Manages an independent Remote A2A Protocol HTTP agent process (/.well-known/agent.json + JSON-RPC 2.0)."""

    def __init__(self, agent_name: str, port: int) -> None:
        self.agent_name = agent_name
        self.port = port
        self.url = f"http://127.0.0.1:{port}"
        self.proc: Optional[subprocess.Popen] = None

    def start(self, wait_ready_s: float = 10.0) -> None:
        env = os.environ.copy()
        env.update(
            {
                "PYTHONPATH": str(ROOT_DIR),
                "AGENT_NAME": self.agent_name,
                "AGENT_HOST": "127.0.0.1",
                "PORT": str(self.port),
                "AGENT_PUBLIC_URL": self.url,
            }
        )
        self.proc = subprocess.Popen(
            [sys.executable, "-m", "demos.a2a_runner.agent_server"],
            cwd=str(ROOT_DIR),
            env=env,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
        )
        deadline = time.monotonic() + wait_ready_s
        while time.monotonic() < deadline:
            if self.proc.poll() is not None:
                stderr = self.proc.stderr.read().decode("utf-8", errors="replace") if self.proc.stderr else ""
                raise RuntimeError(f"A2A agent '{self.agent_name}' exited early: {stderr[-500:]}")
            try:
                r = httpx.get(f"{self.url}/.well-known/agent.json", timeout=1.0)
                if r.status_code == 200:
                    return
            except Exception:
                pass
            time.sleep(0.05)
        raise TimeoutError(f"Remote A2A agent '{self.agent_name}' at {self.url} did not start within {wait_ready_s}s")

    def kill_hard(self) -> None:
        if self.proc and self.proc.poll() is None:
            os.kill(self.proc.pid, signal.SIGKILL)
            self.proc.wait(timeout=5)
        self.proc = None

    def stop(self) -> None:
        if self.proc and self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.kill_hard()
        self.proc = None
