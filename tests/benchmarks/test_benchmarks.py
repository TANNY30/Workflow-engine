"""Reproducible Benchmark Suite: measures Workflows/sec (WPS), p50/p95/p99 task latency,
and end-to-end crash recovery time after a Kotlin server SIGKILL.
"""

from __future__ import annotations

import asyncio
import json
import statistics
import time
import uuid
from pathlib import Path
from typing import Any

import pytest

from chronos_sdk import ChronosClient, Worker, activity, workflow
from tests.harness import ROOT_DIR, ServerProcess, find_free_port


@activity.defn(name="bench_noop_step")
async def bench_noop_step(payload: dict[str, Any]) -> dict[str, Any]:
    return {"echo": payload.get("n", 0)}


@workflow.defn(name="BenchmarkWorkflow")
class BenchmarkWorkflow:
    @workflow.run
    async def run(self, data: dict[str, Any]) -> dict[str, Any]:
        r1 = await workflow.execute_activity("bench_noop_step", {"n": data["n"]})
        r2 = await workflow.execute_activity("bench_noop_step", {"n": r1["echo"] + 1})
        return {"final": r2["echo"]}


def _percentile(sorted_vals: list[float], pct: float) -> float:
    if not sorted_vals:
        return 0.0
    idx = min(len(sorted_vals) - 1, max(0, int(round((pct / 100.0) * (len(sorted_vals) - 1)))))
    return sorted_vals[idx]


async def run_benchmark_suite(num_workflows: int = 40) -> dict[str, Any]:
    port = find_free_port()
    queue = f"bench-q-{uuid.uuid4().hex[:8]}"
    server = ServerProcess(port=port)
    server.start()

    latencies_ms: list[float] = []
    recovery_time_ms: float = 0.0

    try:
        async with ChronosClient(
            server_url=server.url,
            api_key=server.api_key,
            timeout_s=15.0,
            max_transport_retries=15,
        ) as client:
            worker = Worker(
                client,
                task_queue=queue,
                workflows=[BenchmarkWorkflow],
                activities=[bench_noop_step],
                workflow_pollers=4,
                activity_pollers=8,
                poll_timeout_ms=300,
            )
            worker_task = asyncio.create_task(worker.run())
            try:
                # 1. Throughput & p99 latency benchmark
                t_start = time.perf_counter()

                async def _run_one(i: int) -> float:
                    wf_id = f"bench-wf-{i}-{uuid.uuid4().hex[:6]}"
                    s = time.perf_counter()
                    await client.start_workflow(
                        workflow_id=wf_id,
                        workflow_type="BenchmarkWorkflow",
                        task_queue=queue,
                        arg={"n": i},
                    )
                    res = await client.await_result(wf_id, timeout_s=30.0, poll_interval_s=0.02)
                    assert res["final"] == i + 1
                    return (time.perf_counter() - s) * 1000.0

                latencies_ms = list(await asyncio.gather(*[_run_one(i) for i in range(num_workflows)]))
                total_elapsed_s = time.perf_counter() - t_start
                wps = num_workflows / max(total_elapsed_s, 1e-6)

                # 2. Server Crash Recovery Time benchmark
                crash_wf_id = f"bench-recovery-{uuid.uuid4().hex[:8]}"
                await client.start_workflow(
                    workflow_id=crash_wf_id,
                    workflow_type="BenchmarkWorkflow",
                    task_queue=queue,
                    arg={"n": 999},
                )
                # Kill server and measure full restart + completion recovery time
                t_kill = time.perf_counter()
                server.kill_hard()
                server.start(wait_ready_s=20.0)
                rec_res = await client.await_result(crash_wf_id, timeout_s=30.0, poll_interval_s=0.02)
                recovery_time_ms = (time.perf_counter() - t_kill) * 1000.0
                assert rec_res["final"] == 1000
            finally:
                worker.stop()
                worker_task.cancel()
                await asyncio.gather(worker_task, return_exceptions=True)
    finally:
        server.stop()

    sorted_lat = sorted(latencies_ms)
    report = {
        "workflows_executed": num_workflows,
        "workflows_per_second": round(wps, 2),
        "latency_ms": {
            "p50": round(_percentile(sorted_lat, 50), 2),
            "p95": round(_percentile(sorted_lat, 95), 2),
            "p99": round(_percentile(sorted_lat, 99), 2),
            "mean": round(statistics.mean(sorted_lat), 2),
        },
        "server_crash_recovery_ms": round(recovery_time_ms, 2),
    }

    reports_dir = ROOT_DIR / "reports"
    reports_dir.mkdir(exist_ok=True)
    (reports_dir / "benchmark_results.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
    return report


@pytest.mark.asyncio
async def test_benchmark_wps_p99_latency_and_crash_recovery_slo():
    """
    WHAT IT DOES:
        Executes 40 concurrent 2-activity durable workflows to measure sustained Workflows/sec (WPS)
        and end-to-end p50/p95/p99 latency, then SIGKILLs and restarts the Kotlin server mid-workflow
        to measure cold-restart crash recovery time. Saves metrics to `reports/benchmark_results.json`.

    EXPECTED / SUCCESS STATE:
        - Sustained throughput >= 3.0 workflows/sec on local developer hardware.
        - p99 end-to-end workflow latency < 15,000 ms.
        - Full JVM server crash + restart + workflow completion recovery time < 15,000 ms.
        - `reports/benchmark_results.json` is written with valid numeric metrics.

    FAILED CASE:
        - Any workflow fails/times out, throughput drops below 3.0 WPS, p99 latency exceeds 15s,
          or server crash recovery exceeds 15s.

    WHAT FAILURE INDICATES:
        - Postgres lock contention (missing `SKIP LOCKED` index), HikariCP pool exhaustion, slow
          poller backoff, or Flyway migration lock stalling startup.

    HOW TO REMEDY:
        - Check `idx_task_queues_poll` in `V1__workflow_engine_core.sql`, increase `DB_MAX_POOL_SIZE`
          in `.env`, and inspect `reports/benchmark_results.json` for the regressed metric.
    """
    report = await run_benchmark_suite(num_workflows=40)
    print(f"\n[BENCHMARK REPORT] {json.dumps(report, indent=2)}")
    assert report["workflows_per_second"] >= 3.0, f"Throughput too low: {report}"
    assert report["latency_ms"]["p99"] < 15_000.0, f"p99 latency too high: {report}"
    assert report["server_crash_recovery_ms"] < 15_000.0, f"Recovery too slow: {report}"


if __name__ == "__main__":
    result = asyncio.run(run_benchmark_suite(num_workflows=50))
    print(json.dumps(result, indent=2))
