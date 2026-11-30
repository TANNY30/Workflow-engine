"""Durable Multi-Agent (A2A) Orchestration Workflow over real remote A2A Agent servers."""

from __future__ import annotations

import asyncio
from typing import Any

from chronos_sdk import RetryPolicy, workflow


@workflow.defn(name="DurableMultiAgentWorkflow")
class DurableMultiAgentWorkflow:
    @workflow.run
    async def run(self, request: dict[str, Any]) -> dict[str, Any]:
        trace_id = workflow.uuid4()
        retry = RetryPolicy(
            initial_interval_ms=150,
            backoff_coefficient=2.0,
            max_interval_ms=2_000,
            max_attempts=8,
            non_retryable_error_types=("UnknownAgentError",),
        )

        # Phase 1: Discover remote agents via GET /.well-known/agent.json and plan subtasks
        planned = await workflow.execute_activity(
            "run_planner_agent",
            request,
            start_to_close_timeout_s=12.0,
            retry_policy=retry,
        )

        # Phase 2: Durable parallel fan-out via JSON-RPC 2.0 `tasks/send` to remote specialist agents
        subtasks = planned["plan"]["subtasks"]
        specialist_coros = []
        for idx, sub in enumerate(subtasks):
            sub_payload = dict(sub)
            if request.get("step_delay_ms"):
                sub_payload["step_delay_ms"] = request["step_delay_ms"]
            if request.get("simulate_transient_failures") and idx == 0:
                sub_payload["simulate_transient_failures"] = request["simulate_transient_failures"]
            specialist_coros.append(
                workflow.execute_activity(
                    "run_specialist_agent",
                    sub_payload,
                    activity_id=f"specialist-{sub['agent']}",
                    start_to_close_timeout_s=15.0,
                    heartbeat_timeout_s=6.0,
                    retry_policy=retry,
                )
            )
        specialist_results = await asyncio.gather(*specialist_coros)

        # Optional durable cooldown before final review
        cooldown_s = float(request.get("review_cooldown_s", 0.0))
        if cooldown_s > 0.0:
            await workflow.sleep(cooldown_s, timer_id="a2a-review-cooldown")

        # Phase 3: Remote Reviewer agent synthesizes and approves deliverable over JSON-RPC 2.0
        reviewed = await workflow.execute_activity(
            "run_reviewer_agent",
            {
                "goal": request["goal"],
                "reviewer_url": planned["plan"]["reviewer_url"],
                "specialist_artifacts": list(specialist_results),
            },
            start_to_close_timeout_s=12.0,
            retry_policy=retry,
        )

        return {
            "trace_id": trace_id,
            "goal": request["goal"],
            "protocol": "A2A/JSON-RPC-2.0",
            "status": "COMPLETED",
            "discovered_agents": planned["plan"]["discovered_agents"],
            "agents_executed": reviewed["summary"]["agents_reviewed"],
            "evidence_hashes": reviewed["summary"]["evidence_hashes"],
            "approved": reviewed["summary"]["approved"],
        }
