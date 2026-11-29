"""Idempotent A2A multi-agent step activities with durable checkpointing and heartbeating."""

from __future__ import annotations

import asyncio
import hashlib
import os
from typing import Any

from chronos_sdk import ApplicationError, ChronosClient, activity
from demos.a2a_runner.protocol import AGENT_REGISTRY


def _make_client() -> ChronosClient:
    try:
        info = activity.info()
        url = info.server_url or os.environ.get("CHRONOS_SERVER_URL", "http://127.0.0.1:8080")
        key = info.api_key or os.environ["CHRONOS_API_KEY"]
    except RuntimeError:
        url = os.environ.get("CHRONOS_SERVER_URL", "http://127.0.0.1:8080")
        key = os.environ["CHRONOS_API_KEY"]
    return ChronosClient(server_url=url, api_key=key)


@activity.defn(name="run_planner_agent")
async def run_planner_agent(payload: dict[str, Any]) -> dict[str, Any]:
    info = activity.info()
    goal = payload["goal"]
    specialists = payload.get("specialists") or ["research-agent", "risk-compliance-agent"]
    for s in specialists:
        if s not in AGENT_REGISTRY:
            raise ApplicationError(f"Unknown A2A specialist agent '{s}'", error_type="UnknownAgentError", non_retryable=True)

    plan = {
        "goal": goal,
        "subtasks": [
            {"agent": s, "capability": AGENT_REGISTRY[s].capabilities[0], "prompt": f"[{s}] Analyze: {goal}"}
            for s in specialists
        ],
    }

    async with _make_client() as client:
        cp = await client.record_a2a_checkpoint(
            task_id=f"{info.workflow_id}-planner",
            workflow_id=info.workflow_id,
            agent_name="planner-agent",
            step_name="plan",
            status="COMPLETED",
            idempotency_key=f"{info.idempotency_key}:planner",
            input_data=payload,
            artifact=plan,
        )
    return {"plan": plan, "checkpoint_id": cp["taskId"], "deduplicated": cp["alreadyExisted"]}


@activity.defn(name="run_specialist_agent")
async def run_specialist_agent(payload: dict[str, Any]) -> dict[str, Any]:
    info = activity.info()
    agent_name = payload["agent"]
    prompt = payload["prompt"]

    # Optional simulated delay with liveness heartbeat
    step_delay_ms = int(payload.get("step_delay_ms", 0))
    if step_delay_ms > 0:
        await asyncio.sleep(step_delay_ms / 2000.0)
        await activity.heartbeat({"agent": agent_name, "progress": 0.5})
        await asyncio.sleep(step_delay_ms / 2000.0)

    # Optional transient fault injection to verify automatic durable retries
    if int(payload.get("simulate_transient_failures", 0)) >= info.attempt:
        raise ApplicationError(
            f"Agent '{agent_name}' hit transient rate-limit on attempt {info.attempt}",
            error_type="AgentRateLimitError",
            non_retryable=False,
        )

    digest = hashlib.sha256(f"{agent_name}:{prompt}".encode("utf-8")).hexdigest()[:12]
    artifact = {
        "agent": agent_name,
        "role": AGENT_REGISTRY[agent_name].role,
        "findings": f"Verified output for '{prompt}'",
        "evidence_hash": digest,
    }

    async with _make_client() as client:
        cp = await client.record_a2a_checkpoint(
            task_id=f"{info.workflow_id}-{agent_name}",
            workflow_id=info.workflow_id,
            agent_name=agent_name,
            step_name="specialist_execution",
            status="COMPLETED",
            idempotency_key=f"{info.idempotency_key}:{agent_name}",
            input_data=payload,
            artifact=artifact,
        )
    return {"artifact": artifact, "checkpoint_id": cp["taskId"], "deduplicated": cp["alreadyExisted"]}


@activity.defn(name="run_reviewer_agent")
async def run_reviewer_agent(payload: dict[str, Any]) -> dict[str, Any]:
    info = activity.info()
    artifacts = payload["specialist_artifacts"]
    goal = payload["goal"]
    summary = {
        "goal": goal,
        "approved": True,
        "agents_reviewed": [a["artifact"]["agent"] for a in artifacts],
        "evidence_hashes": [a["artifact"]["evidence_hash"] for a in artifacts],
    }

    async with _make_client() as client:
        cp = await client.record_a2a_checkpoint(
            task_id=f"{info.workflow_id}-reviewer",
            workflow_id=info.workflow_id,
            agent_name="reviewer-agent",
            step_name="review_and_synthesize",
            status="COMPLETED",
            idempotency_key=f"{info.idempotency_key}:reviewer",
            input_data={"goal": goal, "count": len(artifacts)},
            artifact=summary,
        )
    return {"summary": summary, "checkpoint_id": cp["taskId"], "deduplicated": cp["alreadyExisted"]}


ALL_A2A_ACTIVITIES = [
    run_planner_agent,
    run_specialist_agent,
    run_reviewer_agent,
]
