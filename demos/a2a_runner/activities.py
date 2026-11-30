"""Over-the-wire A2A multi-agent activities: HTTP /.well-known/agent.json discovery + JSON-RPC 2.0 tasks/send."""

from __future__ import annotations

import json
import os
from typing import Any

from chronos_sdk import ApplicationError, ChronosClient, activity
from demos.a2a_runner.a2a_client import A2AClient, RemoteA2AError


def _make_chronos_client() -> ChronosClient:
    try:
        info = activity.info()
        url = info.server_url or os.environ.get("CHRONOS_SERVER_URL", "http://127.0.0.1:8080")
        key = info.api_key or os.environ["CHRONOS_API_KEY"]
    except RuntimeError:
        url = os.environ.get("CHRONOS_SERVER_URL", "http://127.0.0.1:8080")
        key = os.environ["CHRONOS_API_KEY"]
    return ChronosClient(server_url=url, api_key=key)


def _resolve_agent_endpoints(override: dict[str, str] | None = None) -> dict[str, str]:
    endpoints: dict[str, str] = {}
    raw_json = os.environ.get("A2A_AGENT_ENDPOINTS", "").strip()
    if raw_json:
        endpoints.update(json.loads(raw_json))
    if os.environ.get("A2A_RESEARCH_AGENT_URL"):
        endpoints["research-agent"] = os.environ["A2A_RESEARCH_AGENT_URL"]
    if os.environ.get("A2A_RISK_AGENT_URL"):
        endpoints["risk-compliance-agent"] = os.environ["A2A_RISK_AGENT_URL"]
    if os.environ.get("A2A_REVIEWER_AGENT_URL"):
        endpoints["reviewer-agent"] = os.environ["A2A_REVIEWER_AGENT_URL"]
    if override:
        endpoints.update(override)
    return endpoints


def _extract_artifact_data(a2a_task: dict[str, Any]) -> dict[str, Any]:
    for art in a2a_task.get("artifacts") or []:
        for part in art.get("parts") or []:
            if part.get("type") == "data" and isinstance(part.get("data"), dict):
                return part["data"]
    return {}


@activity.defn(name="run_planner_agent")
async def run_planner_agent(payload: dict[str, Any]) -> dict[str, Any]:
    """Discovers remote A2A agents via GET /.well-known/agent.json and builds a durable execution plan."""
    info = activity.info()
    goal = payload["goal"]
    specialists = payload.get("specialists") or ["research-agent", "risk-compliance-agent"]
    endpoints = _resolve_agent_endpoints(payload.get("agent_endpoints"))

    discovered_cards: dict[str, dict[str, Any]] = {}
    subtasks: list[dict[str, Any]] = []

    async with A2AClient() as a2a:
        for agent_name in specialists:
            agent_url = endpoints.get(agent_name)
            if not agent_url:
                raise ApplicationError(
                    f"No remote A2A endpoint configured for agent '{agent_name}'",
                    error_type="UnknownAgentError",
                    non_retryable=True,
                )
            try:
                card = await a2a.discover_agent_card(agent_url)
            except RemoteA2AError as exc:
                raise ApplicationError(str(exc), error_type="AgentDiscoveryError", non_retryable=not exc.retryable) from exc

            discovered_cards[agent_name] = card
            primary_skill = card["skills"][0]["id"] if card.get("skills") else "default"
            subtasks.append(
                {
                    "agent": agent_name,
                    "agent_url": agent_url.rstrip("/"),
                    "protocol_version": card.get("protocolVersion", "0.2.0"),
                    "skill": primary_skill,
                    "prompt": f"[{agent_name}] Analyze: {goal}",
                }
            )

        # Also verify reviewer-agent discovery upfront
        reviewer_url = endpoints.get("reviewer-agent")
        if not reviewer_url:
            raise ApplicationError(
                "No remote A2A endpoint configured for 'reviewer-agent'",
                error_type="UnknownAgentError",
                non_retryable=True,
            )
        try:
            reviewer_card = await a2a.discover_agent_card(reviewer_url)
        except RemoteA2AError as exc:
            raise ApplicationError(str(exc), error_type="AgentDiscoveryError", non_retryable=not exc.retryable) from exc
        discovered_cards["reviewer-agent"] = reviewer_card

    plan = {
        "goal": goal,
        "protocol": "A2A/JSON-RPC-2.0",
        "reviewer_url": reviewer_url.rstrip("/"),
        "discovered_agents": {k: {"url": endpoints[k], "skills": [s["id"] for s in v.get("skills", [])]} for k, v in discovered_cards.items()},
        "subtasks": subtasks,
    }

    async with _make_chronos_client() as client:
        cp = await client.record_a2a_checkpoint(
            task_id=f"{info.workflow_id}-planner",
            workflow_id=info.workflow_id,
            agent_name="planner-agent",
            step_name="discover_and_plan",
            status="COMPLETED",
            idempotency_key=f"{info.idempotency_key}:planner",
            input_data=payload,
            artifact=plan,
        )
    return {"plan": plan, "checkpoint_id": cp["taskId"], "deduplicated": cp["alreadyExisted"]}


@activity.defn(name="run_specialist_agent")
async def run_specialist_agent(payload: dict[str, Any]) -> dict[str, Any]:
    """Dispatches a JSON-RPC 2.0 `tasks/send` call over HTTP to a remote specialist A2A agent server."""
    info = activity.info()
    agent_name = payload["agent"]
    agent_url = payload["agent_url"]
    prompt = payload["prompt"]

    await activity.heartbeat({"agent": agent_name, "agent_url": agent_url, "stage": "sending_rpc"})

    try:
        async with A2AClient() as a2a:
            remote_task = await a2a.send_task(
                base_url=agent_url,
                task_id=f"{info.idempotency_key}:{agent_name}",
                session_id=info.workflow_id,
                text=prompt,
                data={
                    "prompt": prompt,
                    "skill": payload.get("skill", "default"),
                    "step_delay_ms": int(payload.get("step_delay_ms", 0)),
                    "simulate_transient_failures": int(payload.get("simulate_transient_failures", 0)),
                },
            )
    except RemoteA2AError as exc:
        raise ApplicationError(str(exc), error_type="RemoteAgentRPCError", non_retryable=not exc.retryable) from exc

    await activity.heartbeat({"agent": agent_name, "stage": "rpc_completed"})
    artifact = _extract_artifact_data(remote_task)
    artifact["remote_task_status"] = remote_task.get("status", {}).get("state", "completed")
    artifact["protocol"] = "A2A/JSON-RPC-2.0"

    async with _make_chronos_client() as client:
        cp = await client.record_a2a_checkpoint(
            task_id=f"{info.workflow_id}-{agent_name}",
            workflow_id=info.workflow_id,
            agent_name=agent_name,
            step_name="remote_a2a_tasks_send",
            status="COMPLETED",
            idempotency_key=f"{info.idempotency_key}:{agent_name}",
            input_data={"agent": agent_name, "agent_url": agent_url, "prompt": prompt},
            artifact=artifact,
        )
    return {
        "artifact": artifact,
        "remote_task": remote_task,
        "checkpoint_id": cp["taskId"],
        "deduplicated": cp["alreadyExisted"],
    }


@activity.defn(name="run_reviewer_agent")
async def run_reviewer_agent(payload: dict[str, Any]) -> dict[str, Any]:
    """Dispatches a JSON-RPC 2.0 `tasks/send` call over HTTP to the remote Reviewer A2A agent server."""
    info = activity.info()
    reviewer_url = payload["reviewer_url"]
    artifacts = payload["specialist_artifacts"]
    goal = payload["goal"]

    try:
        async with A2AClient() as a2a:
            remote_task = await a2a.send_task(
                base_url=reviewer_url,
                task_id=f"{info.idempotency_key}:reviewer",
                session_id=info.workflow_id,
                text=f"Review specialist artifacts for goal: {goal}",
                data={"goal": goal, "specialist_artifacts": artifacts},
            )
    except RemoteA2AError as exc:
        raise ApplicationError(str(exc), error_type="RemoteAgentRPCError", non_retryable=not exc.retryable) from exc

    summary = _extract_artifact_data(remote_task)
    summary["protocol"] = "A2A/JSON-RPC-2.0"

    async with _make_chronos_client() as client:
        cp = await client.record_a2a_checkpoint(
            task_id=f"{info.workflow_id}-reviewer",
            workflow_id=info.workflow_id,
            agent_name="reviewer-agent",
            step_name="remote_a2a_review",
            status="COMPLETED",
            idempotency_key=f"{info.idempotency_key}:reviewer",
            input_data={"goal": goal, "reviewer_url": reviewer_url, "count": len(artifacts)},
            artifact=summary,
        )
    return {"summary": summary, "remote_task": remote_task, "checkpoint_id": cp["taskId"], "deduplicated": cp["alreadyExisted"]}


ALL_A2A_ACTIVITIES = [
    run_planner_agent,
    run_specialist_agent,
    run_reviewer_agent,
]
