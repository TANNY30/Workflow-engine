"""Standard A2A (Agent-to-Agent) protocol models: AgentCard (/.well-known/agent.json) and JSON-RPC 2.0 tasks."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from typing import Any


@dataclass(frozen=True)
class AgentSkill:
    id: str
    name: str
    description: str


@dataclass(frozen=True)
class AgentCard:
    """Standard A2A Agent Card served at GET /.well-known/agent.json."""

    name: str
    description: str
    url: str
    version: str = "1.0.0"
    protocolVersion: str = "0.2.0"
    capabilities: dict[str, bool] = field(
        default_factory=lambda: {"streaming": False, "pushNotifications": False, "stateTransitionHistory": True}
    )
    defaultInputModes: list[str] = field(default_factory=lambda: ["application/json", "text/plain"])
    defaultOutputModes: list[str] = field(default_factory=lambda: ["application/json", "text/plain"])
    skills: list[AgentSkill] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


AGENT_PROFILES: dict[str, dict[str, Any]] = {
    "research-agent": {
        "description": "Remote Technical Architecture Researcher A2A Agent",
        "skills": [
            AgentSkill(
                id="architecture_research",
                name="Architecture & Benchmark Research",
                description="Evaluates distributed systems patterns, durability guarantees, and latency profiles.",
            )
        ],
    },
    "risk-compliance-agent": {
        "description": "Remote Security, Compliance & Reliability Auditor A2A Agent",
        "skills": [
            AgentSkill(
                id="risk_compliance_audit",
                name="Threat Modeling & SLA Audit",
                description="Audits financial invariants, idempotency, IAM boundaries, and failure modes.",
            )
        ],
    },
    "reviewer-agent": {
        "description": "Remote Synthesis & Quality Gate Reviewer A2A Agent",
        "skills": [
            AgentSkill(
                id="artifact_synthesis",
                name="Multi-Agent Artifact Review & Approval",
                description="Cross-checks specialist A2A artifacts and emits a final signed approval summary.",
            )
        ],
    },
}


def build_agent_card(agent_name: str, base_url: str) -> AgentCard:
    profile = AGENT_PROFILES.get(agent_name)
    if profile is None:
        raise ValueError(f"Unknown A2A agent profile: '{agent_name}'")
    return AgentCard(
        name=agent_name,
        description=profile["description"],
        url=base_url.rstrip("/"),
        skills=list(profile["skills"]),
    )


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def make_jsonrpc_request(method: str, params: dict[str, Any], req_id: str) -> dict[str, Any]:
    return {
        "jsonrpc": "2.0",
        "id": req_id,
        "method": method,
        "params": params,
    }


def make_jsonrpc_result(req_id: Any, result: dict[str, Any]) -> dict[str, Any]:
    return {
        "jsonrpc": "2.0",
        "id": req_id,
        "result": result,
    }


def make_jsonrpc_error(req_id: Any, code: int, message: str, data: Any = None) -> dict[str, Any]:
    err: dict[str, Any] = {"code": code, "message": message}
    if data is not None:
        err["data"] = data
    return {
        "jsonrpc": "2.0",
        "id": req_id,
        "error": err,
    }
