"""A2A (Agent-to-Agent) protocol models and specialist agent registry."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class AgentCard:
    name: str
    role: str
    capabilities: tuple[str, ...]
    version: str = "1.0.0"


AGENT_REGISTRY: dict[str, AgentCard] = {
    "planner-agent": AgentCard(
        name="planner-agent",
        role="Task Decomposer & Orchestrator",
        capabilities=("decompose_goal", "select_specialists"),
    ),
    "research-agent": AgentCard(
        name="research-agent",
        role="Technical Architecture Researcher",
        capabilities=("literature_review", "benchmark_analysis"),
    ),
    "risk-compliance-agent": AgentCard(
        name="risk-compliance-agent",
        role="Security, Compliance & Reliability Auditor",
        capabilities=("threat_modeling", "sla_audit"),
    ),
    "reviewer-agent": AgentCard(
        name="reviewer-agent",
        role="Final Synthesis & Quality Reviewer",
        capabilities=("aggregate_artifacts", "verify_completeness"),
    ),
}
