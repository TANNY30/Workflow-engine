"""ContextVars for workflow deterministic replay and activity execution metadata."""

from __future__ import annotations

import contextvars
from dataclasses import dataclass
from typing import Any, Awaitable, Callable


@dataclass(frozen=True)
class WorkflowInfo:
    workflow_id: str
    run_id: str
    workflow_type: str
    attempt: int


@dataclass(frozen=True)
class ActivityInfo:
    task_id: str
    workflow_id: str
    run_id: str
    scheduled_event_id: int
    activity_id: str
    activity_type: str
    attempt: int
    max_attempts: int
    idempotency_key: str
    server_url: str = ""
    api_key: str = ""


_workflow_ctx_var: contextvars.ContextVar[Any] = contextvars.ContextVar("chronos_workflow_ctx", default=None)
_activity_info_var: contextvars.ContextVar[ActivityInfo | None] = contextvars.ContextVar("chronos_activity_info", default=None)
_activity_hb_var: contextvars.ContextVar[Callable[[Any], Awaitable[None]] | None] = contextvars.ContextVar(
    "chronos_activity_hb", default=None
)


def current_workflow_context() -> Any:
    ctx = _workflow_ctx_var.get()
    if ctx is None:
        raise RuntimeError("Called workflow API outside of a Chronos workflow execution.")
    return ctx


def set_workflow_context(ctx: Any) -> contextvars.Token:
    return _workflow_ctx_var.set(ctx)


def reset_workflow_context(token: contextvars.Token) -> None:
    _workflow_ctx_var.reset(token)


def current_activity_info() -> ActivityInfo:
    info = _activity_info_var.get()
    if info is None:
        raise RuntimeError("Called activity.info() outside of a Chronos activity execution.")
    return info


async def current_activity_heartbeat(details: Any = None) -> None:
    fn = _activity_hb_var.get()
    if fn is None:
        raise RuntimeError("Called activity.heartbeat() outside of a Chronos activity execution.")
    await fn(details)


def set_activity_context(
    info: ActivityInfo,
    heartbeat_fn: Callable[[Any], Awaitable[None]],
) -> tuple[contextvars.Token, contextvars.Token]:
    return _activity_info_var.set(info), _activity_hb_var.set(heartbeat_fn)


def reset_activity_context(tokens: tuple[contextvars.Token, contextvars.Token]) -> None:
    _activity_info_var.reset(tokens[0])
    _activity_hb_var.reset(tokens[1])
