"""Reusable Saga compensation helper for durable distributed transactions."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Callable

from chronos_sdk.decorators import workflow
from chronos_sdk.retry import RetryPolicy


@dataclass
class CompensationStep:
    activity: str | Callable[..., Any]
    payload: Any
    retry_policy: RetryPolicy | None = None


class Saga:
    """Tracks compensating activities and executes them in strict LIFO order on failure.

    Because every compensation is scheduled via `workflow.execute_activity(...)`,
    compensations themselves are durable and survive worker/server crashes mid-rollback!
    """

    def __init__(self) -> None:
        self._compensations: list[CompensationStep] = []

    def add_compensation(
        self,
        activity: str | Callable[..., Any],
        payload: Any,
        *,
        retry_policy: RetryPolicy | None = None,
    ) -> None:
        self._compensations.append(CompensationStep(activity=activity, payload=payload, retry_policy=retry_policy))

    async def compensate(self) -> list[Any]:
        results: list[Any] = []
        default_policy = RetryPolicy(initial_interval_ms=100, backoff_coefficient=2.0, max_interval_ms=5_000, max_attempts=10)
        for step in reversed(self._compensations):
            res = await workflow.execute_activity(
                step.activity,
                step.payload,
                retry_policy=step.retry_policy or default_policy,
            )
            results.append(res)
        self._compensations.clear()
        return results
