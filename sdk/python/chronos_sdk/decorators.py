"""Decorators for registering Chronos workflows, signals, and activities."""

from __future__ import annotations

from typing import Any, Callable, TypeVar

F = TypeVar("F", bound=Callable[..., Any])
T = TypeVar("T")


class workflow:
    """Namespace for workflow decorators and deterministic context helpers."""

    @staticmethod
    def defn(cls: type[T] | None = None, *, name: str | None = None) -> Any:
        def wrap(target: type[T]) -> type[T]:
            setattr(target, "__chronos_workflow_name__", name or target.__name__)
            return target

        return wrap(cls) if cls is not None else wrap

    @staticmethod
    def run(fn: F) -> F:
        setattr(fn, "__chronos_workflow_run__", True)
        return fn

    @staticmethod
    def signal(fn: F | None = None, *, name: str | None = None) -> Any:
        def wrap(target: F) -> F:
            setattr(target, "__chronos_workflow_signal__", name or target.__name__)
            return target

        return wrap(fn) if fn is not None else wrap

    @staticmethod
    async def execute_activity(
        activity: str | Callable[..., Any],
        arg: Any = None,
        *,
        activity_id: str | None = None,
        task_queue: str | None = None,
        start_to_close_timeout_s: float = 30.0,
        heartbeat_timeout_s: float | None = None,
        retry_policy: Any = None,
    ) -> Any:
        from chronos_sdk.context import current_workflow_context

        activity_type = (
            getattr(activity, "__chronos_activity_name__", activity.__name__)
            if callable(activity)
            else str(activity)
        )
        return await current_workflow_context().execute_activity(
            activity_type=activity_type,
            payload=arg,
            activity_id=activity_id,
            task_queue=task_queue,
            start_to_close_timeout_ms=int(start_to_close_timeout_s * 1000),
            heartbeat_timeout_ms=int(heartbeat_timeout_s * 1000) if heartbeat_timeout_s is not None else None,
            retry_policy=retry_policy,
        )

    @staticmethod
    async def sleep(seconds: float, *, timer_id: str | None = None) -> None:
        from chronos_sdk.context import current_workflow_context

        await current_workflow_context().sleep(duration_ms=int(max(0.0, seconds) * 1000), timer_id=timer_id)

    @staticmethod
    def now() -> float:
        from chronos_sdk.context import current_workflow_context

        return current_workflow_context().now()

    @staticmethod
    def uuid4() -> str:
        from chronos_sdk.context import current_workflow_context

        return current_workflow_context().uuid4()

    @staticmethod
    def info() -> Any:
        from chronos_sdk.context import current_workflow_context

        return current_workflow_context().info


class activity:
    """Namespace for activity decorators and runtime context helpers."""

    @staticmethod
    def defn(fn: F | None = None, *, name: str | None = None) -> Any:
        def wrap(target: F) -> F:
            setattr(target, "__chronos_activity_name__", name or target.__name__)
            return target

        return wrap(fn) if fn is not None else wrap

    @staticmethod
    def info() -> Any:
        from chronos_sdk.context import current_activity_info

        return current_activity_info()

    @staticmethod
    async def heartbeat(details: Any = None) -> None:
        from chronos_sdk.context import current_activity_heartbeat

        await current_activity_heartbeat(details)
