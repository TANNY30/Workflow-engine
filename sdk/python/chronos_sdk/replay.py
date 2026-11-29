"""Deterministic event-history replay engine for Chronos Python workflows."""

from __future__ import annotations

import asyncio
import asyncio.events
from dataclasses import dataclass
from typing import Any
import uuid

from chronos_sdk.context import WorkflowInfo, reset_workflow_context, set_workflow_context
from chronos_sdk.exceptions import ActivityError, NonDeterminismError
from chronos_sdk.retry import RetryPolicy


@dataclass
class ReplayOutcome:
    """Result of replaying a workflow's event history up to the current suspension/completion point."""

    commands: list[dict[str, Any]]
    completed: bool = False
    failed: bool = False
    result: Any = None
    error_type: str | None = None
    error_message: str | None = None


class _WorkflowReplayContext:
    """Deterministic workflow execution context backed by Postgres event history."""

    def __init__(
        self,
        loop: asyncio.AbstractEventLoop,
        info: WorkflowInfo,
        history: list[dict[str, Any]],
    ) -> None:
        self._loop = loop
        self.info = info
        self.new_commands: list[dict[str, Any]] = []
        self._uuid_counter = 0

        # Build deterministic decision log & resolution maps from immutable history
        self._recorded_decisions: list[dict[str, Any]] = []
        self._decision_cursor = 0
        self._activity_resolutions: dict[int, dict[str, Any]] = {}
        self._timer_resolutions: dict[int, dict[str, Any]] = {}
        self._signals: list[dict[str, Any]] = []
        self._logical_time_ms: float = 0.0

        for ev in history:
            ev_type = ev["eventType"]
            payload = ev.get("payload") or {}
            if ev_type == "WORKFLOW_EXECUTION_STARTED":
                self._logical_time_ms = float(payload.get("startedAtEpochMs", 0.0))
            elif ev_type in ("ACTIVITY_TASK_SCHEDULED", "TIMER_STARTED"):
                self._recorded_decisions.append(ev)
            elif ev_type in ("ACTIVITY_TASK_COMPLETED", "ACTIVITY_TASK_FAILED", "ACTIVITY_TASK_TIMED_OUT"):
                sched_id = int(payload["scheduledEventId"])
                self._activity_resolutions[sched_id] = ev
            elif ev_type == "TIMER_FIRED":
                started_id = int(payload["startedEventId"])
                self._timer_resolutions[started_id] = ev
            elif ev_type == "WORKFLOW_EXECUTION_SIGNALED":
                self._signals.append(payload)

    @property
    def signals(self) -> list[dict[str, Any]]:
        return list(self._signals)

    def now(self) -> float:
        """Returns deterministic logical workflow timestamp in seconds (epoch)."""
        return self._logical_time_ms / 1000.0

    def uuid4(self) -> str:
        """Returns a deterministic UUID derived from (workflow_id, run_id, sequence)."""
        self._uuid_counter += 1
        ns = uuid.UUID("6ba7b810-9dad-11d1-80b4-00c04fd430c8")
        seed = f"{self.info.workflow_id}:{self.info.run_id}:{self._uuid_counter}"
        return str(uuid.uuid5(ns, seed))

    def execute_activity(
        self,
        *,
        activity_type: str,
        payload: Any,
        activity_id: str | None = None,
        task_queue: str | None = None,
        start_to_close_timeout_ms: int = 30_000,
        heartbeat_timeout_ms: int | None = None,
        retry_policy: RetryPolicy | None = None,
    ) -> asyncio.Future[Any]:
        fut: asyncio.Future[Any] = self._loop.create_future()

        if self._decision_cursor < len(self._recorded_decisions):
            recorded = self._recorded_decisions[self._decision_cursor]
            self._decision_cursor += 1

            if recorded["eventType"] != "ACTIVITY_TASK_SCHEDULED":
                raise NonDeterminismError(
                    f"History mismatch at decision #{self._decision_cursor}: "
                    f"history recorded {recorded['eventType']} (eventId={recorded['eventId']}), "
                    f"but workflow code tried to execute activity '{activity_type}'.",
                    expected_event=recorded["eventType"],
                    actual_command=f"SCHEDULE_ACTIVITY_TASK:{activity_type}",
                )

            rec_payload = recorded.get("payload") or {}
            rec_type = rec_payload.get("activityType")
            if rec_type != activity_type:
                raise NonDeterminismError(
                    f"Activity type mismatch at decision #{self._decision_cursor}: "
                    f"history recorded activity '{rec_type}', but code invoked '{activity_type}'.",
                    expected_event=f"ACTIVITY_TASK_SCHEDULED:{rec_type}",
                    actual_command=f"SCHEDULE_ACTIVITY_TASK:{activity_type}",
                )

            if activity_id is not None and rec_payload.get("activityId") != activity_id:
                raise NonDeterminismError(
                    f"Activity ID mismatch at decision #{self._decision_cursor}: "
                    f"history recorded '{rec_payload.get('activityId')}', code passed '{activity_id}'.",
                    expected_event=f"activityId={rec_payload.get('activityId')}",
                    actual_command=f"activityId={activity_id}",
                )

            resolution = self._activity_resolutions.get(int(recorded["eventId"]))
            if resolution is not None:
                res_type = resolution["eventType"]
                res_payload = resolution.get("payload") or {}
                if res_type == "ACTIVITY_TASK_COMPLETED":
                    fut.set_result(res_payload.get("result"))
                elif res_type == "ACTIVITY_TASK_FAILED":
                    fut.set_exception(
                        ActivityError(
                            message=res_payload.get("errorMessage", "Activity failed"),
                            error_type=res_payload.get("errorType", "ActivityError"),
                            activity_type=activity_type,
                            non_retryable=bool(res_payload.get("nonRetryable", False)),
                        )
                    )
                elif res_type == "ACTIVITY_TASK_TIMED_OUT":
                    fut.set_exception(
                        ActivityError(
                            message=f"Activity '{activity_type}' timed out after {res_payload.get('attempts', '?')} attempts",
                            error_type="ActivityTimeout",
                            activity_type=activity_type,
                            timed_out=True,
                        )
                    )
            return fut

        # New decision beyond recorded history
        self._decision_cursor += 1
        cmd: dict[str, Any] = {
            "commandType": "SCHEDULE_ACTIVITY_TASK",
            "activityId": activity_id or f"act-{self._decision_cursor}",
            "activityType": activity_type,
            "input": payload if payload is not None else {},
            "startToCloseTimeoutMs": start_to_close_timeout_ms,
        }
        if task_queue:
            cmd["taskQueue"] = task_queue
        if heartbeat_timeout_ms is not None:
            cmd["heartbeatTimeoutMs"] = heartbeat_timeout_ms
        if retry_policy is not None:
            cmd["retryPolicy"] = retry_policy.to_wire()

        self.new_commands.append(cmd)
        return fut

    def sleep(self, *, duration_ms: int, timer_id: str | None = None) -> asyncio.Future[None]:
        fut: asyncio.Future[None] = self._loop.create_future()

        if self._decision_cursor < len(self._recorded_decisions):
            recorded = self._recorded_decisions[self._decision_cursor]
            self._decision_cursor += 1

            if recorded["eventType"] != "TIMER_STARTED":
                raise NonDeterminismError(
                    f"History mismatch at decision #{self._decision_cursor}: "
                    f"history recorded {recorded['eventType']} (eventId={recorded['eventId']}), "
                    f"but workflow code tried to start a timer.",
                    expected_event=recorded["eventType"],
                    actual_command="START_TIMER",
                )

            timer_fired = self._timer_resolutions.get(int(recorded["eventId"]))
            if timer_fired is not None:
                fired_ms = float((timer_fired.get("payload") or {}).get("firedAtEpochMs", self._logical_time_ms))
                if fired_ms > self._logical_time_ms:
                    self._logical_time_ms = fired_ms
                fut.set_result(None)
            return fut

        self._decision_cursor += 1
        self.new_commands.append(
            {
                "commandType": "START_TIMER",
                "timerId": timer_id or f"timer-{self._decision_cursor}",
                "durationMs": duration_ms,
            }
        )
        return fut


def _find_run_method(workflow_cls: type[Any]) -> str:
    for attr_name in dir(workflow_cls):
        attr = getattr(workflow_cls, attr_name)
        if getattr(attr, "__chronos_workflow_run__", False):
            return attr_name
    raise ValueError(f"Workflow class '{workflow_cls.__name__}' must define a @workflow.run method.")


def _find_signal_handlers(instance: Any) -> dict[str, Any]:
    handlers: dict[str, Any] = {}
    for attr_name in dir(instance):
        attr = getattr(instance, attr_name)
        sig_name = getattr(attr, "__chronos_workflow_signal__", None)
        if sig_name:
            handlers[sig_name] = attr
    return handlers


def replay_workflow(
    workflow_cls: type[Any],
    *,
    workflow_id: str,
    run_id: str,
    history: list[dict[str, Any]],
    attempt: int = 1,
) -> ReplayOutcome:
    """Replays immutable event history through a Python workflow class deterministically.

    Returns the new commands to submit to the Chronos server (including terminal
    COMPLETE_WORKFLOW_EXECUTION or FAIL_WORKFLOW_EXECUTION commands when finished).
    Raises `NonDeterminismError` if the workflow code diverges from recorded history.
    """
    started_event = next((e for e in history if e["eventType"] == "WORKFLOW_EXECUTION_STARTED"), None)
    if started_event is None:
        raise ValueError("Workflow history is missing WORKFLOW_EXECUTION_STARTED event.")

    started_payload = started_event.get("payload") or {}
    workflow_type = started_payload.get("workflowType") or getattr(
        workflow_cls, "__chronos_workflow_name__", workflow_cls.__name__
    )
    workflow_input = started_payload.get("input", {})

    loop = asyncio.new_event_loop()
    info = WorkflowInfo(workflow_id=workflow_id, run_id=run_id, workflow_type=workflow_type, attempt=attempt)
    ctx = _WorkflowReplayContext(loop=loop, info=info, history=history)
    token = set_workflow_context(ctx)

    prev_running = asyncio.events._get_running_loop()
    main_task: asyncio.Task[Any] | None = None
    try:
        asyncio.events._set_running_loop(loop)
        instance = workflow_cls()

        # Deliver recorded signals deterministically before/during replay
        signal_handlers = _find_signal_handlers(instance)
        for sig in ctx.signals:
            handler = signal_handlers.get(sig.get("signalName", ""))
            if handler is not None:
                res = handler(sig.get("payload"))
                if asyncio.iscoroutine(res):
                    loop.create_task(res)

        run_method_name = _find_run_method(workflow_cls)
        run_coro = getattr(instance, run_method_name)(workflow_input)
        main_task = loop.create_task(run_coro)

        # Deterministic single-threaded pump: run all immediately ready micro-tasks
        max_ticks = 100_000
        ticks = 0
        while getattr(loop, "_ready"):
            ticks += 1
            if ticks > max_ticks:
                raise RuntimeError("Workflow replay exceeded maximum deterministic ticks (possible infinite loop).")
            handle = loop._ready.popleft()
            if not handle._cancelled:
                handle._run()

        if main_task.done():
            exc = main_task.exception()
            if exc is not None:
                if isinstance(exc, NonDeterminismError):
                    raise exc
                commands = list(ctx.new_commands)
                commands.append(
                    {
                        "commandType": "FAIL_WORKFLOW_EXECUTION",
                        "errorType": type(exc).__name__,
                        "errorMessage": str(exc),
                    }
                )
                return ReplayOutcome(
                    commands=commands,
                    failed=True,
                    error_type=type(exc).__name__,
                    error_message=str(exc),
                )

            result = main_task.result()
            commands = list(ctx.new_commands)
            commands.append(
                {
                    "commandType": "COMPLETE_WORKFLOW_EXECUTION",
                    "result": result if result is not None else {},
                }
            )
            return ReplayOutcome(commands=commands, completed=True, result=result)

        # Workflow suspended waiting for external activity/timer completion
        return ReplayOutcome(commands=list(ctx.new_commands), completed=False, failed=False)
    finally:
        # Cleanly discard suspended tasks without triggering coroutine warnings
        for task in asyncio.all_tasks(loop):
            if not task.done():
                task.cancel()
        while getattr(loop, "_ready"):
            handle = loop._ready.popleft()
            if not handle._cancelled:
                try:
                    handle._run()
                except BaseException:
                    pass
        asyncio.events._set_running_loop(prev_running)
        reset_workflow_context(token)
        loop.close()
