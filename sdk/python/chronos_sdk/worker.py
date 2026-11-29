"""Concurrent Python worker that polls and executes Chronos workflow & activity tasks."""

from __future__ import annotations

import asyncio
import inspect
import logging
import os
import socket
import uuid
from typing import Any, Callable, Sequence

from chronos_sdk.client import ChronosClient
from chronos_sdk.context import ActivityInfo, reset_activity_context, set_activity_context
from chronos_sdk.exceptions import ApplicationError, NonDeterminismError
from chronos_sdk.replay import replay_workflow

logger = logging.getLogger("chronos_sdk.worker")


class Worker:
    """Durable workflow & activity worker with bounded concurrency and crash resilience."""

    def __init__(
        self,
        client: ChronosClient,
        *,
        task_queue: str,
        workflows: Sequence[type[Any]] = (),
        activities: Sequence[Callable[..., Any]] = (),
        worker_id: str | None = None,
        workflow_pollers: int = 2,
        activity_pollers: int = 4,
        poll_timeout_ms: int = 1500,
    ) -> None:
        self.client = client
        self.task_queue = task_queue
        self.worker_id = worker_id or f"{socket.gethostname()}-{os.getpid()}-{uuid.uuid4().hex[:8]}"
        self.workflow_pollers = max(1, workflow_pollers)
        self.activity_pollers = max(1, activity_pollers)
        self.poll_timeout_ms = poll_timeout_ms

        self._workflows: dict[str, type[Any]] = {
            getattr(cls, "__chronos_workflow_name__", cls.__name__): cls for cls in workflows
        }
        self._activities: dict[str, Callable[..., Any]] = {
            getattr(fn, "__chronos_activity_name__", fn.__name__): fn for fn in activities
        }
        self._stop_event = asyncio.Event()

    def stop(self) -> None:
        self._stop_event.set()

    async def run(self) -> None:
        logger.info(
            "Starting Chronos worker=%s queue=%s workflows=%s activities=%s",
            self.worker_id,
            self.task_queue,
            list(self._workflows.keys()),
            list(self._activities.keys()),
        )
        tasks: list[asyncio.Task[None]] = []
        if self._workflows:
            for idx in range(self.workflow_pollers):
                tasks.append(asyncio.create_task(self._workflow_poll_loop(idx)))
        if self._activities:
            for idx in range(self.activity_pollers):
                tasks.append(asyncio.create_task(self._activity_poll_loop(idx)))

        try:
            await asyncio.gather(*tasks)
        except asyncio.CancelledError:
            self._stop_event.set()
            for t in tasks:
                t.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)

    async def _workflow_poll_loop(self, poller_idx: int) -> None:
        while not self._stop_event.is_set():
            try:
                task = await self.client.poll_workflow_task(
                    self.task_queue, self.worker_id, timeout_ms=self.poll_timeout_ms
                )
                if task is None:
                    continue
                await self._handle_workflow_task(task)
            except asyncio.CancelledError:
                break
            except Exception as exc:
                logger.warning("Workflow poller #%d error (will retry): %s", poller_idx, exc)
                await asyncio.sleep(0.2)

    async def _handle_workflow_task(self, task: dict[str, Any]) -> None:
        wf_type = task["workflowType"]
        wf_cls = self._workflows.get(wf_type)
        if wf_cls is None:
            await self.client.fail_workflow_task(
                task["taskId"],
                self.worker_id,
                "WorkflowNotRegistered",
                f"Worker '{self.worker_id}' does not register workflow '{wf_type}'",
                non_deterministic=False,
            )
            return

        try:
            outcome = replay_workflow(
                wf_cls,
                workflow_id=task["workflowId"],
                run_id=task["runId"],
                history=task["history"],
                attempt=int(task.get("attempt", 1)),
            )
            await self.client.complete_workflow_task(task["taskId"], self.worker_id, outcome.commands)
        except NonDeterminismError as nde:
            logger.error("Non-determinism detected in workflow=%s: %s", task["workflowId"], nde)
            await self.client.fail_workflow_task(
                task["taskId"],
                self.worker_id,
                "NonDeterminismError",
                str(nde),
                non_deterministic=True,
            )
        except Exception as exc:
            logger.exception("Workflow task error for workflow=%s", task["workflowId"])
            await self.client.fail_workflow_task(
                task["taskId"],
                self.worker_id,
                type(exc).__name__,
                str(exc),
                non_deterministic=False,
            )

    async def _activity_poll_loop(self, poller_idx: int) -> None:
        while not self._stop_event.is_set():
            try:
                task = await self.client.poll_activity_task(
                    self.task_queue, self.worker_id, timeout_ms=self.poll_timeout_ms
                )
                if task is None:
                    continue
                await self._handle_activity_task(task)
            except asyncio.CancelledError:
                break
            except Exception as exc:
                logger.warning("Activity poller #%d error (will retry): %s", poller_idx, exc)
                await asyncio.sleep(0.2)

    async def _handle_activity_task(self, task: dict[str, Any]) -> None:
        act_type = task["activityType"]
        fn = self._activities.get(act_type)
        if fn is None:
            await self.client.fail_activity_task(
                task["taskId"],
                self.worker_id,
                "ActivityNotRegistered",
                f"Worker '{self.worker_id}' does not register activity '{act_type}'",
                non_retryable=False,
            )
            return

        info = ActivityInfo(
            task_id=task["taskId"],
            workflow_id=task["workflowId"],
            run_id=task["runId"],
            scheduled_event_id=int(task["scheduledEventId"]),
            activity_id=task["activityId"],
            activity_type=act_type,
            attempt=int(task.get("attempt", 1)),
            max_attempts=int(task.get("maxAttempts", 5)),
            idempotency_key=task["idempotencyKey"],
            server_url=self.client.server_url,
            api_key=self.client.api_key,
        )

        async def _hb(details: Any = None) -> None:
            await self.client.heartbeat_activity(task["taskId"], self.worker_id, details=details)

        tokens = set_activity_context(info, _hb)
        try:
            if inspect.iscoroutinefunction(fn):
                result = await fn(task["input"])
            else:
                result = await asyncio.to_thread(fn, task["input"])
            await self.client.complete_activity_task(task["taskId"], self.worker_id, result)
        except ApplicationError as app_err:
            await self.client.fail_activity_task(
                task["taskId"],
                self.worker_id,
                app_err.error_type,
                str(app_err),
                non_retryable=app_err.non_retryable,
            )
        except Exception as exc:
            logger.warning("Activity '%s' failed (attempt %d): %s", act_type, info.attempt, exc)
            await self.client.fail_activity_task(
                task["taskId"],
                self.worker_id,
                type(exc).__name__,
                str(exc),
                non_retryable=False,
            )
        finally:
            reset_activity_context(tokens)
