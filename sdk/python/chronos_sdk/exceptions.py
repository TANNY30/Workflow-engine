"""Typed exceptions for the Chronos Python SDK."""

from __future__ import annotations


class ChronosError(Exception):
    """Base error for all Chronos SDK exceptions."""


class NonDeterminismError(ChronosError):
    """Raised during replay when workflow code emits a command that diverges from recorded event history."""

    def __init__(self, message: str, expected_event: str | None = None, actual_command: str | None = None) -> None:
        super().__init__(message)
        self.expected_event = expected_event
        self.actual_command = actual_command


class ApplicationError(ChronosError):
    """Domain error raised inside an activity or workflow, optionally marked non-retryable."""

    def __init__(self, message: str, error_type: str = "ApplicationError", non_retryable: bool = False) -> None:
        super().__init__(message)
        self.error_type = error_type
        self.non_retryable = non_retryable


class ActivityError(ChronosError):
    """Raised inside a workflow when a scheduled activity permanently failed or timed out."""

    def __init__(
        self,
        message: str,
        error_type: str = "ActivityError",
        activity_type: str = "",
        non_retryable: bool = False,
        timed_out: bool = False,
    ) -> None:
        super().__init__(message)
        self.error_type = error_type
        self.activity_type = activity_type
        self.non_retryable = non_retryable
        self.timed_out = timed_out


class WorkflowFailedError(ChronosError):
    """Raised by ChronosClient.await_result() when a workflow terminates in FAILED/CANCELED/TIMED_OUT."""

    def __init__(self, workflow_id: str, status: str, error: dict | None = None) -> None:
        super().__init__(f"Workflow '{workflow_id}' ended with status={status}: {error}")
        self.workflow_id = workflow_id
        self.status = status
        self.error = error or {}
