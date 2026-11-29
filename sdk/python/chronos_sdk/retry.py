"""Retry policy configuration for activities."""

from __future__ import annotations

from dataclasses import dataclass, field


@dataclass(frozen=True)
class RetryPolicy:
    initial_interval_ms: int = 200
    backoff_coefficient: float = 2.0
    max_interval_ms: int = 10_000
    max_attempts: int = 5
    non_retryable_error_types: tuple[str, ...] = field(default_factory=tuple)

    def to_wire(self) -> dict:
        return {
            "initialIntervalMs": self.initial_interval_ms,
            "backoffCoefficient": self.backoff_coefficient,
            "maxIntervalMs": self.max_interval_ms,
            "maxAttempts": self.max_attempts,
            "nonRetryableErrorTypes": list(self.non_retryable_error_types),
        }
