from __future__ import annotations

from dataclasses import dataclass
from enum import Enum


class FailureClass(str, Enum):
    TRANSIENT = "transient"
    PERMANENT = "permanent"
    UNKNOWN = "unknown"


@dataclass(slots=True)
class RetryPolicy:
    max_attempts: int = 5
    initial_backoff_ms: int = 250
    multiplier: float = 2.0
    max_backoff_ms: int = 60_000

    def next_backoff(self, attempt: int) -> int:
        raw = int(self.initial_backoff_ms * (self.multiplier ** max(0, attempt - 1)))
        return min(raw, self.max_backoff_ms)


@dataclass(slots=True)
class IdempotencyRecord:
    key: str
    status: str
    result_ref: str | None = None


@dataclass(slots=True)
class DlqDecision:
    route_to_dlq: bool
    reason: str


def classify_failure(error_text: str) -> FailureClass:
    lowered = error_text.lower()
    if "timeout" in lowered or "tempor" in lowered or "network" in lowered:
        return FailureClass.TRANSIENT
    if "schema" in lowered or "validation" in lowered or "malformed" in lowered:
        return FailureClass.PERMANENT
    return FailureClass.UNKNOWN


def should_route_to_dlq(error_text: str, attempts: int, policy: RetryPolicy) -> DlqDecision:
    failure_class = classify_failure(error_text)
    if failure_class == FailureClass.PERMANENT:
        return DlqDecision(True, "permanent_failure")
    if attempts >= policy.max_attempts:
        return DlqDecision(True, "retry_budget_exhausted")
    return DlqDecision(False, "retry")
