from __future__ import annotations

from dataclasses import dataclass
from enum import Enum


class DeploymentStage(str, Enum):
    BLUE = "blue"
    GREEN = "green"
    CANARY = "canary"


@dataclass(slots=True)
class FailoverPolicy:
    region_order: list[str]
    rto_seconds: int
    rpo_seconds: int


@dataclass(slots=True)
class CapacityGuardrails:
    max_consumer_lag: int
    max_error_rate: float
    max_cpu_percent: float


def evaluate_guardrails(current_lag: int, current_error_rate: float, current_cpu: float, limits: CapacityGuardrails) -> dict[str, bool]:
    return {
        "lag_ok": current_lag <= limits.max_consumer_lag,
        "error_ok": current_error_rate <= limits.max_error_rate,
        "cpu_ok": current_cpu <= limits.max_cpu_percent,
    }
