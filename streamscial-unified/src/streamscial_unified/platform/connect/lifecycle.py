from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class ConnectorState(str, Enum):
    RUNNING = "RUNNING"
    PAUSED = "PAUSED"
    FAILED = "FAILED"
    UNKNOWN = "UNKNOWN"


@dataclass(slots=True)
class ConnectorSpec:
    name: str
    connector_class: str
    tasks_max: int
    config: dict[str, str] = field(default_factory=dict)


@dataclass(slots=True)
class ConnectorHealth:
    name: str
    state: ConnectorState
    task_count: int
    failed_tasks: int


class ConnectLifecycle:
    """
    Shared lifecycle model for connectors.
    HTTP integration to Connect REST is extracted from day35/day36/day39.
    """

    def create_connector_payload(self, spec: ConnectorSpec) -> dict[str, Any]:
        payload = {
            "name": spec.name,
            "config": {
                "connector.class": spec.connector_class,
                "tasks.max": str(spec.tasks_max),
            },
        }
        payload["config"].update(spec.config)
        return payload

    def evaluate_health(self, status: dict[str, Any]) -> ConnectorHealth:
        tasks = status.get("tasks", [])
        failed_tasks = sum(1 for task in tasks if task.get("state") != ConnectorState.RUNNING.value)
        connector_state = status.get("connector", {}).get("state", ConnectorState.UNKNOWN.value)
        state = ConnectorState(connector_state) if connector_state in ConnectorState._value2member_map_ else ConnectorState.UNKNOWN
        return ConnectorHealth(
            name=status.get("name", "unknown"),
            state=state,
            task_count=len(tasks),
            failed_tasks=failed_tasks,
        )
