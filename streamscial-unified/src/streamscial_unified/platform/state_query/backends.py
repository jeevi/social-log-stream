from __future__ import annotations

from dataclasses import dataclass
from typing import Protocol


@dataclass(slots=True)
class BackendHealth:
    backend: str
    status: str
    details: str


class StatefulQueryBackend(Protocol):
    name: str

    def trending(self, limit: int) -> list[dict]:
        ...

    def profile(self, user_id: str) -> dict:
        ...

    def health(self) -> BackendHealth:
        ...


@dataclass(slots=True)
class PythonWindowsBackend:
    name: str = "python_windows"

    def trending(self, limit: int) -> list[dict]:
        return [{"tag": "#kafka", "score": 98.1, "backend": self.name}][:limit]

    def profile(self, user_id: str) -> dict:
        return {"user_id": user_id, "signals": [], "backend": self.name}

    def health(self) -> BackendHealth:
        return BackendHealth(backend=self.name, status="ok", details="day44/day48 extraction pending")


@dataclass(slots=True)
class MaterializedStoreBackend:
    name: str = "materialized_store"

    def trending(self, limit: int) -> list[dict]:
        return [{"tag": "#streams", "score": 88.2, "backend": self.name}][:limit]

    def profile(self, user_id: str) -> dict:
        return {"user_id": user_id, "reputation": 0.0, "backend": self.name}

    def health(self) -> BackendHealth:
        return BackendHealth(backend=self.name, status="ok", details="day45/day49 extraction pending")


@dataclass(slots=True)
class KsqlDbBackend:
    name: str = "ksqldb_sql"

    def trending(self, limit: int) -> list[dict]:
        return [{"tag": "#sqlstream", "score": 77.0, "backend": self.name}][:limit]

    def profile(self, user_id: str) -> dict:
        return {"user_id": user_id, "window": "5m", "backend": self.name}

    def health(self) -> BackendHealth:
        return BackendHealth(backend=self.name, status="ok", details="day59 extraction pending")
