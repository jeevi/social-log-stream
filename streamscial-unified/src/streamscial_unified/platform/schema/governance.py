from __future__ import annotations

from dataclasses import dataclass
from enum import Enum


class CompatibilityMode(str, Enum):
    BACKWARD = "BACKWARD"
    FORWARD = "FORWARD"
    FULL = "FULL"


@dataclass(slots=True)
class SchemaSubject:
    topic: str
    record_name: str
    version: int

    @property
    def subject(self) -> str:
        return f"{self.topic}-{self.record_name}-v{self.version}"


@dataclass(slots=True)
class CompatibilityResult:
    compatible: bool
    mode: CompatibilityMode
    details: str


class SchemaGovernance:
    """
    Minimal governance surface.
    Real registry integration is extracted from day27/day29/day58.
    """

    def __init__(self, default_mode: CompatibilityMode = CompatibilityMode.BACKWARD) -> None:
        self.default_mode = default_mode

    def check_compatibility(self, old_schema: dict, new_schema: dict) -> CompatibilityResult:
        old_fields = {field["name"] for field in old_schema.get("fields", [])}
        new_fields = {field["name"] for field in new_schema.get("fields", [])}
        compatible = old_fields.issubset(new_fields)
        details = "new schema preserves previous fields" if compatible else "schema removed prior fields"
        return CompatibilityResult(compatible=compatible, mode=self.default_mode, details=details)
