from __future__ import annotations

from pydantic import BaseModel, Field


class ErrorEnvelope(BaseModel):
    code: str = Field(..., description="Stable machine-readable error code")
    message: str = Field(..., description="Human-readable error summary")
    correlation_id: str = Field(..., description="Trace identifier for the request")


class HealthEnvelope(BaseModel):
    status: str
    service: str
