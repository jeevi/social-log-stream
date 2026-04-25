from __future__ import annotations

from dataclasses import asdict

from fastapi import APIRouter, Depends, HTTPException, status

from streamscial_unified.gateway.dependencies import optional_bearer, require_schema_version
from streamscial_unified.services.moderation.service import MODERATION, ModerationSubmit

router = APIRouter(prefix="/api/v1/moderation", tags=["moderation"])


@router.get("/health")
def moderation_health() -> dict[str, str]:
    return {"status": "ok", "service": "moderation"}


@router.post("/submit", status_code=status.HTTP_201_CREATED)
def submit(
    body: ModerationSubmit,
    _: str = Depends(require_schema_version),
    __: str | None = Depends(optional_bearer),
) -> dict:
    return asdict(MODERATION.submit(body))


@router.get("/status/{message_id}")
def get_status(message_id: str) -> dict:
    job = MODERATION.get(message_id)
    if job is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "message not found")
    return asdict(job)
