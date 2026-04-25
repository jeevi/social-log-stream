from __future__ import annotations

from fastapi import APIRouter, Depends, Header, HTTPException, Query, status

from streamscial_unified.gateway.dependencies import optional_bearer, require_schema_version
from streamscial_unified.services.content.models import PostCreate, PostLike, PostOut
from streamscial_unified.services.content.service import CONTENT

router = APIRouter(prefix="/api/v1/content", tags=["content"])


@router.get("/health")
def content_health() -> dict[str, str]:
    return {"status": "ok", "service": "content"}


@router.post("/posts", response_model=PostOut, status_code=status.HTTP_201_CREATED)
def create_post(
    body: PostCreate,
    _: str = Depends(require_schema_version),
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    __: str | None = Depends(optional_bearer),
) -> PostOut:
    return CONTENT.create_post(body, idempotency_key=idempotency_key)


@router.get("/posts", response_model=list[PostOut])
def list_posts(limit: int = Query(10, ge=1, le=200)) -> list[PostOut]:
    return CONTENT.list_posts(limit)


@router.post("/posts/{post_id}/like", status_code=status.HTTP_200_OK)
def like_post(
    post_id: str,
    body: PostLike,
    _: str = Depends(require_schema_version),
    __: str | None = Depends(optional_bearer),
) -> dict[str, str | int]:
    try:
        return CONTENT.like_post(post_id, body.user_id)
    except KeyError:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "post not found")
