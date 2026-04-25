from __future__ import annotations

from datetime import datetime

from pydantic import BaseModel, Field


class PostCreate(BaseModel):
    user_id: str = Field(..., min_length=1)
    content: str = Field(..., min_length=1, max_length=16_384)


class PostLike(BaseModel):
    user_id: str = Field(..., min_length=1)


class PostOut(BaseModel):
    id: str
    user_id: str
    content: str
    created_at: datetime
    like_count: int
